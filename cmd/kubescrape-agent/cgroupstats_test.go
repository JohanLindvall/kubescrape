// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/cgroupstats"
)

func restoreCgroupFlags(t *testing.T) {
	t.Helper()
	on, iv, root, scrape, div := *cgroupStatsOn, *cgroupStatsIv, *cgroupRoot, *scrapeInterval, *cgroupDiscoverIv
	t.Cleanup(func() {
		*cgroupStatsOn, *cgroupStatsIv, *cgroupRoot, *scrapeInterval = on, iv, root, scrape
		*cgroupDiscoverIv = div
	})
}

// A non-positive value panics time.NewTicker when the pipeline starts, so
// -check-config has to refuse it.
func TestCgroupStatsIntervalMustBePositive(t *testing.T) {
	for _, v := range []time.Duration{0, -time.Second} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-interval")
		*cgroupStatsIv = v
		err := validateConfig(agentConfig{}, "")
		if err == nil {
			t.Fatalf("accepted -cgroup-stats-interval=%s", v)
		}
		for _, want := range []string{"-cgroup-stats-interval", "positive duration"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %q", err, want)
			}
		}
	}
}

// One sweep is three cgroup reads per container, so a period far below the
// floor is a busy loop on the node.
func TestCgroupStatsIntervalHasAFloor(t *testing.T) {
	for _, v := range []time.Duration{time.Millisecond, cgroupstats.MinInterval - time.Nanosecond} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-interval")
		*cgroupStatsIv = v
		err := validateConfig(agentConfig{}, "")
		if err == nil {
			t.Fatalf("accepted -cgroup-stats-interval=%s, below the %s floor", v, cgroupstats.MinInterval)
		}
		if !strings.Contains(err.Error(), cgroupstats.MinInterval.String()) {
			t.Errorf("error %q does not name the floor", err)
		}
	}
	for _, v := range []time.Duration{cgroupstats.MinInterval, cgroupstats.DefaultInterval} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-interval")
		*cgroupStatsIv = v
		if err := validateConfig(agentConfig{}, ""); err != nil {
			t.Fatalf("refused -cgroup-stats-interval=%s: %v", v, err)
		}
	}
}

// Legal above the floor, but the cost should be a deliberate choice.
func TestCgroupStatsCostlyIntervalWarns(t *testing.T) {
	restoreCgroupFlags(t)
	*cgroupStatsOn = true
	*cgroupStatsIv, *scrapeInterval = 200*time.Millisecond, 30*time.Second
	got := warnText(agentConfig{})
	if !strings.Contains(got, "-cgroup-stats-interval=200ms") {
		t.Fatalf("the warning must name the value: %q", got)
	}
	if !strings.Contains(got, "reads a second") {
		t.Fatalf("the warning must say what it costs: %q", got)
	}

	*cgroupStatsIv = cgroupstats.DefaultInterval
	if got := warnText(agentConfig{}); strings.Contains(got, "reads a second") {
		t.Fatalf("the default sampling period warned about its cost: %q", got)
	}
	*cgroupStatsOn, *cgroupStatsIv = false, 150*time.Millisecond
	if got := warnText(agentConfig{}); strings.Contains(got, "cgroup-stats-interval") {
		t.Fatalf("warned about a pipeline that is off: %q", got)
	}
}

// A relative root resolves against the working directory, which is "/" in the
// image, so it would find nothing and report no error.
func TestCgroupStatsRootMustBeAbsolute(t *testing.T) {
	restoreCgroupFlags(t)
	typedFlags(t, "cgroup-stats-root")
	*cgroupRoot = "sys/fs/cgroup"
	err := validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("accepted a relative -cgroup-stats-root")
	}
	if !strings.Contains(err.Error(), "absolute") {
		t.Errorf("error %q does not say what is wrong", err)
	}

	// Empty means autodetect and stays legal even when typed.
	*cgroupRoot = ""
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused the autodetect sentinel: %v", err)
	}
	*cgroupRoot = "/host/sys/fs/cgroup"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused an absolute root: %v", err)
	}
}

// Only typed values are refused; cgroupstats.New normalises the others.
func TestCgroupStatsRefusalsAreTypedOnly(t *testing.T) {
	restoreCgroupFlags(t)
	typedFlags(t) // nothing typed
	*cgroupStatsIv, *cgroupRoot = 0, "relative/path"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused values no operator typed: %v", err)
	}
}

// A sampling period near the export window degenerates the distribution into the
// average the cadvisor scrape already publishes.
func TestCgroupStatsIntervalNearTheWindowWarns(t *testing.T) {
	restoreCgroupFlags(t)
	*cgroupStatsOn = true
	*cgroupStatsIv, *scrapeInterval = 15*time.Second, 30*time.Second
	got := warnText(agentConfig{})
	if !strings.Contains(got, "-cgroup-stats-interval=15s") {
		t.Fatalf("the warning must name the value: %q", got)
	}
	if !strings.Contains(got, "TWO readings") {
		t.Fatalf("the warning must say why it matters: %q", got)
	}

	*cgroupStatsIv = time.Second
	if got := warnText(agentConfig{}); strings.Contains(got, "cgroup-stats-interval") {
		t.Fatalf("the default sampling rate warned: %q", got)
	}

	// One flag set is shared across workloads that do not run the pipeline.
	*cgroupStatsOn, *cgroupStatsIv = false, time.Minute
	if got := warnText(agentConfig{}); strings.Contains(got, "cgroup-stats-interval") {
		t.Fatalf("warned about a pipeline that is off: %q", got)
	}
}

// time.NewTicker panics on a non-positive period. Discovery is the only way a
// container enters the sampled set, so 0 cannot mean "never re-scan" either.
func TestCgroupStatsDiscoverIntervalMustBePositive(t *testing.T) {
	for _, v := range []time.Duration{0, -time.Second} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-discover-interval")
		*cgroupDiscoverIv = v
		err := validateConfig(agentConfig{}, "")
		if err == nil {
			t.Fatalf("accepted -cgroup-stats-discover-interval=%s", v)
		}
		for _, want := range []string{"-cgroup-stats-discover-interval", "positive duration"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %q", err, want)
			}
		}
	}
}

// Every pass re-offers each unresolved cgroup to the metadata service, and pod
// sandboxes never resolve.
func TestCgroupStatsDiscoverIntervalHasAFloor(t *testing.T) {
	for _, v := range []time.Duration{time.Millisecond, cgroupstats.MinDiscoverInterval - time.Nanosecond} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-discover-interval")
		*cgroupDiscoverIv = v
		err := validateConfig(agentConfig{}, "")
		if err == nil {
			t.Fatalf("accepted -cgroup-stats-discover-interval=%s, below the %s floor", v, cgroupstats.MinDiscoverInterval)
		}
		if !strings.Contains(err.Error(), cgroupstats.MinDiscoverInterval.String()) {
			t.Errorf("error %q does not name the floor", err)
		}
	}
	for _, v := range []time.Duration{cgroupstats.MinDiscoverInterval, cgroupstats.DefaultDiscoverInterval, time.Minute} {
		restoreCgroupFlags(t)
		typedFlags(t, "cgroup-stats-discover-interval")
		*cgroupDiscoverIv = v
		if err := validateConfig(agentConfig{}, ""); err != nil {
			t.Fatalf("refused -cgroup-stats-discover-interval=%s: %v", v, err)
		}
	}
}

// Legal above the floor, but every node in the fleet adds to the metadata
// service's load.
func TestCgroupStatsFastDiscoveryWarns(t *testing.T) {
	restoreCgroupFlags(t)
	*cgroupStatsOn = true
	*cgroupDiscoverIv = 2 * time.Second
	got := warnText(agentConfig{})
	if !strings.Contains(got, "-cgroup-stats-discover-interval=2s") {
		t.Fatalf("the warning must name the value: %q", got)
	}
	if !strings.Contains(got, "lookups a second") {
		t.Fatalf("the warning must say what it costs and where: %q", got)
	}

	*cgroupDiscoverIv = cgroupstats.DefaultDiscoverInterval
	if got := warnText(agentConfig{}); strings.Contains(got, "discover-interval") {
		t.Fatalf("the default discovery cadence warned about its cost: %q", got)
	}
	*cgroupStatsOn, *cgroupDiscoverIv = false, time.Second
	if got := warnText(agentConfig{}); strings.Contains(got, "discover-interval") {
		t.Fatalf("warned about a pipeline that is off: %q", got)
	}
}

// The startup line reports the effective period, which the constructor may have
// clamped, not the typed one.
func TestCgroupStatsDiscoverIntervalReachesTheSampler(t *testing.T) {
	restoreCgroupFlags(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	*cgroupStatsOn, *cgroupRoot = true, root
	*cgroupDiscoverIv, *cgroupStatsIv = 7*time.Second, time.Second

	var buf bytes.Buffer
	var wg sync.WaitGroup
	p := &pipelines{log: slog.New(slog.NewTextHandler(&buf, nil)), wg: &wg}
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.startCgroupStats(ctx, nil); err != nil {
		t.Fatalf("startCgroupStats: %v", err)
	}
	cancel()
	wg.Wait()
	if p.cgroupSampler == nil {
		t.Fatal("no sampler was published")
	}
	if got := p.cgroupSampler.DiscoverInterval(); got != 7*time.Second {
		t.Errorf("the sampler discovers every %s; -cgroup-stats-discover-interval=7s never reached it", got)
	}
	if !strings.Contains(buf.String(), "discoverInterval=7s") {
		t.Errorf("the startup line does not report the effective discovery interval:\n%s", buf.String())
	}
}

// A configured root that is not cgroup v2 is an operator error and stays fatal,
// unlike a node that runs cgroup v1, which only disables this pipeline.
func TestCgroupStatsFatalOnAnExplicitlyWrongRoot(t *testing.T) {
	restoreCgroupFlags(t)
	root := t.TempDir()
	for _, c := range []string{"cpu", "cpuacct", "memory"} { // the v1 shape
		if err := os.MkdirAll(filepath.Join(root, c), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	*cgroupStatsOn, *cgroupRoot = true, root
	p := &pipelines{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := p.startCgroupStats(context.Background(), nil)
	if err == nil {
		t.Fatal("a -cgroup-stats-root that is not a cgroup v2 hierarchy started anyway")
	}
	if errors.Is(err, cgroupstats.ErrUnsupportedNode) {
		t.Errorf("classified as a node property: an operator's own value must not be quietly dropped, it must be refused: %v", err)
	}
	if p.cgroupSampler != nil {
		t.Error("a failed sampler was published for the shutdown path to export")
	}
}

// A cgroup v1 node disables this pipeline at start, which a dry run cannot
// know, so -check-config reports "requested" and not "on".
func TestConfigSummaryReportsCgroupStatsAsARequestNotAsRunning(t *testing.T) {
	restoreCgroupFlags(t)
	summary := func() string {
		var buf bytes.Buffer
		printConfigSummary(agentConfig{}, slog.New(slog.NewTextHandler(&buf, nil)))
		return buf.String()
	}

	*cgroupStatsOn = true
	got := summary()
	if strings.Contains(got, "cgroupStats=on") {
		t.Errorf("the summary reports cgroupStats=on, which a cgroup v1 node makes false — and it is exactly the node an operator runs -check-config on:\n%s", got)
	}
	if !strings.Contains(got, "cgroupStats=requested") {
		t.Errorf("the summary does not report the request either:\n%s", got)
	}

	*cgroupStatsOn = false
	if got := summary(); !strings.Contains(got, "cgroupStats=off") {
		t.Errorf("a disabled pipeline is not reported as off:\n%s", got)
	}
}

// If perNodePipelinesOff missed -cgroup-stats, a sampler-only agent would take
// its instance identity from a pod name that changes on every restart, resetting
// the node's cumulative history.
func TestCgroupStatsCountsAsAPerNodePipeline(t *testing.T) {
	restoreCgroupFlags(t)
	offs := []*bool{logsOn, metricsOn, cadvisorOn, nodeOn, journaldOn, ingestOn}
	for _, p := range offs {
		old := *p
		*p = false
		t.Cleanup(func() { *p = old })
	}
	*cgroupStatsOn = false
	if !perNodePipelinesOff() {
		t.Fatal("every per-node pipeline is off but perNodePipelinesOff() says otherwise")
	}
	*cgroupStatsOn = true
	if perNodePipelinesOff() {
		t.Fatal("-cgroup-stats is a per-node pipeline; with it on this agent is not a cluster singleton")
	}
}
