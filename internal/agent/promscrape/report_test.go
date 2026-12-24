// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// An empty target list moves no other counter: no scrape runs, so none fails.
func TestEmptyTargetListWarnsOnceAndRecovers(t *testing.T) {
	var buf strings.Builder
	s := debugScraper(Config{Node: "node1", Exporter: &captureExporter{}, Targets: staticTargets{}}, &buf)

	s.reportTargetSet(0, nil)
	if obs.ScrapeTargets.Value() != 0 {
		t.Errorf("gauge = %v, want 0", obs.ScrapeTargets.Value())
	}
	if n := strings.Count(buf.String(), "NO scrape targets"); n != 1 {
		t.Fatalf("warned %d times on the transition, want 1; log %q", n, buf.String())
	}
	s.reportTargetSet(0, nil)
	if n := strings.Count(buf.String(), "NO scrape targets"); n != 1 {
		t.Errorf("warned %d times, want 1 (the condition is unchanged)", n)
	}
	if !strings.Contains(buf.String(), "note=") {
		t.Error("the warning carries no remediation hint")
	}

	s.reportTargetSet(1, []kubemeta.ScrapeTarget{testTarget("http://a:1")})
	if !strings.Contains(buf.String(), "scrape targets discovered") {
		t.Errorf("the recovery was not reported; log %q", buf.String())
	}
	if obs.ScrapeTargets.Value() != 1 {
		t.Errorf("gauge = %v, want 1", obs.ScrapeTargets.Value())
	}
	// The throttle is re-armed by recovery, not by the clock, so a second outage is
	// reported.
	s.reportTargetSet(0, nil)
	if n := strings.Count(buf.String(), "NO scrape targets"); n != 2 {
		t.Errorf("warned %d times, want 2 (a fresh outage re-warns)", n)
	}
}

// A failed FETCH must not be read as "this node has no targets", which would blame
// discovery for a metadata-service outage.
func TestAFailedTargetFetchIsNotAnEmptyTargetSet(t *testing.T) {
	var buf strings.Builder
	s := debugScraper(Config{
		Node: "node1", Interval: time.Hour, Exporter: &captureExporter{},
		Targets: failingTargets{},
	}, &buf)
	s.cycle(context.Background())
	if strings.Contains(buf.String(), "NO scrape targets") {
		t.Errorf("a failed fetch was reported as an empty target set: %q", buf.String())
	}
	if !strings.Contains(buf.String(), "fetching scrape targets") {
		t.Errorf("the fetch failure was not reported: %q", buf.String())
	}
}

// A target dropped by the transforms file's hook looks like one discovery never returned,
// so the hook must report what it took.
func TestTargetHookDropsAreReported(t *testing.T) {
	var buf strings.Builder
	s := debugScraper(Config{
		Node: "node1", Interval: time.Hour, Exporter: &captureExporter{},
		Targets:    staticTargets{testTarget("http://a:1"), testTarget("http://b:2")},
		TargetHook: func([]kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget { return nil },
	}, &buf)
	s.cycle(context.Background())
	got := buf.String()
	if !strings.Contains(got, "targets: hook changed the target list") || !strings.Contains(got, "dropped=2") {
		t.Errorf("the hook's drops were not reported; log %q", got)
	}
}

// A hook that drops everything is the transforms file's doing, so the warning must not
// send the operator to the metadata service. A change of cause is news, and re-warns.
func TestAHookThatDropsEveryTargetIsNamedAsTheCause(t *testing.T) {
	const (
		blamesHook      = "targets: hook dropped every scrape target"
		blamesDiscovery = "the metadata service returned NO scrape targets"
	)
	var buf strings.Builder
	s := debugScraper(Config{
		Node: "node1", Interval: time.Hour, Exporter: &captureExporter{},
		Targets:    staticTargets{testTarget("http://a:1"), testTarget("http://b:2")},
		TargetHook: func([]kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget { return nil },
	}, &buf)
	s.cycle(context.Background())
	s.cycle(context.Background())
	got := buf.String()
	if strings.Count(got, blamesHook) != 1 || !strings.Contains(got, "discovered=2") {
		t.Errorf("want one warning naming the hook and the 2 targets it dropped; log %q", got)
	}
	if strings.Contains(got, blamesDiscovery) {
		t.Errorf("the hook's drops were blamed on the metadata service; log %q", got)
	}

	buf.Reset()
	s.cfg.Targets = staticTargets{}
	s.cycle(context.Background())
	if got := buf.String(); !strings.Contains(got, blamesDiscovery) || strings.Contains(got, blamesHook) {
		t.Errorf("discovery found nothing, but the warning does not say so; log %q", got)
	}
}

// Three different mechanisms produce targets, so the line counts them by source.
func TestTargetSourcesCensus(t *testing.T) {
	pod := testTarget("http://a:1")
	pod.Source = "pod"
	mon := testTarget("http://b:2")
	mon.Source = "servicemonitor"
	bare := testTarget("http://c:3")
	if got := targetSources([]kubemeta.ScrapeTarget{mon, pod, bare}); got != "pod=1,servicemonitor=1,unknown=1" {
		t.Errorf("targetSources = %q", got)
	}
}
