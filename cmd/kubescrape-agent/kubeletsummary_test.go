// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/promscrape"
)

// restoreKubeletFlags restores the kubelet flags a test changes. They are
// process-global, so tests here must not run in parallel.
func restoreKubeletFlags(t *testing.T) {
	t.Helper()
	endpoint, token, cadvisor, node, summary := *kubeletEndpoint, *kubeletToken, *cadvisorOn, *nodeOn, *summaryOn
	health, interval := *healthMetrics, *scrapeInterval
	metrics, logs := *metricsOn, *logsOn
	t.Cleanup(func() {
		*kubeletEndpoint, *kubeletToken, *cadvisorOn, *nodeOn, *summaryOn = endpoint, token, cadvisor, node, summary
		*healthMetrics, *scrapeInterval = health, interval
		*metricsOn, *logsOn = metrics, logs
	})
}

// If perNodePipelinesOff missed -kubelet-summary, a summary-only agent would take
// its instance identity from a pod name that changes on every restart, resetting
// the node's cumulative history.
func TestKubeletSummaryCountsAsAPerNodePipeline(t *testing.T) {
	restoreKubeletFlags(t)
	for _, p := range []*bool{logsOn, metricsOn, cadvisorOn, nodeOn, journaldOn, ingestOn, cgroupStatsOn} {
		old := *p
		*p = false
		t.Cleanup(func() { *p = old })
	}
	*summaryOn = false
	if !perNodePipelinesOff() {
		t.Fatal("every per-node pipeline is off but perNodePipelinesOff() says otherwise")
	}
	*summaryOn = true
	if perNodePipelinesOff() {
		t.Fatal("-kubelet-summary is a per-node pipeline; with it on this agent is not a cluster singleton")
	}
}

// -kubelet-summary must reach KubeletConfig.Summary and count towards
// startScraper's kubeletScrapes, or no Scraper is built. The kubelet answers 403,
// so the request itself is the evidence.
func TestKubeletSummaryIsScheduledFromItsFlag(t *testing.T) {
	restoreKubeletFlags(t)

	paths := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	// kubeletGet reads the token before it dials.
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}

	*kubeletEndpoint, *kubeletToken = srv.URL, tokenFile
	*cadvisorOn, *nodeOn, *summaryOn = false, false, true
	*metricsOn, *logsOn = false, false
	// The health export needs an exporter and an attribute builder.
	*healthMetrics = false
	*scrapeInterval = time.Hour // one cycle, then park

	var wg sync.WaitGroup
	p := &pipelines{wg: &wg, log: slog.New(slog.NewTextHandler(io.Discard, nil)), kubeletBase: srv.URL}
	ctx, cancel := context.WithCancel(context.Background())
	sc := p.startScraper(ctx)
	if sc == nil {
		t.Fatal("no Scraper was built for an agent whose only pipeline is -kubelet-summary: kubeletScrapes does not count it")
	}

	var got string
	select {
	case got = <-paths:
	case <-time.After(10 * time.Second):
		cancel()
		wg.Wait()
		t.Fatal("the kubelet was never asked for anything; -kubelet-summary reached no schedule")
	}
	cancel()
	wg.Wait()

	if got != "/stats/summary" {
		t.Fatalf("the kubelet was asked for %q, want /stats/summary", got)
	}
	// The scrapes that are off must not be fetched on the same cycle.
	for {
		select {
		case extra := <-paths:
			t.Errorf("fetched %q with -cadvisor=false -node-metrics=false", extra)
			continue
		default:
		}
		break
	}
}

// Without -kubelet-endpoint a kubelet scrape is never scheduled: nothing fails
// and no counter moves. Two of the scrapes default to on.
func TestKubeletScrapeWithoutEndpointWarns(t *testing.T) {
	restoreKubeletFlags(t)
	*kubeletEndpoint = ""

	// Every flag that asked for a kubelet scrape must be named.
	*cadvisorOn, *nodeOn, *summaryOn = true, true, true
	got := strings.Join(configWarnings(agentConfig{}), "\n")
	for _, want := range []string{"-cadvisor", "-node-metrics", "-kubelet-summary", "-kubelet-endpoint"} {
		if !strings.Contains(got, want) {
			t.Errorf("the warning does not name %s:\n%s", want, got)
		}
	}

	*cadvisorOn, *nodeOn, *summaryOn = false, false, true
	got = strings.Join(configWarnings(agentConfig{}), "\n")
	if !strings.Contains(got, "-kubelet-summary") {
		t.Errorf("a summary-only agent with no endpoint was not warned:\n%s", got)
	}
	if strings.Contains(got, "-cadvisor") || strings.Contains(got, "-node-metrics") {
		t.Errorf("the warning names scrapes that were not asked for:\n%s", got)
	}

	// An agent that only tails logs is a legitimate deployment.
	*cadvisorOn, *nodeOn, *summaryOn = false, false, false
	if got := strings.Join(configWarnings(agentConfig{}), "\n"); strings.Contains(got, "-kubelet-endpoint") {
		t.Errorf("warned about an endpoint no pipeline needs:\n%s", got)
	}

	*cadvisorOn, *nodeOn, *summaryOn = true, true, true
	*kubeletEndpoint = "https://10.0.0.1:10250"
	if got := strings.Join(configWarnings(agentConfig{}), "\n"); strings.Contains(got, "-kubelet-endpoint") {
		t.Errorf("warned about a -kubelet-endpoint that IS configured:\n%s", got)
	}
}

// -check-config must reach metrics.pipelines.summary and
// resourceAttributes.pipelines.summary, or a typo is found by a rollout.
func TestSummaryConfigSurfacesReachCheckConfig(t *testing.T) {
	drop := []promscrape.FilterRule{{Action: "drop", Metrics: `k8s\.volume\..+`}}
	prefix := "summary"

	ok := agentConfig{
		Metrics:            &promscrape.MetricsConfig{Pipelines: map[string][]promscrape.FilterRule{"summary": drop}},
		ResourceAttributes: &attrs.Config{Pipelines: map[string]*attrs.Config{"summary": {InstancePrefix: &prefix}}},
	}
	if err := validateConfig(ok, ""); err != nil {
		t.Fatalf("a valid summary pipeline was refused: %v", err)
	}

	// An unknown pipeline name would otherwise silently mean no rules.
	bad := agentConfig{Metrics: &promscrape.MetricsConfig{Pipelines: map[string][]promscrape.FilterRule{"summry": drop}}}
	if err := validateConfig(bad, ""); err == nil || !strings.Contains(err.Error(), "metrics.pipelines") {
		t.Errorf("a misspelled metrics pipeline was accepted: %v", err)
	}
	bad = agentConfig{ResourceAttributes: &attrs.Config{Pipelines: map[string]*attrs.Config{"summry": {InstancePrefix: &prefix}}}}
	if err := validateConfig(bad, ""); err == nil || !strings.Contains(err.Error(), "resourceAttributes") {
		t.Errorf("a misspelled resourceAttributes pipeline was accepted: %v", err)
	}
}

// A pipeline missing from the summary reads as "not configured".
func TestKubeletSummaryIsInTheConfigSummary(t *testing.T) {
	restoreKubeletFlags(t)
	summary := func() string {
		var buf strings.Builder
		printConfigSummary(agentConfig{}, slog.New(slog.NewTextHandler(&buf, nil)))
		return buf.String()
	}

	*summaryOn = true
	if got := summary(); !strings.Contains(got, "summary=on") {
		t.Errorf("the config summary does not report the kubelet summary scrape:\n%s", got)
	}
	*summaryOn = false
	if got := summary(); !strings.Contains(got, "summary=off") {
		t.Errorf("a disabled pipeline is not reported as off:\n%s", got)
	}
}
