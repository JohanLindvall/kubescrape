// SPDX-License-Identifier: MIT

package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// collidingMonitors indexes one ServiceMonitor per chain, all resolving to the
// one URL of relabelBombFixture's pod, in chain order.
func collidingMonitors(t *testing.T, chains [][]any) *servicemonitors.Index {
	t.Helper()
	monitors := servicemonitors.NewIndex()
	for i, rules := range chains {
		if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": fmt.Sprintf("sm-%03d", i), "namespace": "default"},
			"spec": map[string]any{
				"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
				"endpoints": []any{map[string]any{"port": "http", "metricRelabelings": rules}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	return monitors
}

func servedRelabelCost(t *testing.T, chain []kubemeta.RelabelRule) int {
	t.Helper()
	total := 0
	for _, r := range chain {
		cost, err := kubemeta.RelabelRegexCost(r.Regex)
		if err != nil {
			t.Fatal(err)
		}
		total += cost
	}
	return total
}

func TestCollidingMonitorsCannotAddUpToAnExpensiveRelabelChain(t *testing.T) {
	const (
		monitorCount = 140
		// Twice the 16,384 units one endpoint may spend.
		budget = 32768
	)
	chains := make([][]any, monitorCount)
	regexes := make([]string, monitorCount)
	for i := range chains {
		// Just under one endpoint's whole budget, in about 100 bytes.
		regexes[i] = fmt.Sprintf("m%03d", i) + strings.Repeat("a{1000}", 16)
		chains[i] = []any{map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"}, "regex": regexes[i],
		}}
	}
	st, svcs := relabelBombFixture(t, 1)
	monitors := collidingMonitors(t, chains)

	before := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value()
	_, targets := fetchTargets(t, st, svcs, monitors)
	if len(targets) != 1 {
		t.Fatalf("got %d targets, want 1 (every monitor resolves to the same URL)", len(targets))
	}
	chain := targets[0].MetricRelabelings
	if cost := servedRelabelCost(t, chain); cost > budget {
		t.Errorf("%d monitors merged to %d rules costing %d, over the budget of %d", monitorCount, len(chain), cost, budget)
	}
	if len(chain) != 2 || chain[0].Regex != regexes[0] || chain[1].Regex != regexes[1] {
		t.Errorf("served %d rules, want the first two monitors' rules", len(chain))
	}
	if got := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value() - before; got != monitorCount-2 {
		t.Errorf("kubescrape_monitor_relabel_chain_capped_total moved by %v, want %d", got, monitorCount-2)
	}
	if doc := fetchExplain(t, st, svcs, monitors, "default", "web-0"); !strings.Contains(doc, "32768 cost units") {
		t.Errorf("/v1/explain does not name the cost limit: %s", truncateDoc(doc))
	}

	h := &recordingHandler{}
	srv := httptest.NewServer(New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{}, Log: slog.New(h), Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &struct{}{})
	warnings := h.matching("metricRelabelings only partly applied")
	if len(warnings) == 0 || !strings.Contains(warnings[0], "costUnits=32768") {
		t.Errorf("the warning does not name the cost limit: %v", warnings)
	}
}

// PodMonitors reach the merge through their own offer, and each URL has its
// own budget.
func TestCollidingPodMonitorsShareOneCostBudgetPerURL(t *testing.T) {
	st, svcs := relabelBombFixture(t, 2)
	monitors := servicemonitors.NewIndex()
	for i := range 5 {
		if err := monitors.UpsertPodMonitor(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": fmt.Sprintf("pm-%d", i), "namespace": "default"},
			"spec": map[string]any{
				"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
				"podMetricsEndpoints": []any{map[string]any{"port": "metrics", "metricRelabelings": []any{map[string]any{
					"action": "drop", "sourceLabels": []any{"__name__"},
					"regex": fmt.Sprintf("m%d", i) + strings.Repeat("a{1000}", 16),
				}}}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	_, targets := fetchTargets(t, st, svcs, monitors)
	if len(targets) != 2 {
		t.Fatalf("got %d targets, want one per pod", len(targets))
	}
	for _, target := range targets {
		if len(target.MetricRelabelings) != 2 {
			t.Errorf("%s carries %d rules, want the first two monitors' rules", target.URL, len(target.MetricRelabelings))
		}
	}
}

// The cost limit must not bind before the rule and byte limits do on chains
// whose cost follows from their text.
func TestPlainTextRelabelChainsAreNotCappedByCost(t *testing.T) {
	const rulesPerMonitor = 64
	chains := make([][]any, 2)
	for i := range chains {
		// 128 rules at just under 16 KiB, source labels included.
		rules := relabelRules(rulesPerMonitor, 110)
		for j, r := range rules {
			r.(map[string]any)["regex"] = fmt.Sprintf("m%d_%02d_", i, j) + strings.Repeat("x", 108)
		}
		chains[i] = rules
	}
	st, svcs := relabelBombFixture(t, 1)
	before := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value()
	_, targets := fetchTargets(t, st, svcs, collidingMonitors(t, chains))
	if len(targets) != 1 || len(targets[0].MetricRelabelings) != scrape.MaxRelabelChainRules {
		t.Fatalf("want one target carrying all %d rules, got %d targets", scrape.MaxRelabelChainRules, len(targets))
	}
	if got := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value() - before; got != 0 {
		t.Errorf("a plain-text chain within the rule and byte limits was capped (%v times)", got)
	}
}
