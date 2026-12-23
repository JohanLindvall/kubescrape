// SPDX-License-Identifier: MIT

package server

// Explain must describe the targets nodeTargets serves. Both sweep a monitor's
// endpoints once per Service selecting the pod, and MergeMonitorEndpoint is a
// fold, so a repeated offer must be suppressed on both paths. One Service
// cannot show a difference; these tests vary the count.
//
// They compare the derived targets, because the document leaves out the merged
// relabel chain.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// summarise renders served targets the way the document does.
func summarise(ts []kubemeta.ScrapeTarget) []explainTarget {
	out := make([]explainTarget, 0, len(ts))
	for _, t := range ts {
		out = append(out, explainTarget{URL: t.URL, Source: t.Source, Monitor: t.Monitor, Monitors: t.Monitors})
	}
	return out
}

// describe renders the target's identity and everything the merge touches:
// chain, cadence and auth.
func describe(t kubemeta.ScrapeTarget) string {
	chain := make([]string, len(t.MetricRelabelings))
	for i, r := range t.MetricRelabelings {
		chain[i] = r.Action + ":" + r.Regex
	}
	return fmt.Sprintf("url=%s source=%s monitor=%s monitors=%v chain=%v interval=%q timeout=%q auth=%q",
		t.URL, t.Source, t.Monitor, t.Monitors, chain,
		t.Interval, t.ScrapeTimeout, t.AuthSecret)
}

// assertParity compares explain's targets for the pod with the node's list.
func assertParity(t *testing.T, s *Server) {
	t.Helper()
	doc, explained := s.explainPod("default", "web-1")
	served, _ := s.nodeTargets("node1")

	if len(explained) != len(served) {
		t.Fatalf("explain derived %d targets, the node list serves %d:\nexplain %v\nserved  %v",
			len(explained), len(served), summarise(explained), summarise(served))
	}
	// nodeTargets sorts and explain lists in encounter order. Every fixture
	// here has one URL per pod, so sorting by URL hides no content difference.
	byURL := func(a, b kubemeta.ScrapeTarget) int { return strings.Compare(a.URL, b.URL) }
	e, sv := slices.Clone(explained), slices.Clone(served)
	slices.SortStableFunc(e, byURL)
	slices.SortStableFunc(sv, byURL)
	for i := range e {
		if got, want := describe(e[i]), describe(sv[i]); got != want {
			t.Errorf("explain and the served target list disagree about a target:\nexplain %s\nserved  %s", got, want)
		}
	}
	got := slices.Clone(doc.Targets)
	slices.SortStableFunc(got, func(a, b explainTarget) int { return strings.Compare(a.URL, b.URL) })
	if want := summarise(sv); !slices.EqualFunc(got, want, sameExplainTarget) {
		t.Errorf("explain document targets = %+v, served = %+v", got, want)
	}
	if len(doc.Targets) == 0 {
		t.Error("fixture explains no targets at all; it cannot show parity of anything")
	}
}

func sameExplainTarget(a, b explainTarget) bool {
	return a.URL == b.URL && a.Source == b.Source && a.Monitor == b.Monitor &&
		slices.Equal(a.Monitors, b.Monitors)
}

// Equal chains are the sensitive case: the merge skips a chain identical to the
// holder's, but a repeat through a second Service meets the holder's already
// grown chain.
func TestExplainAgreesWithTheServedTargetsAcrossMatchingServices(t *testing.T) {
	chains := map[string][]unionMonitor{
		"equal": {
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "x_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "x_.*")}}}},
		},
		"subset": {
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*"), rule("drop", "b_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
		},
		"disjoint": {
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "b_.*")}}}},
		},
		// A bare endpoint must stay out of the contributor list on both paths.
		"with-a-bare-monitor": {
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http"}}},
			{"sm-c", []map[string]any{{"port": "http", "interval": "10s"}}},
		},
		// A single scrape cannot honour both credentials; both paths must pick
		// the same one.
		"conflicting-auth": {
			{"sm-a", []map[string]any{{"port": "http", "bearerTokenSecret": map[string]any{"name": "tok-a", "key": "token"}}}},
			{"sm-b", []map[string]any{{"port": "http", "bearerTokenSecret": map[string]any{"name": "tok-b", "key": "token"}}}},
		},
		// The holder has no auth, so the second monitor's is adopted, which
		// counts as a contribution.
		"adopted-auth": {
			{"sm-a", []map[string]any{{"port": "http"}}},
			{"sm-b", []map[string]any{{"port": "http", "bearerTokenSecret": map[string]any{"name": "tok-b", "key": "token"}}}},
		},
	}
	for name, mons := range chains {
		for _, n := range []int{1, 2, 3} {
			t.Run(fmt.Sprintf("%s/%d-services", name, n), func(t *testing.T) {
				assertParity(t, unionServer(t, n, mons))
			})
		}
	}
}

// Over HTTP, so a handler that derived its own targets instead of calling
// explainPod would fail.
func TestExplainRouteAgreesWithTheTargetsRoute(t *testing.T) {
	s := unionServer(t, 2, []unionMonitor{
		{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*"), rule("drop", "b_.*")}}}},
		{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
	})
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)

	var targets struct {
		Targets []dedupTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &targets)
	var doc struct {
		Targets []explainTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/explain/default/web-1", http.StatusOK, &doc)

	if len(targets.Targets) != 1 || len(doc.Targets) != 1 {
		t.Fatalf("want one target on each route, got %d served and %d explained", len(targets.Targets), len(doc.Targets))
	}
	served, explained := targets.Targets[0], doc.Targets[0]
	if served.URL != explained.URL || served.Source != explained.Source || served.Monitor != explained.Monitor {
		t.Errorf("explained %+v, served %+v", explained, served)
	}
	if !slices.Equal(served.Monitors, explained.Monitors) {
		t.Errorf("explained monitors = %v, served = %v", explained.Monitors, served.Monitors)
	}
}

// The list is also asserted by value, since a shared bug would make both paths
// agree on a wrong one. Equal chains contribute nothing; disjoint ones list
// both.
func TestExplainContributorListIsTheUnionWhateverTheServiceCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		mons []unionMonitor
		want []string // nil = the field must be absent
	}{
		{"equal chains contribute nothing", []unionMonitor{
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "x_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "x_.*")}}}},
		}, nil},
		{"disjoint chains list both", []unionMonitor{
			{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
			{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "b_.*")}}}},
		}, []string{"default/sm-a", "default/sm-b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, n := range []int{1, 2, 3} {
				doc, _ := unionServer(t, n, tc.mons).explainPod("default", "web-1")
				if len(doc.Targets) != 1 {
					t.Fatalf("%d services: want one explained target, got %+v", n, doc.Targets)
				}
				if got := doc.Targets[0].Monitors; !slices.Equal(got, tc.want) {
					t.Errorf("%d services: explained monitors = %v, want %v", n, got, tc.want)
				}
			}
		})
	}
}

// A second Service's offer of the same declaration folds nothing, so its
// verdict must not say "merged".
func TestExplainReportsARepeatedOfferAsAlreadyFolded(t *testing.T) {
	doc, _ := unionServer(t, 2, []unionMonitor{
		{"sm-a", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("keep", "a_.*")}}}},
		{"sm-b", []map[string]any{{"port": "http", "metricRelabelings": []any{rule("drop", "b_.*")}}}},
	}).explainPod("default", "web-1")

	if len(doc.Services) != 2 {
		t.Fatalf("want two matched Services, got %+v", doc.Services)
	}
	first := doc.Services[0].Monitors
	if len(first) != 2 {
		t.Fatalf("first service monitors = %+v, want two endpoint verdicts", first)
	}
	if first[0].Note != "" || !first[0].Resolved {
		t.Errorf("holder verdict = %+v, want a resolved endpoint with no note", first[0])
	}
	if want := "merged into the target already held"; !strings.Contains(first[1].Note, want) {
		t.Errorf("second monitor's verdict = %q, want it to say %q", first[1].Note, want)
	}
	// Second Service: both are repeats.
	for _, em := range doc.Services[1].Monitors {
		if !em.Resolved || em.URL == "" {
			t.Errorf("repeat verdict %+v: the endpoint still resolves through this Service", em)
		}
		if want := "already folded in through an earlier Service"; !strings.Contains(em.Note, want) {
			t.Errorf("repeat verdict note = %q, want it to say %q", em.Note, want)
		}
	}
}

// Explain must not move the derivation's decision counters, or asking the
// question manufactures the rate it is asked about. The served path must still
// count.
func TestExplainMovesNoCappedCounterWhileTheServedPathStillDoes(t *testing.T) {
	const endpoints = 20
	eps := make([]any, 0, endpoints)
	for i := range endpoints {
		eps = append(eps, map[string]any{"port": "http", "path": "/m" + strconv.Itoa(i)})
	}
	monitors := newMonitorIndex(t, "sm-many", eps)
	s, srv := capFixture(t, nil, monitorSelectedService(), monitors)

	before := obs.ScrapeTargetsCapped.Value()
	var doc explainDoc
	for range 3 {
		getJSON(t, srv.URL+"/v1/explain/default/web-1", http.StatusOK, &doc)
	}
	if moved := obs.ScrapeTargetsCapped.Value() - before; moved != 0 {
		t.Errorf("three /v1/explain requests moved kubescrape_scrape_targets_capped_total by %v; it must move none", moved)
	}
	if want := endpoints - scrape.MaxPortsPerPod; doc.CappedTargets != want {
		t.Errorf("doc.cappedTargets = %d, want %d", doc.CappedTargets, want)
	}

	before = obs.ScrapeTargetsCapped.Value()
	if _, ok := s.nodeTargets("node1"); !ok {
		t.Fatal("nodeTargets returned not-ok")
	}
	if moved, want := obs.ScrapeTargetsCapped.Value()-before, float64(endpoints-scrape.MaxPortsPerPod); moved != want {
		t.Errorf("the served derivation moved the capped counter by %v, want %v", moved, want)
	}
}
