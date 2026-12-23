// SPDX-License-Identifier: MIT

package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// contributorBombMonitors indexes n cluster-wide ServiceMonitors resolving to
// one URL on the fixture's pod, in the given upsert order. Each carries only an
// interval finer than the previous one's in the index's name order, so all
// contribute without approaching the relabel ceilings.
func contributorBombMonitors(t *testing.T, n int, upsert []int) *servicemonitors.Index {
	t.Helper()
	monitors := servicemonitors.NewIndex()
	for _, i := range upsert {
		if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": contributorBombName(i), "namespace": "default"},
			"spec": map[string]any{
				"selector": map[string]any{"matchLabels": map[string]any{"team": "obs"}},
				"endpoints": []any{map[string]any{
					"port":     "http",
					"interval": strconv.Itoa(n-i) + "s",
				}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	return monitors
}

// contributorBombName is zero-padded so the index's lexical order, which the
// merge folds in, is the numeric one.
func contributorBombName(i int) string {
	return "sm-" + strconv.Itoa(1000000+i) + "-" + strings.Repeat("a", 40)
}

func forwardOrder(n int) []int {
	order := make([]int, 0, n)
	for i := range n {
		order = append(order, i)
	}
	return order
}

// A tenant with edit rights in one namespace can create any number of
// ServiceMonitors resolving to one URL. Each merges into the single served
// target, so no target ceiling applies, and the contributor list must be
// bounded: it is served per pod on every agent poll.
func TestCollidingMonitorsCannotInflateOneTargetsContributorList(t *testing.T) {
	const monitorCount = 2000
	st, svcs := relabelBombFixture(t, 1)
	monitors := contributorBombMonitors(t, monitorCount, forwardOrder(monitorCount))

	before := obs.MonitorContributorsCapped.WithLabelValues("servicemonitor").Value()
	body, targets := fetchTargets(t, st, svcs, monitors)
	if len(targets) != 1 {
		t.Fatalf("got %d targets, want 1 (every monitor resolves to the same URL)", len(targets))
	}
	t.Logf("%d monitors -> %d contributors, %d byte response", monitorCount, len(targets[0].Monitors), len(body))
	if n := len(targets[0].Monitors); n > scrape.MaxContributorsPerTarget {
		t.Errorf("served target lists %d contributing monitors; the per-target ceiling is %d",
			n, scrape.MaxContributorsPerTarget)
	}
	// One pod document is ~1 KiB and the bounded list a few KiB more.
	if len(body) > 32<<10 {
		t.Errorf("node targets document is %d bytes for ONE pod; a tenant-created monitor pile-up must not "+
			"multiply into it", len(body))
	}
	// Lost attribution shows nowhere in the document, so it must be counted.
	if got := obs.MonitorContributorsCapped.WithLabelValues("servicemonitor").Value() - before; got == 0 {
		t.Error("the contributor list was capped without moving kubescrape_monitor_contributors_capped_total")
	}
	// Explain is bounded too, so it answers per URL: the ceiling, the count it
	// refused and the number of verdicts left out.
	doc := fetchExplain(t, st, svcs, monitors, "default", "web-0")
	if !strings.Contains(doc, "per-target ceiling of") || !strings.Contains(doc, "contributors") {
		t.Errorf("/v1/explain does not report the capped contributor list: %s", truncateDoc(doc))
	}
	var parsed explainDoc
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.MergeCeilings) != 1 ||
		parsed.MergeCeilings[0].ContributorsCapped != monitorCount-scrape.MaxContributorsPerTarget {
		t.Errorf("/v1/explain does not say how many monitors the contributor ceiling refused: %+v", parsed.MergeCeilings)
	}
	if len(parsed.Services) != 1 || parsed.Services[0].MonitorsNotShown == 0 {
		t.Errorf("/v1/explain truncated its monitor list without saying so: %s", truncateDoc(doc))
	}
}

// The ceiling must not change what is scraped, and the body must not depend on
// indexing order: it is hashed into the ETag agents revalidate against.
func TestContributorCeilingKeepsTheMergeOrderedAndTheBodyStable(t *testing.T) {
	const monitorCount = 200
	forward := forwardOrder(monitorCount)
	reverse := slices.Clone(forward)
	slices.Reverse(reverse)

	fetch := func(upsert []int) (string, string, kubemeta.ScrapeTarget) {
		st, svcs := relabelBombFixture(t, 1)
		monitors := contributorBombMonitors(t, monitorCount, upsert)
		srv := httptest.NewServer(New(Config{
			Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
			MaxWait: 500 * time.Millisecond, CacheTTL: 10 * time.Second, Ready: closedChan(),
		}).Handler())
		t.Cleanup(srv.Close)
		resp, err := http.Get(srv.URL + "/v1/nodes/node1/targets")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var out struct {
			Targets []kubemeta.ScrapeTarget `json:"targets"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Targets) != 1 {
			t.Fatalf("got %d targets, want 1", len(out.Targets))
		}
		return string(body), resp.Header.Get("ETag"), out.Targets[0]
	}

	fwdBody, fwdETag, fwd := fetch(forward)
	revBody, revETag, _ := fetch(reverse)
	if fwdBody != revBody || fwdETag != revETag {
		t.Errorf("the capped contributor list depends on upsert order; the body and its ETag must not\nforward %s\nreverse %s", fwdETag, revETag)
	}
	// The finest interval wins even though its monitor is past the ceiling.
	if fwd.Interval != "1s" {
		t.Errorf("served interval %q, want the finest (1s): the ceiling must refuse attribution, not merging", fwd.Interval)
	}
	// The served list is the first contributors in encounter order, holder
	// first.
	if len(fwd.Monitors) != scrape.MaxContributorsPerTarget {
		t.Fatalf("contributor list has %d entries, want exactly the ceiling %d",
			len(fwd.Monitors), scrape.MaxContributorsPerTarget)
	}
	for i, m := range fwd.Monitors {
		if want := "default/" + contributorBombName(i); m != want {
			t.Fatalf("contributor %d is %q, want %q (the prefix must be encounter order)", i, m, want)
		}
	}
}

func fetchExplain(t *testing.T, st *store.Store, svcs *services.Index, monitors *servicemonitors.Index, ns, pod string) string {
	t.Helper()
	srv := httptest.NewServer(New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
		MaxWait: 500 * time.Millisecond, CacheTTL: 10 * time.Second, Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/v1/explain/" + ns + "/" + pod)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	doc, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(doc)
}

func truncateDoc(s string) string {
	if len(s) > 2000 {
		return s[:2000] + "…"
	}
	return s
}
