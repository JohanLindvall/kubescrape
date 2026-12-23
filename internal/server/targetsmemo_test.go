// SPDX-License-Identifier: MIT

package server

// Every agent re-derives the targets route each scrape cycle, so these pin the
// work it must not repeat.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// The Services snapshot depends only on the index's change token, so an
// unchanged index must not be read again. Index.Reads counts locked reads.
func TestNodeTargetsSnapshotsTheServicesIndexOnlyWhenItChanges(t *testing.T) {
	f := targetsFixture{pods: 40, services: 20}
	s := f.build(t)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	getJSON(t, url, http.StatusOK, nil) // fills the memo
	before := s.services.Reads()
	for range 10 {
		getJSON(t, url, http.StatusOK, nil)
	}
	if got := s.services.Reads() - before; got != 0 {
		t.Errorf("locked Services-index reads across 10 unchanged requests = %d, want 0.\n"+
			"The snapshot is memoised against services.Index.Generation; if this is nonzero the "+
			"memo has stopped hitting and every agent in the fleet is paying the copy and the sort "+
			"again on every scrape cycle.", got)
	}
}

// A memo that is not invalidated would serve a deleted Service as a live
// target.
func TestNodeTargetsSnapshotIsRetakenAfterAServiceChanges(t *testing.T) {
	f := targetsFixture{pods: 5, services: 3}
	s := f.build(t)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	getJSON(t, url, http.StatusOK, nil)
	before := s.services.Reads()
	s.services.Delete("prod", "svc-uid-0")
	getJSON(t, url, http.StatusOK, nil)
	if got := s.services.Reads() - before; got == 0 {
		t.Error("the Services index was not re-read after a Delete: the memo is not invalidating")
	}
}

// sortTargets must permute an index instead of using sort.Slice, whose reflect
// swapper allocates and which moves whole ScrapeTargets.
func TestSortTargetsDoesNotAllocateAReflectSwapper(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	f := fleetFixture{nodes: 4, podsPerNode: 110, namespaces: 4, otherServices: 5}
	s := f.build(t)
	targets, _ := s.nodeTargets("node-1")
	if len(targets) < 100 {
		t.Fatalf("fixture produced %d targets, want a sortable list", len(targets))
	}
	// One allocation: the int32 permutation.
	const budget = 1
	if got := testing.AllocsPerRun(100, func() { sortTargets(targets) }); got > budget {
		t.Errorf("sortTargets allocations = %v, want <= %d.\n"+
			"A comparison sort over the targets themselves reintroduces the reflect swapper "+
			"AND moves the pod document once per swap.", got, budget)
	}
}

// A tenant can create any number of monitors resolving to one URL, so each
// extra one must cost only the rendered URL string: no throttle key, regexp
// parse or target.
func TestCollidingMonitorsCostOneAllocationEachToRefuse(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	allocsAt := func(n int) float64 {
		mons := make([]unionMonitor, 0, n)
		for i := range n {
			// Mergeable, so each reaches the contributor list, but identical:
			// two charts declaring the same scrape.
			mons = append(mons, unionMonitor{
				name:      fmt.Sprintf("sm-%03d", i),
				endpoints: []map[string]any{{"port": "http", "interval": "30s"}},
			})
		}
		s := unionServer(t, 1, mons)
		s.nodeTargets("node1") // warm the monitor→Service and Services memos
		return testing.AllocsPerRun(20, func() { targetSink, _ = s.nodeTargets("node1") })
	}
	a50, a100 := allocsAt(50), allocsAt(100)
	marginal := (a100 - a50) / 50
	// One allocation is the rendered URL; the slack absorbs map growth in the
	// offer dedup and contributor list.
	const budget = 2.0
	t.Logf("allocations for one node's targets: %.0f at 50 colliding monitors, %.0f at 100 "+
		"(%.2f per monitor; it was 7.04 before the three fixes above)", a50, a100, marginal)
	if marginal > budget {
		t.Errorf("allocations per colliding monitor = %.2f (%.0f at 50, %.0f at 100), want <= %.1f.\n"+
			"Something on the merge path is allocating per REFUSED monitor again — the ceiling's "+
			"dedupe key, a multi-allocation URL render, or a re-parse of an interval both sides spell "+
			"the same way.", marginal, a50, a100, budget)
	}
}
