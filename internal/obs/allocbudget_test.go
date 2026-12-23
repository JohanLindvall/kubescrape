// SPDX-License-Identifier: MIT

package obs_test

// The self-metrics allocation budgets, all zero:
//
// a pre-bound Inc
// a single-label WithLabelValues+Inc  (the value is the cache key)
// a multi-label WithLabelValues+Inc   (on a cache hit)
//
// Pre-binding is still the rule on per-record paths, since a lookup takes the vec's
// mutex.

import (
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func TestCounterIncIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations; the ceiling is meaningless under it")
	}
	r := metrics.NewRegistry()
	c := r.Counter("kubescrape_budget_inc_total", "budget")
	g := r.Gauge("kubescrape_budget_gauge", "budget")
	if got := testing.AllocsPerRun(2000, func() { c.Inc() }); got != 0 {
		t.Errorf("a pre-bound counter Inc allocated %v per call; want 0", got)
	}
	if got := testing.AllocsPerRun(2000, func() { g.Set(1) }); got != 0 {
		t.Errorf("a pre-bound gauge Set allocated %v per call; want 0", got)
	}
}

func TestSingleLabelResolutionIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations; the ceiling is meaningless under it")
	}
	r := metrics.NewRegistry()
	v := r.CounterVec("kubescrape_budget_wlv_total", "budget", "outcome")
	v.WithLabelValues("ok") // warm the wrapper cache; a miss legitimately allocates
	if got := testing.AllocsPerRun(2000, func() { v.WithLabelValues("ok").Inc() }); got != 0 {
		t.Errorf("a single-label WithLabelValues bump allocated %v per call; want 0", got)
	}
}

// Per-event call sites such as obs.HTTPRequests resolve two-label tuples per call, so
// a cache hit must not allocate the tuple key.
func TestMultiLabelResolutionIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations; the ceiling is meaningless under it")
	}
	r := metrics.NewRegistry()
	v := r.CounterVec("kubescrape_budget_wlv2_total", "budget", "outcome", "pipeline")
	v.WithLabelValues("ok", "logs") // warm the wrapper cache; a miss legitimately allocates
	if got := testing.AllocsPerRun(2000, func() { v.WithLabelValues("ok", "logs").Inc() }); got != 0 {
		t.Errorf("a two-label WithLabelValues bump allocated %v per call; want 0 (the key is built on the stack)", got)
	}
}
