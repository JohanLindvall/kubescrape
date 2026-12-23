// SPDX-License-Identifier: MIT

package attrs

import (
	"fmt"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Build runs once per resource, thousands of times per scrape on a KSM split path. The
// attribute map is pre-sized from the Context and the prefixed label keys are memoised.
func TestBuildAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds allocations")
	}
	ctx := benchContext()
	var b *Builder
	// 22 attributes from a pod with 2 owners, 7 labels and a container: one map
	// allocation plus the pdata values.
	const budget = 26
	if got := testing.AllocsPerRun(200, func() {
		b.Build(pcommon.NewResource(), ctx)
	}); got > budget {
		t.Fatalf("Build allocated %.0f objects, budget %d", got, budget)
	}
}

// The filter runs on every attribute of every resource, so its regexes must not re-run
// for a known key.
func TestFilterApplyIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds allocations")
	}
	f, err := NewFilterFromLists(nil, []string{`k8s\.pod\.label\.internal\..*`, `k8s\.namespace\.label\.internal\..*`})
	if err != nil {
		t.Fatal(err)
	}
	res := pcommon.NewResource()
	for _, k := range benchKeys() {
		res.Attributes().PutStr(k, "v")
	}
	if got := testing.AllocsPerRun(200, func() { f.Apply(res) }); got != 0 {
		t.Fatalf("Filter.Apply allocated %.0f objects per call", got)
	}
}

// The memo must agree with the regexes on a hit, on a hit promoted out of the previous
// generation, and once both generations have turned over.
func TestFilterMemoAgreesWithTheRegexesAcrossRotations(t *testing.T) {
	f, err := NewFilterFromLists([]string{`k8s\..*`}, []string{`k8s\.pod\.label\..*`})
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		"k8s.pod.name", "k8s.pod.label.team", "service.name", "k8s.namespace.label.tier",
	}
	want := map[string]bool{}
	for _, k := range keys {
		want[k] = f.match(k)
		// First call: a miss, which computes and admits.
		if got := f.Keep(k); got != want[k] {
			t.Fatalf("first Keep(%q) = %v, want %v", k, got, want[k])
		}
		// Second call: a hit in the current generation.
		if got := f.Keep(k); got != want[k] {
			t.Fatalf("memoized Keep(%q) = %v, want %v", k, got, want[k])
		}
	}
	// Churn just past one rotation, so the keys sit in the previous generation,
	// where a hit promotes them back.
	for i := range maxFilterKeys {
		f.Keep(fmt.Sprintf("k8s.pod.label.churn-%d", i))
	}
	for _, k := range keys {
		if got := f.Keep(k); got != want[k] {
			t.Fatalf("promoted Keep(%q) = %v, want %v", k, got, want[k])
		}
		if got := f.Keep(k); got != want[k] {
			t.Fatalf("after promotion Keep(%q) = %v, want %v", k, got, want[k])
		}
	}
	// Turn both generations over, so the verdict is computed again.
	for i := range 3 * maxFilterKeys {
		f.Keep(fmt.Sprintf("k8s.pod.label.churn2-%d", i))
	}
	for _, k := range keys {
		if got := f.Keep(k); got != want[k] {
			t.Fatalf("after rotation Keep(%q) = %v, want %v", k, got, want[k])
		}
	}
}
