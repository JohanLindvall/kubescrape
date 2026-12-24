// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"fmt"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// AuthSecretRefs runs on every /v1/scrape-auth request, so while the index's
// change token stands still it must not harvest every monitor again under the lock
// the informer's writes contend for.
func TestAuthSecretRefsIsFreeWhileTheMonitorsAreUnchanged(t *testing.T) {
	if testrace.Enabled {
		t.Skip("allocation budgets are meaningless under -race")
	}
	ix := NewIndex()
	for i := range 20 {
		if err := ix.Upsert(monitorWithSecret("sm", i)); err != nil {
			t.Fatal(err)
		}
		if err := ix.UpsertPodMonitor(monitorWithSecret("pm", i)); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(ix.AuthSecretRefs().refs); n != 40 {
		t.Fatalf("allowlist has %d refs, want 40", n)
	}

	builds := ix.authBuilds.Load()
	if got := testing.AllocsPerRun(100, func() {
		if !ix.AuthSecretRefs().Has("sm-3/tok/token") {
			t.Fatal("allowlist lost an entry")
		}
	}); got != 0 {
		t.Errorf("a scrape-auth allowlist check allocates %.0f times while the monitors have not changed: "+
			"the whole cluster's endpoints are being re-harvested per request, on the route that holds "+
			"cluster-wide secrets: get", got)
	}
	if got := ix.authBuilds.Load() - builds; got != 0 {
		t.Errorf("the allowlist was rebuilt %d times with nothing changed", got)
	}
}

// The memo stands between /v1/scrape-auth and a general secret-read API: a
// mutation that fails to move the change token would leave a removed monitor's
// credential readable.
func TestAuthSecretRefsFollowsEveryMutation(t *testing.T) {
	ix := NewIndex()
	has := func(what, ref string, want bool) {
		t.Helper()
		if ok := ix.AuthSecretRefs().Has(ref); ok != want {
			t.Fatalf("after %s: allowlisted(%q) = %v, want %v (refs %v)", what, ref, ok, want, ix.AuthSecretRefs().refs)
		}
	}

	has("an empty index", "sm-0/tok/token", false)
	if err := ix.Upsert(monitorWithSecret("sm", 0)); err != nil {
		t.Fatal(err)
	}
	has("an added ServiceMonitor", "sm-0/tok/token", true)

	if err := ix.UpsertPodMonitor(monitorWithSecret("pm", 0)); err != nil {
		t.Fatal(err)
	}
	has("an added PodMonitor", "pm-0/tok/token", true)

	// An update that renames the referenced key: the old ref must go.
	updated := monitorWithSecret("sm", 0)
	updated.SetResourceVersion("2")
	eps, _, _ := unstructured.NestedSlice(updated.Object, "spec", "endpoints")
	ep := eps[0].(map[string]any)
	ep["bearerTokenSecret"] = map[string]any{"name": "tok", "key": "rotated"}
	if err := unstructured.SetNestedSlice(updated.Object, eps, "spec", "endpoints"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Upsert(updated); err != nil {
		t.Fatal(err)
	}
	has("an updated ServiceMonitor", "sm-0/tok/token", false)
	has("an updated ServiceMonitor", "sm-0/tok/rotated", true)

	ix.DeletePodMonitor("pm-0", "mon")
	has("a deleted PodMonitor", "pm-0/tok/token", false)

	// An unparseable update removes the monitor, so the allowlist must shrink.
	broken := monitorWithSecret("sm", 0)
	broken.SetResourceVersion("3")
	if err := unstructured.SetNestedField(broken.Object, "not-a-selector", "spec", "selector"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Upsert(broken); err == nil {
		t.Fatal("an unparseable update was accepted")
	}
	has("an unparseable update", "sm-0/tok/rotated", false)
	// TestPodMonitorUnparseableUpdateRemoves covers the PodMonitor arm.

	// An informer resync must neither drop the ref nor rebuild the allowlist.
	recreated := monitorWithSecret("sm", 0)
	recreated.SetResourceVersion("4")
	if err := ix.Upsert(recreated); err != nil {
		t.Fatal(err)
	}
	has("a re-created ServiceMonitor", "sm-0/tok/token", true)
	builds := ix.authBuilds.Load()
	if err := ix.Upsert(recreated.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	has("a re-delivery of the same ServiceMonitor", "sm-0/tok/token", true)
	if got := ix.authBuilds.Load() - builds; got != 0 {
		t.Errorf("a same-resourceVersion re-delivery rebuilt the allowlist %d times", got)
	}

	ix.Delete("sm-0", "mon")
	has("a deleted ServiceMonitor", "sm-0/tok/token", false)
}

// monitorWithSecret builds a monitor in namespace "<kind>-<i>" whose single
// endpoint references Secret "tok" key "token". kind is "sm" (a
// ServiceMonitor) or "pm" (a PodMonitor), and names the namespace too.
func monitorWithSecret(kind string, i int) *unstructured.Unstructured {
	crKind := map[string]string{"sm": "ServiceMonitor", "pm": "PodMonitor"}[kind]
	return crObject(crKind, fmt.Sprintf("%s-%d", kind, i), "mon", "1", map[string]any{
		"selector": map[string]any{"matchLabels": map[string]any{"app": "x"}},
		endpointsKey(crKind): []any{map[string]any{
			"port":              "metrics",
			"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
		}},
	})
}

// 200 ServiceMonitors and 200 PodMonitors with one secret-bearing endpoint each.
func BenchmarkAuthSecretRefs(b *testing.B) {
	b.Run("Build", func(b *testing.B) {
		ix := benchIndex(b)
		b.ReportAllocs()
		for b.Loop() {
			_ = ix.buildAuthSecretRefs()
		}
	})
	b.Run("Memoised", func(b *testing.B) {
		ix := benchIndex(b)
		_ = ix.AuthSecretRefs() // the one build the loop then reuses
		b.ReportAllocs()
		for b.Loop() {
			_ = ix.AuthSecretRefs()
		}
	})
}

func benchIndex(b *testing.B) *Index {
	b.Helper()
	ix := NewIndex()
	for i := range 200 {
		if err := ix.Upsert(monitorWithSecret("sm", i)); err != nil {
			b.Fatal(err)
		}
		if err := ix.UpsertPodMonitor(monitorWithSecret("pm", i)); err != nil {
			b.Fatal(err)
		}
	}
	if n := len(ix.AuthSecretRefs().refs); n != 400 {
		b.Fatalf("the fixture holds %d refs, want 400", n)
	}
	return ix
}
