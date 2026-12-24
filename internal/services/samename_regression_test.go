// SPDX-License-Identifier: MIT

package services

// A Service recreated under the same name gets a fresh UID, and a relist can
// swallow the predecessor's Delete. The index is keyed by UID, so without the name
// guard the old record keeps yielding targets forever.

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func svcNamed(uid types.UID, name string, annotations map[string]string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns", Name: name, UID: uid,
			Annotations: annotations,
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80}},
		},
	}
}

func TestRecreatedServiceReplacesItsPredecessor(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(svcNamed("uid-old", "web", map[string]string{"prometheus.io/scrape": "true"}))
	// Recreated with the annotation removed and no Delete for the predecessor.
	ix.Upsert(svcNamed("uid-new", "web", nil))

	matched := matching(ix, "ns", map[string]string{"app": "web"})
	if len(matched) != 1 {
		t.Fatalf("want exactly one record for a recreated Service, got %d: %+v", len(matched), matched)
	}
	if matched[0].UID != "uid-new" {
		t.Errorf("live record UID = %q, want uid-new", matched[0].UID)
	}
	if got := matched[0].Annotations["prometheus.io/scrape"]; got != "" {
		t.Errorf("stale annotation %q survived the recreation: the old record is still being served", got)
	}
	if all := ix.All(nil); len(all) != 1 {
		t.Errorf("All() returned %d records, want 1 (the predecessor leaked)", len(all))
	}
}

// A late Delete for the predecessor must not unindex the successor.
func TestLateDeleteOfPredecessorKeepsSuccessor(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(svcNamed("uid-old", "web", nil))
	ix.Upsert(svcNamed("uid-new", "web", nil))
	ix.Delete("ns", "uid-old")

	if matched := matching(ix, "ns", map[string]string{"app": "web"}); len(matched) != 1 || matched[0].UID != "uid-new" {
		t.Fatalf("successor lost to a late predecessor delete: %+v", matched)
	}
	ix.Delete("ns", "uid-new")
	if matched := matching(ix, "ns", map[string]string{"app": "web"}); len(matched) != 0 {
		t.Fatalf("index not empty after deleting the live service: %+v", matched)
	}
}

// A stale byName entry leaks, and makes the next Service to take the name look
// like a replacement of a record that no longer exists.
func TestDeleteClearsTheNameIndex(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(svcNamed("uid-a", "web", nil))
	ix.Upsert(svcNamed("uid-b", "api", nil))
	ix.Delete("ns", "uid-a")

	ix.mu.RLock()
	n, stillThere := len(ix.byName), ix.byName["ns/web"]
	ix.mu.RUnlock()
	if stillThere != "" {
		t.Errorf("byName still maps ns/web to %q after its Service was deleted", stillThere)
	}
	if n != 1 {
		t.Errorf("byName holds %d entries, want 1 (only the live Service)", n)
	}

	// Deleting the last Service also removes the namespace map; an early return
	// there would skip the name cleanup.
	ix.Delete("ns", "uid-b")
	ix.mu.RLock()
	n, nsGone := len(ix.byName), ix.byNamespace["ns"] == nil
	ix.mu.RUnlock()
	if n != 0 || !nsGone {
		t.Errorf("after deleting every Service: byName=%d entries, namespace map gone=%v; want 0, true", n, nsGone)
	}
}

// Without the namespace in the name key, equal names in different namespaces
// would evict each other.
func TestSameNameInDifferentNamespacesCoexist(t *testing.T) {
	ix := NewIndex()
	a := svcNamed("a1", "web", nil)
	a.Namespace = "a"
	b := svcNamed("b1", "web", nil)
	b.Namespace = "b"
	ix.Upsert(a)
	ix.Upsert(b)

	for _, tc := range []struct{ ns, uid string }{{"a", "a1"}, {"b", "b1"}} {
		got := matching(ix, tc.ns, map[string]string{"app": "web"})
		if len(got) != 1 || got[0].UID != tc.uid {
			t.Fatalf("namespace %q: %+v, want exactly uid %s", tc.ns, got, tc.uid)
		}
	}

	a2 := svcNamed("a2", "web", nil)
	a2.Namespace = "a"
	ix.Upsert(a2)
	if got := matching(ix, "a", map[string]string{"app": "web"}); len(got) != 1 || got[0].UID != "a2" {
		t.Errorf("namespace a: %+v, want exactly uid a2", got)
	}
	if got := matching(ix, "b", map[string]string{"app": "web"}); len(got) != 1 || got[0].UID != "b1" {
		t.Errorf("namespace b was disturbed by a replacement in namespace a: %+v", got)
	}
}

func TestDistinctNamesCoexist(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(svcNamed("uid-a", "web", nil))
	ix.Upsert(svcNamed("uid-b", "api", nil))
	if matched := matching(ix, "ns", map[string]string{"app": "web"}); len(matched) != 2 {
		t.Fatalf("want both services, got %d: %+v", len(matched), matched)
	}
}

func TestUpdateInPlaceKeepsOneRecord(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(svcNamed("uid-a", "web", map[string]string{"prometheus.io/scrape": "true"}))
	ix.Upsert(svcNamed("uid-a", "web", map[string]string{"prometheus.io/scrape": "false"}))
	matched := matching(ix, "ns", map[string]string{"app": "web"})
	if len(matched) != 1 {
		t.Fatalf("want 1 record, got %d", len(matched))
	}
	if got := matched[0].Annotations["prometheus.io/scrape"]; got != "false" {
		t.Errorf("update did not take effect: annotation = %q", got)
	}
}
