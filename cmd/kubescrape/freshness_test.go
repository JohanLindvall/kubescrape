// SPDX-License-Identifier: MIT

package main

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/JohanLindvall/kubescrape/internal/owners"
)

// Every event a typed handler delivers must stamp its resource's clock, and a
// registered resource reads 0 until then. The gauge means "this watch is still
// delivering".
func TestInformerHandlersStampFreshness(t *testing.T) {
	var f informerFreshness
	note := f.slot("pods")
	if got := f.snapshot()["pods"]; got != 0 {
		t.Fatalf("a resource with no event yet reads %v, want 0", got)
	}
	var events int
	h := typedHandler(note, func(*corev1.Pod) { events++ }, func(*corev1.Pod) { events++ })
	pod := &corev1.Pod{}
	h.OnAdd(pod, false)
	if got := f.snapshot()["pods"]; got == 0 {
		t.Fatal("an add did not stamp the resource's clock")
	}
	h.OnUpdate(pod, pod.DeepCopy())
	h.OnDelete(cache.DeletedFinalStateUnknown{Obj: pod})
	if events != 3 {
		t.Fatalf("handlers ran %d times, want 3: the stamp must not swallow the event", events)
	}
	if _, ok := f.snapshot()["services"]; ok {
		t.Fatal("an unregistered resource appeared in the snapshot")
	}
}

// A resync replays the informer's own cache, with the same object as both halves
// of the update, even when the watch has stalled. Stamping it would keep the
// gauge fresh through that stall. A distinct object is a real delivery.
func TestAResyncDoesNotStampFreshness(t *testing.T) {
	var f informerFreshness
	var updates int
	typed := typedHandler(f.slot("pods"), func(*corev1.Pod) { updates++ }, func(*corev1.Pod) {})
	var c owners.Changes
	owner := ownerChangeHandler(&c, f.slot("replicasets"))

	pod := &corev1.Pod{}
	rs := &metav1.PartialObjectMetadata{}
	typed.OnUpdate(pod, pod)
	owner.OnUpdate(rs, rs)
	for _, resource := range []string{"pods", "replicasets"} {
		if got := f.snapshot()[resource]; got != 0 {
			t.Errorf("a resync (the same cached object as both halves) stamped %s's clock: a stalled "+
				"watch would read as fresh for as long as the resync timer runs", resource)
		}
	}
	if updates != 1 {
		t.Fatalf("the typed handler ran %d times for the resync, want 1: skipping the stamp must not skip the event", updates)
	}

	typed.OnUpdate(pod, pod.DeepCopy())
	owner.OnUpdate(rs, rs.DeepCopy())
	for _, resource := range []string{"pods", "replicasets"} {
		if got := f.snapshot()[resource]; got == 0 {
			t.Errorf("an update carrying a distinct object did not stamp %s's clock", resource)
		}
	}
}
