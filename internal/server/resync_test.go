// SPDX-License-Identifier: MIT

package server

// A resync re-delivers every object unchanged each `-resync` period. The
// indexes' change tokens must move only on a real change, or each resync
// invalidates the expensive monitor-to-Service memo.

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

func TestResyncOfUnchangedObjectsDoesNotRebuildTheMonitorMemo(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	monitors := servicemonitors.NewIndex()
	svcs := services.NewIndex()
	s := New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
		MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})

	// Each object carries the resourceVersion the API server stamped.
	svc := func(rv, port string) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "web", Namespace: "default", UID: types.UID("svc-uid"), ResourceVersion: rv,
			},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": "web"},
				Ports:    []corev1.ServicePort{{Name: port, Port: 80, TargetPort: intstr.FromInt32(9090)}},
			},
		}
	}
	mon := func(rv, port string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": "m", "namespace": "default", "resourceVersion": rv},
			"spec": map[string]any{
				"selector":  map[string]any{"matchLabels": map[string]any{"app": "web"}},
				"endpoints": []any{map[string]any{"port": port}},
			},
		}}
	}
	svcs.Upsert(svc("7", "http"))
	if err := monitors.Upsert(mon("11", "http")); err != nil {
		t.Fatal(err)
	}
	s.nodeTargets("node1")
	if n := s.monBuilds.Load(); n != 1 {
		t.Fatalf("builds after the first request = %d, want 1", n)
	}

	for range 3 {
		svcs.Upsert(svc("7", "http"))
		if err := monitors.Upsert(mon("11", "http")); err != nil {
			t.Fatal(err)
		}
		s.nodeTargets("node1")
	}
	if n := s.monBuilds.Load(); n != 1 {
		t.Fatalf("builds after three resyncs = %d, want 1: a re-delivery that changes nothing must "+
			"not invalidate the monitor→Service memo", n)
	}

	svcs.Upsert(svc("8", "metrics"))
	s.nodeTargets("node1")
	if n := s.monBuilds.Load(); n != 2 {
		t.Fatalf("builds after a Service edit = %d, want 2", n)
	}
	if err := monitors.Upsert(mon("12", "metrics")); err != nil {
		t.Fatal(err)
	}
	s.nodeTargets("node1")
	if n := s.monBuilds.Load(); n != 3 {
		t.Fatalf("builds after a monitor edit = %d, want 3", n)
	}
}
