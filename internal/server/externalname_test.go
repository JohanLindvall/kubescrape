// SPDX-License-Identifier: MIT

package server

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// Kubernetes' endpoint controllers skip ExternalName Services, and the API server
// keeps the selector when a Service is changed to that type.
func TestExternalNameServiceYieldsNoTargets(t *testing.T) {
	service := func(rv string, typ corev1.ServiceType, annotated bool) *corev1.Service {
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "web", Namespace: "default", UID: types.UID("svc-web"), ResourceVersion: rv,
				Labels: map[string]string{"app": "web"},
			},
			Spec: corev1.ServiceSpec{
				Type: typ, Selector: map[string]string{"app": "web"},
				Ports: []corev1.ServicePort{{Name: "http", Port: 80}},
			},
		}
		if annotated {
			svc.Annotations = map[string]string{"prometheus.io/scrape": "true"}
		}
		return svc
	}
	for name, annotated := range map[string]bool{"annotation": true, "monitor": false} {
		t.Run(name, func(t *testing.T) {
			st := store.New(time.Minute)
			st.UpsertPod(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "web-1", Namespace: "default", UID: "pod-web-1", ResourceVersion: "1",
					Labels: map[string]string{"app": "web"},
				},
				Spec:   corev1.PodSpec{NodeName: "node1"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.9"},
			})
			monitors := servicemonitors.NewIndex()
			if !annotated {
				if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
					"metadata": map[string]any{"name": "web", "namespace": "default", "uid": "sm-web"},
					"spec": map[string]any{
						"selector":  map[string]any{"matchLabels": map[string]any{"app": "web"}},
						"endpoints": []any{map[string]any{"port": "http"}},
					},
				}}); err != nil {
					t.Fatal(err)
				}
			}
			svcs := services.NewIndex()
			s := New(Config{
				Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
				CacheTTL: 10 * time.Second, Ready: closedChan(),
			})
			for _, step := range []struct {
				rv   string
				typ  corev1.ServiceType
				want int
			}{
				{"1", corev1.ServiceTypeExternalName, 0},
				{"2", corev1.ServiceTypeClusterIP, 1},
				{"3", corev1.ServiceTypeExternalName, 0},
			} {
				svcs.Upsert(service(step.rv, step.typ, annotated))
				served, _ := s.nodeTargets("node1")
				if len(served) != step.want {
					t.Errorf("resourceVersion %s, type %s: %d targets, want %d", step.rv, step.typ, len(served), step.want)
				}
				doc, _ := s.explainPod("default", "web-1")
				if len(doc.Targets) != step.want || len(doc.Services) != step.want {
					t.Errorf("resourceVersion %s, type %s: explain lists %d targets and %d services, want %d of each",
						step.rv, step.typ, len(doc.Targets), len(doc.Services), step.want)
				}
			}
		})
	}
}
