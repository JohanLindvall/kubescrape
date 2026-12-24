// SPDX-License-Identifier: MIT

package server

// The byte-for-byte contract of the targets route: the ETag is the digest of
// the whole document, so any changed byte, order included, fails here.
// Regenerate it only for a deliberate wire change, and say so in the commit.
//
// The fixture holds the shapes the route's memos and pre-filters could get
// wrong: Services that opt in by annotation, by monitor or not at all, one URL
// reached through two doors, two namespaces, and pods the scrapeable gate
// excludes.

import (
	"encoding/json"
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
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// goldenTargetsETag is the digest of the fixture's document; see the file
// comment before changing it.
const goldenTargetsETag = `"c680f9a97c2cfbeb83121039db23d0e5"`

// goldenTargetsCount makes a failure say something before the digest does.
const goldenTargetsCount = 8

func goldenTargetsServer(t testing.TB) *Server {
	t.Helper()
	st := store.New(time.Minute)

	pod := func(ns, name, ip string, labels, annotations map[string]string, mutate func(*corev1.Pod)) {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: ns, UID: types.UID("uid-" + ns + "-" + name),
				ResourceVersion: "1", Labels: labels, Annotations: annotations,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-" + ns, UID: types.UID("rs-" + ns),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{
					{Name: "metrics", ContainerPort: 9090},
					{Name: "admin", ContainerPort: 9091},
				},
			}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app", ContainerID: "containerd://" + name,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}},
		}
		if mutate != nil {
			mutate(p)
		}
		st.UpsertPod(p)
	}
	scrapeAnn := map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"}

	// prod: web-a is also reached by an annotated Service on the same URL,
	// which donates its view; web-b opts in only through its Services.
	pod("prod", "web-a", "10.1.0.1", map[string]string{"app": "web"}, scrapeAnn, nil)
	pod("prod", "web-b", "10.1.0.2", map[string]string{"app": "web"}, nil, nil)
	// A pod nothing opts in.
	pod("prod", "idle", "10.1.0.3", map[string]string{"app": "idle"}, nil, nil)
	pod("prod", "draining", "10.1.0.4", map[string]string{"app": "web"}, scrapeAnn, func(p *corev1.Pod) {
		now := metav1.NewTime(time.Unix(1700000000, 0))
		p.DeletionTimestamp = &now
	})
	pod("prod", "done", "10.1.0.5", map[string]string{"app": "web"}, scrapeAnn, func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodSucceeded
	})
	pod("prod", "hostnet", "10.9.9.9", map[string]string{"app": "web"}, scrapeAnn, func(p *corev1.Pod) {
		p.Spec.HostNetwork = true
	})
	// staging: a pod a PodMonitor selects directly. It shares only the owner
	// kind with prod, so a too loosely keyed owner memo gives a wrong owner.
	pod("staging", "api", "10.2.0.1", map[string]string{"app": "api"}, scrapeAnn, nil)

	svcs := services.NewIndex()
	svc := func(ns, name string, selector, annotations, labels map[string]string) {
		svcs.Upsert(&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: ns, UID: types.UID("svc-" + ns + "-" + name),
				Labels: labels, Annotations: annotations,
			},
			Spec: corev1.ServiceSpec{Selector: selector, Ports: []corev1.ServicePort{
				{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")},
				{Name: "admin", Port: 81, TargetPort: intstr.FromString("admin")},
			}},
		})
	}
	// Resolves to the same URL as the pod annotation.
	svc("prod", "a-annotated", map[string]string{"app": "web"},
		map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "80"}, nil)
	// Selects the same pods but opts into nothing: the one the filter drops.
	svc("prod", "b-plain", map[string]string{"app": "web"}, nil, map[string]string{"team": "other"})
	svc("prod", "c-monitored", map[string]string{"app": "web"}, nil, map[string]string{"team": "obs"})
	svc("prod", "d-elsewhere", map[string]string{"app": "nobody"},
		map[string]string{"prometheus.io/scrape": "true"}, nil)
	svc("staging", "e-plain", map[string]string{"app": "api"}, nil, nil)

	mons := servicemonitors.NewIndex()
	if err := mons.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm", "namespace": "monitoring"},
		"spec": map[string]any{
			"selector":          map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"namespaceSelector": map[string]any{"any": true},
			"endpoints":         []any{map[string]any{"port": "admin", "path": "/sm"}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := mons.UpsertPodMonitor(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "pm", "namespace": "monitoring"},
		"spec": map[string]any{
			"selector":            map[string]any{"matchLabels": map[string]any{"app": "api"}},
			"namespaceSelector":   map[string]any{"any": true},
			"podMetricsEndpoints": []any{map[string]any{"port": "admin", "path": "/pm"}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	return New(Config{
		Store: st, Services: svcs, Monitors: mons, Resolver: stubResolver{},
		MaxWait: time.Second, CacheTTL: 10 * time.Second, Ready: closedChan(),
	})
}

func TestNodeTargetsResponseIsByteStable(t *testing.T) {
	s := goldenTargetsServer(t)
	targets, built := s.nodeTargets("node1")
	if !built {
		t.Fatal("the fixture's node has pods; built = false")
	}
	if len(targets) != goldenTargetsCount {
		for _, tg := range targets {
			t.Logf("target url=%s source=%s monitor=%s service=%v", tg.URL, tg.Source, tg.Monitor, tg.Service != nil)
		}
		t.Fatalf("targets = %d, want %d", len(targets), goldenTargetsCount)
	}
	body, err := json.Marshal(kubemeta.NodeTargets{Node: "node1", Targets: targets})
	if err != nil {
		t.Fatal(err)
	}
	if got := entityTag(body); got != goldenTargetsETag {
		t.Errorf("node-targets digest = %s, want %s\nbody:\n%s", got, goldenTargetsETag, body)
	}
}
