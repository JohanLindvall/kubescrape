// SPDX-License-Identifier: MIT

package server

// Benchmarks for GET /v1/nodes/{node}/targets, which every agent re-fetches
// each scrape cycle. They only report; the cost budgets are in
// targetscost_test.go.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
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

// targetsFixture builds a node of annotated pods, a namespace of Services and
// cluster-wide ServiceMonitors selecting all of them.
type targetsFixture struct {
	pods     int
	services int
	monitors int
	cacheTTL time.Duration
	// ownerGen overrides the owner change token; nil means a constant, which is
	// right for stubResolver.
	ownerGen func() uint64
	// noOwnerGen leaves Config.OwnerGeneration nil, which drops the memo to its
	// wall-clock fallback.
	noOwnerGen bool
	// sharedSelector makes every Service select the pods, so one monitor
	// reaches each pod through all of them.
	sharedSelector bool
	// otherNodeChurn updates a pod on another node between polls, outside the
	// timer; it must not cost this node's memo anything.
	otherNodeChurn bool
}

func (f targetsFixture) build(t testing.TB) *Server {
	t.Helper()
	st := store.New(time.Minute)
	for i := range f.pods {
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("web-%d", i), Namespace: "prod",
				UID: types.UID(fmt.Sprintf("pod-uid-%d", i)), ResourceVersion: "1",
				Labels: map[string]string{"app": "web", "pod-template-hash": strconv.Itoa(i % 8)},
				Annotations: map[string]string{
					"prometheus.io/scrape":         "true",
					"prometheus.io/port":           "9090",
					"app.kubernetes.io/managed-by": "helm",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web", UID: "rs-uid",
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node1",
				Containers: []corev1.Container{{
					Name: "app", Image: "img",
					Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning, PodIP: fmt.Sprintf("10.1.%d.%d", i/256, i%256),
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app", ContainerID: fmt.Sprintf("containerd://c0ffee%06d", i),
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		})
	}
	svcs := services.NewIndex()
	for i := range f.services {
		// One Service selects the pods; the rest are the namespace's ordinary
		// population.
		selector := map[string]string{"app": fmt.Sprintf("other-%d", i)}
		if i == 0 || f.sharedSelector {
			selector = map[string]string{"app": "web"}
		}
		svcs.Upsert(&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("svc-%d", i), Namespace: "prod",
				UID:    types.UID(fmt.Sprintf("svc-uid-%d", i)),
				Labels: map[string]string{"team": "obs"},
			},
			Spec: corev1.ServiceSpec{
				Selector: selector,
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
			},
		})
	}
	monitors := servicemonitors.NewIndex()
	for i := range f.monitors {
		if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": fmt.Sprintf("sm-%d", i), "namespace": "monitoring"},
			"spec": map[string]any{
				"selector":          map[string]any{"matchLabels": map[string]any{"team": "obs"}},
				"namespaceSelector": map[string]any{"any": true},
				"endpoints":         []any{map[string]any{"port": "http"}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	ownerGen := f.ownerGen
	if ownerGen == nil && !f.noOwnerGen {
		ownerGen = func() uint64 { return 0 }
	}
	// Wired unless noOwnerGen: nil would silently measure the memo's wall-clock
	// fallback.
	return New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
		OwnerGeneration: ownerGen,
		MaxWait:         time.Second, CacheTTL: f.cacheTTL, Ready: closedChan(),
	})
}

// benchTargets drives the route over real HTTP. advance is how far the server's
// clock moves between requests, which decides whether the memo has lapsed.
func benchTargets(b *testing.B, f targetsFixture, conditional bool, advance time.Duration) {
	b.Helper()
	s := f.build(b)
	now := time.Now()
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	b.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	var etag string
	if conditional {
		resp, err := http.Get(url)
		if err != nil {
			b.Fatal(err)
		}
		etag = resp.Header.Get("ETag")
		_ = resp.Body.Close()
		if etag == "" {
			b.Fatal("no ETag to revalidate with")
		}
	}
	builds := s.targetBuilds.Load()
	n := 0
	var churn *corev1.Pod
	if f.otherNodeChurn {
		churn = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "churn", Namespace: "prod", UID: "churn-uid"},
			Spec:       corev1.PodSpec{NodeName: "node2"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.0.1"},
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if churn != nil {
			b.StopTimer()
			churn.ResourceVersion = strconv.Itoa(n + 1)
			s.store.UpsertPod(churn)
			b.StartTimer()
		}
		now = now.Add(advance)
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		if conditional {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			b.Fatal(err)
		}
		_ = resp.Body.Close()
		n++
	}
	if n > 0 {
		b.ReportMetric(float64(s.targetBuilds.Load()-builds)/float64(n), "derivations/op")
	}
}

func BenchmarkNodeTargets(b *testing.B) {
	for _, tc := range []struct {
		name string
		f    targetsFixture
	}{
		{"110pods", targetsFixture{pods: 110, cacheTTL: 10 * time.Second}},
		{"110pods_200services", targetsFixture{pods: 110, services: 200, cacheTTL: 10 * time.Second}},
		{"110pods_1000services", targetsFixture{pods: 110, services: 1000, cacheTTL: 10 * time.Second}},
		{"110pods_50monitors", targetsFixture{pods: 110, services: 1, monitors: 50, cacheTTL: 10 * time.Second}},
	} {
		b.Run(tc.name, func(b *testing.B) { benchTargets(b, tc.f, false, 0) })
	}
}

// An agent's poll is normally a conditional GET answered 304. memo_hit freezes
// the clock: a caller asking faster than the max-age it was given.
// agent_cadence advances one scrape interval per request, past the TTL, as one
// agent per node does; the change token must still answer it, so derivations/op
// stays 0 in every arm.
func BenchmarkNodeTargetsRevalidation(b *testing.B) {
	f := targetsFixture{pods: 110, cacheTTL: 10 * time.Second}
	b.Run("memo_hit", func(b *testing.B) { benchTargets(b, f, true, 0) })
	b.Run("agent_cadence", func(b *testing.B) { benchTargets(b, f, true, 30*time.Second) })
	// A pod on another node changes before every poll; the per-node change
	// token must keep this a memo hit.
	churn := f
	churn.otherNodeChurn = true
	b.Run("agent_cadence_other_node_churn", func(b *testing.B) { benchTargets(b, churn, true, 30*time.Second) })
}

// BenchmarkEntityTag measures the ETag digest, which runs over the full body of
// every cached response, 304s included.
func BenchmarkEntityTag(b *testing.B) {
	for _, size := range []int{512, 8 << 10, 256 << 10} {
		body := make([]byte, size)
		for i := range body {
			body[i] = byte('a' + i%26)
		}
		b.Run(strconv.Itoa(size)+"B", func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				tagSink = entityTag(body)
			}
		})
	}
}

var tagSink string
