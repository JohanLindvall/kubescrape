// SPDX-License-Identifier: MIT

package server

// Every agent re-fetches the targets route each scrape cycle, so these budgets
// fail the build when its scaling regresses.

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A conditional GET must be answered without deriving the response. The clock
// is held still, so either validation path passes; polling past the TTL is
// TestNodeTargetsMemoServesAConformingClient's subject.
func TestNodeTargetsRevalidationDoesNotRebuild(t *testing.T) {
	f := targetsFixture{pods: 20, services: 5, cacheTTL: 10 * time.Second}
	s := f.build(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	etag := getETag(t, url, "")
	if etag == "" {
		t.Fatal("no ETag on the first response")
	}
	if n := s.targetBuilds.Load(); n != 1 {
		t.Fatalf("builds after the first request = %d, want 1", n)
	}

	for range 5 {
		status, _ := conditionalGet(t, url, etag)
		if status != http.StatusNotModified {
			t.Fatalf("revalidation status = %d, want 304", status)
		}
	}
	if n := s.targetBuilds.Load(); n != 1 {
		t.Errorf("builds after five revalidations = %d, want 1: a 304 must not derive the response", n)
	}

	// The memo never serves a body, so a request without a validator is a full
	// 200.
	if got := getETag(t, url, ""); got != etag {
		t.Errorf("unconditional GET returned ETag %q, want %q", got, etag)
	}
	if n := s.targetBuilds.Load(); n != 2 {
		t.Errorf("builds after an unconditional GET = %d, want 2", n)
	}

	// A validator that does not match rebuilds, because the answer is a body.
	if status, _ := conditionalGet(t, url, `"stale"`); status != http.StatusOK {
		t.Errorf("stale validator status = %d, want 200", status)
	}
	if n := s.targetBuilds.Load(); n != 3 {
		t.Errorf("builds after a stale validator = %d, want 3", n)
	}

	// Past the TTL but with every change token agreeing: still a 304 without a
	// derivation. TestNodeTargetsMemoRebuildsWhenAnySourceChanges bounds
	// staleness.
	now = now.Add(11 * time.Second)
	if status, _ := conditionalGet(t, url, etag); status != http.StatusNotModified {
		t.Errorf("status = %d, want 304 (the content is in fact unchanged)", status)
	}
	if n := s.targetBuilds.Load(); n != 3 {
		t.Errorf("builds after the TTL lapsed = %d, want 3: with the change token unchanged, "+
			"age alone must not force a rebuild", n)
	}
}

// -metadata-cache-ttl=0 asks for a freshly derived answer every time, so
// nothing may be memoised.
func TestNodeTargetsNotMemoisedWithoutTTL(t *testing.T) {
	s := targetsFixture{pods: 5}.build(t)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	for range 3 {
		getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, nil)
	}
	if n := s.targetBuilds.Load(); n != 3 {
		t.Errorf("builds = %d, want 3", n)
	}
	if n := s.memoisedNodes(); n != 0 {
		t.Errorf("%d ETags memoised with caching disabled", n)
	}
}

// Node names come from the URL, so memoising unknown ones would let an
// unauthenticated caller grow the map.
func TestUnknownNodeIsNotMemoised(t *testing.T) {
	s := targetsFixture{pods: 5, cacheTTL: 10 * time.Second}.build(t)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	for i := range 50 {
		getJSON(t, srv.URL+"/v1/nodes/invented-"+string(rune('a'+i%26))+"/targets", http.StatusOK, nil)
	}
	if n := s.memoisedNodes(); n != 0 {
		t.Errorf("%d ETags memoised for nodes with no pods", n)
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, nil)
	if n := s.memoisedNodes(); n != 1 {
		t.Errorf("ETags memoised for a real node = %d, want 1", n)
	}
}

// An agent honouring its max-age revalidates only after the TTL, so a memo
// bounded by the clock would never serve it. The change token must answer 304
// without deriving while the cluster is unchanged; this fails if a source stops
// publishing its token or advances it without a change.
func TestNodeTargetsMemoServesAConformingClient(t *testing.T) {
	const ttl, poll = 10 * time.Second, 30 * time.Second
	f := targetsFixture{pods: 20, services: 5, cacheTTL: ttl}
	s := f.build(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	etag := getETag(t, url, "")
	builds := s.targetBuilds.Load()
	const polls = 5
	for range polls {
		now = now.Add(poll) // the agent's next scrape cycle, well past the TTL
		if status, tag := conditionalGet(t, url, etag); status != http.StatusNotModified || tag != etag {
			t.Fatalf("poll answered %d with tag %s, want 304 with %s", status, tag, etag)
		}
	}
	if got := s.targetBuilds.Load() - builds; got != 0 {
		t.Errorf("derivations across %d polls at %s under a %s TTL = %d, want 0.\n"+
			"If this is now MORE, either a source's token is advancing when nothing changed "+
			"(a resync bumping it is the usual cause) or OwnerGeneration is unwired and the "+
			"memo has fallen back to the wall clock.", polls, poll, ttl, got)
	}
}

// The memo must never serve a stale list: a change to any source forces a
// rebuild on the next revalidation. The clock does not move here.
func TestNodeTargetsMemoRebuildsWhenAnySourceChanges(t *testing.T) {
	var ownerGen atomic.Uint64
	f := targetsFixture{pods: 5, services: 2, monitors: 1, cacheTTL: 10 * time.Second,
		ownerGen: ownerGen.Load}
	s := f.build(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	for _, tc := range []struct {
		source string
		change func()
	}{
		{"pod store", func() {
			s.store.UpsertPod(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "late-pod", Namespace: "prod", UID: "late-uid", ResourceVersion: "1",
					Labels:      map[string]string{"app": "web"},
					Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"},
				},
				Spec:   corev1.PodSpec{NodeName: "node1"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.9.9"},
			})
		}},
		// A force-deleted or node-lost pod gets no terminating update first, so
		// the delete itself must move the node's token.
		{"pod deleted", func() { s.store.DeletePod("pod-uid-0") }},
		{"owner caches", func() { ownerGen.Add(1) }},
		{"services index", func() {
			s.services.Upsert(&corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: "late-svc", Namespace: "prod", UID: "late-svc-uid"},
				Spec: corev1.ServiceSpec{
					Selector: map[string]string{"app": "web"},
					Ports:    []corev1.ServicePort{{Name: "http", Port: 80}},
				},
			})
		}},
	} {
		t.Run(tc.source, func(t *testing.T) {
			etag := getETag(t, url, "")
			builds := s.targetBuilds.Load()
			if status, _ := conditionalGet(t, url, etag); status != http.StatusNotModified {
				t.Fatalf("revalidation before the change = %d, want 304", status)
			}
			if got := s.targetBuilds.Load() - builds; got != 0 {
				t.Fatalf("derivations before the change = %d, want 0", got)
			}
			tc.change()
			// The same request at the same instant must now rebuild.
			builds = s.targetBuilds.Load()
			status, _ := conditionalGet(t, url, etag)
			if got := s.targetBuilds.Load() - builds; got == 0 {
				t.Errorf("a change to the %s was not noticed: revalidation answered %d "+
					"from the memo without re-deriving. A source whose token does not "+
					"advance on change is how this serves a stale target list.", tc.source, status)
			}
		})
	}
}

// The pod part of the change token is per node: pod churn elsewhere must leave
// this node's memo valid, or any churn in the cluster defeats it.
func TestNodeTargetsMemoIgnoresPodChurnOnOtherNodes(t *testing.T) {
	f := targetsFixture{pods: 5, services: 2, cacheTTL: 10 * time.Second}
	s := f.build(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"
	etag := getETag(t, url, "")

	far := func(rv string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "far-pod", Namespace: "prod", UID: "far-uid", ResourceVersion: rv,
				Labels:      map[string]string{"app": "web"},
				Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-far-away"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.9"},
		}
	}
	builds := s.targetBuilds.Load()
	s.store.UpsertPod(far("1"))
	s.store.UpsertPod(far("2"))
	s.store.DeletePod("far-uid")
	if status, _ := conditionalGet(t, url, etag); status != http.StatusNotModified {
		t.Fatalf("revalidation after churn on another node = %d, want 304", status)
	}
	if got := s.targetBuilds.Load() - builds; got != 0 {
		t.Fatalf("pod churn on another node cost %d derivations of node1's targets, want 0: "+
			"node1's list cannot contain another node's pods", got)
	}

	moved := far("3")
	moved.UID, moved.Name, moved.Spec.NodeName = "near-uid", "near-pod", "node1"
	s.store.UpsertPod(moved)
	builds = s.targetBuilds.Load()
	if status, _ := conditionalGet(t, url, etag); status == http.StatusNotModified && s.targetBuilds.Load() == builds {
		t.Fatal("a pod added to node1 was answered from the memo: the per-node token did not move")
	}
}

// One read per namespace per request, not per pod: each read takes the lock
// informer writes need and scans the namespace's Services.
func TestNodeTargetsReadsTheServicesIndexOncePerNamespace(t *testing.T) {
	f := targetsFixture{pods: 40, services: 20}
	s := f.build(t)
	svcs := s.services
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)

	before := svcs.Reads()
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, nil)
	// Every fixture pod is in "prod" and no monitors are indexed.
	if got := svcs.Reads() - before; got != 1 {
		t.Errorf("services index reads for one request = %d, want 1 (one namespace)", got)
	}
}

// An endpoint that merges into a held URL must cost only its URL resolution: a
// ScrapeTarget embeds the whole pod document.
func TestShadowedMonitorTargetsAreNotMaterialised(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	const (
		pods     = 20
		monitors = 20
		// Bytes, not object count, tell a resolved URL from a built target.
		budgetPerPair = 200
	)
	base := bytesPerTargetsBuild(t, targetsFixture{pods: pods, services: 1})
	with := bytesPerTargetsBuild(t, targetsFixture{pods: pods, services: 1, monitors: monitors})
	perPair := (with - base) / float64(pods*monitors)
	if perPair > budgetPerPair {
		t.Errorf("each additional monitor costs %.0f bytes per pod (budget %d): "+
			"targets that can only be shadowed are being built and discarded", perPair, budgetPerPair)
	}
	t.Logf("bytes per build: %.0f without monitors, %.0f with %d, %.0f per (pod, monitor)",
		base, with, monitors, perPair)
}

// bytesPerTargetsBuild averages TotalAlloc, which is exact and monotonic, so GC
// timing does not affect it.
func bytesPerTargetsBuild(t *testing.T, f targetsFixture) float64 {
	t.Helper()
	const runs = 10
	s := f.build(t)
	tg, _ := s.nodeTargets("node1") // warm any lazily-grown scratch
	targetSink = tg
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		tg, _ := s.nodeTargets("node1")
		targetSink = tg
	}
	runtime.ReadMemStats(&after)
	return float64(after.TotalAlloc-before.TotalAlloc) / runs
}

var targetSink []kubemeta.ScrapeTarget

// One scrape cannot present two credentials: the first monitor's is served and
// the conflict counted, or it would only show in a packet capture.
func TestConflictingMonitorAuthIsCountedNotSilent(t *testing.T) {
	before := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value()
	srv := twoPodMonitorsWithEndpoints(t, map[string]map[string]any{
		"pm-a": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok-a", "key": "token"}},
		"pm-b": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok-b", "key": "token"}},
	})

	var out struct {
		Targets []dedupTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 1 {
		t.Fatalf("want exactly one target for one URL, got %+v", out.Targets)
	}
	// The first by (namespace, name), so the winner does not depend on map
	// iteration.
	if out.Targets[0].Monitor != "default/pm-a" {
		t.Errorf("winner = %q, want default/pm-a", out.Targets[0].Monitor)
	}
	if got := out.Targets[0].AuthSecret; got != "default/tok-a/token" {
		t.Errorf("served auth = %q, want the first monitor's default/tok-a/token", got)
	}
	if got := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value() - before; got != 1 {
		t.Errorf("auth conflicts counted = %v, want 1", got)
	}
}

// When a bare holder adopted another monitor's auth, a later conflict must be
// judged against that adopted material.
func TestAdoptedAuthIsServedAndConflictCounted(t *testing.T) {
	before := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value()
	srv := twoPodMonitorsWithEndpoints(t, map[string]map[string]any{
		"pm-a": {"port": "metrics"}, // the holder, bare
		"pm-b": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok-b", "key": "token"}},
		"pm-c": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok-c", "key": "token"}},
	})

	var out struct {
		Targets []dedupTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 1 {
		t.Fatalf("want exactly one target for one URL, got %+v", out.Targets)
	}
	if out.Targets[0].Monitor != "default/pm-a" {
		t.Errorf("winner = %q, want default/pm-a", out.Targets[0].Monitor)
	}
	if got := out.Targets[0].AuthSecret; got != "default/tok-b/token" {
		t.Errorf("served auth = %q, want the adopted contributor's default/tok-b/token", got)
	}
	if got := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value() - before; got != 1 {
		t.Errorf("auth conflicts counted = %v, want 1 (pm-c against the adopted material)", got)
	}
}

// Identical auth loses nothing, so counting it would send an operator after a
// mismatch that does not exist.
func TestIdenticalMonitorAuthMergesSilently(t *testing.T) {
	before := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value()
	srv := twoPodMonitorsWithEndpoints(t, map[string]map[string]any{
		"pm-a": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok", "key": "token"}},
		"pm-b": {"port": "metrics", "bearerTokenSecret": map[string]any{"name": "tok", "key": "token"}},
	})

	var out struct {
		Targets []dedupTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 1 || out.Targets[0].AuthSecret != "default/tok/token" {
		t.Fatalf("want one target carrying the shared auth, got %+v", out.Targets)
	}
	if got := obs.MonitorTargetShadowed.WithLabelValues("podmonitor").Value() - before; got != 0 {
		t.Errorf("identical auth counted %v times as a conflict", got)
	}
}

func getETag(t *testing.T, url, match string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if match != "" {
		req.Header.Set("If-None-Match", match)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.Header.Get("ETag")
}

func conditionalGet(t *testing.T, url, match string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.Header.Set("If-None-Match", match)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode, resp.Header.Get("ETag")
}

// The memo holds one entry per (monitor, service, endpoint), so the pair's size
// is the memo's memory. It must hold the endpoint by pointer.
func TestMonitorEndpointPairStaysSmall(t *testing.T) {
	const budget = 32
	if got := unsafe.Sizeof(monitorEndpoint{}); got > budget {
		t.Errorf("monitorEndpoint is %d bytes (budget %d); the memo holds one per "+
			"(monitor, service, endpoint) pair", got, budget)
	}
}

// memoisedNodes takes the lock because the handler writes the memo from the
// serving goroutine.
func (s *Server) memoisedNodes() int {
	s.targetsMu.Lock()
	defer s.targetsMu.Unlock()
	return len(s.targetsETags)
}

// One monitor through two Services is one declaration arriving twice, not a
// shadowed monitor.
func TestOneMonitorViaTwoServicesIsNotReportedAsShadowed(t *testing.T) {
	before := obs.MonitorTargetShadowed.WithLabelValues("servicemonitor").Value()
	s := targetsFixture{pods: 3, services: 2, monitors: 1, sharedSelector: true}.build(t)
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)

	var out struct {
		Targets []dedupTarget `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 3 { // one per pod: both Services resolve to one URL
		t.Fatalf("want one target per pod, got %d: %+v", len(out.Targets), out.Targets)
	}
	if got := obs.MonitorTargetShadowed.WithLabelValues("servicemonitor").Value() - before; got != 0 {
		t.Errorf("shadowed counted %v times for one monitor reached twice", got)
	}
}

// A sub-second -metadata-cache-ttl must still reach the memo on both branches
// of nodeTargetsNotModified. max-age rounds up to a second, so flooring the TTL
// would refuse every revalidation and silently switch the memo off.
func TestSubSecondCacheTTLStillReachesTheNodeTargetsMemo(t *testing.T) {
	for _, tc := range []struct {
		name       string
		noOwnerGen bool
		// advance is how long after the 200 the revalidation arrives. The
		// change token serves a client that waited out the max-age; the
		// wall-clock fallback only one that asks sooner.
		advance time.Duration
		// expired marks a revalidation past the memo's builtAt+TTL on the
		// wall-clock branch, which must rebuild: rounding a negative remainder
		// up would answer 304 forever and never serve a changed list. The
		// unchanged list still gives a 304, so the build count is what tells
		// them apart.
		expired bool
	}{
		{"change token", false, time.Second, false},
		{"wall-clock fallback", true, 200 * time.Millisecond, false},
		{"wall-clock fallback past the ttl", true, 600 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ttl = 500 * time.Millisecond
			f := targetsFixture{pods: 20, services: 5, cacheTTL: ttl, noOwnerGen: tc.noOwnerGen}
			s := f.build(t)
			now := time.Now()
			s.now = func() time.Time { return now }
			srv := httptest.NewServer(s.Handler())
			t.Cleanup(srv.Close)
			url := srv.URL + "/v1/nodes/node1/targets"

			resp, err := http.Get(url)
			if err != nil {
				t.Fatal(err)
			}
			etag := resp.Header.Get("ETag")
			cc := resp.Header.Get("Cache-Control")
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d, want 200", resp.StatusCode)
			}
			if etag == "" {
				t.Fatal("no ETag on the first response")
			}
			if cc != "max-age=1" {
				t.Fatalf("Cache-Control = %q, want max-age=1: a sub-second TTL rounds up, "+
					"or the client is told not to cache at all", cc)
			}

			builds := s.targetBuilds.Load()
			now = now.Add(tc.advance)
			status, tag := conditionalGet(t, url, etag)
			if status != http.StatusNotModified || tag != etag {
				t.Fatalf("revalidation answered %d with tag %s, want 304 with %s", status, tag, etag)
			}
			got := s.targetBuilds.Load() - builds
			if tc.expired {
				if got != 1 {
					t.Errorf("derivations for a revalidation %s after a memo with a %s TTL was built = %d, "+
						"want 1: the memo has lapsed and the wall-clock branch never refreshes builtAt, so "+
						"granting it the sub-second round-up would answer every later revalidation from it",
						tc.advance, ttl, got)
				}
				return
			}
			if got != 0 {
				t.Errorf("derivations for a revalidation under a %s TTL = %d, want 0: the memo "+
					"floored its grant to 0 where the 200 rounded up to 1, so the client it "+
					"handed max-age=1 to can never reach it", ttl, got)
			}
		})
	}
}
