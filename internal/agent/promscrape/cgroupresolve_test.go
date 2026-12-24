// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// resourceAttrs flattens a resource for comparison.
func resourceAttrs(res pcommon.Resource) map[string]any { return res.Attributes().AsRaw() }

// internal/agent/cgroupstats' gauges JOIN the cadvisor series only if both resources carry
// the same attributes. The identity a CGROUP PATH yields (container id and pod uid) must
// therefore build the same resource as a cadvisor row that also carried namespace, pod and
// container LABELS.
func TestFillContainerResourceMatchesTheCadvisorRow(t *testing.T) {
	s := newKubeletScraper(t, "http://unused", &fakeMetaSource{}, &captureExporter{}, false)

	// What the cadvisor batcher builds for the app container's row.
	cadvisorRes := pcommon.NewResource()
	s.objects.fillIdentityResource(context.Background(), cadvisorRes, cadvisorIdentity{
		namespace:   "ns1",
		pod:         "pod1",
		container:   "app",
		podUID:      uid1,
		containerID: appCID,
		image:       "img:1",
		hasCgroup:   true,
	})

	// What the cgroup sampler can know: the two ids in the path
	// /kubepods/burstable/pod<uid1>/<appCID>.
	sampled := pcommon.NewResource()
	if ok, _ := s.objects.FillContainerResource(context.Background(), sampled, appCID, uid1); !ok {
		t.Fatal("a container the metadata service knows reported UNRESOLVED, so the sampler would never export it")
	}

	want, got := resourceAttrs(cadvisorRes), resourceAttrs(sampled)
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("the sampler's resource differs from the cadvisor row's, so the series will not join:\ncadvisor: %v\nsampler:  %v", want, got)
	}
	// Not vacuously equal: the identity that decides the join must be in there.
	for _, k := range []string{"k8s.namespace.name", "k8s.pod.name", "k8s.container.name", "container.id", "service.name", "service.instance.id"} {
		if _, ok := got[k]; !ok {
			t.Errorf("%s is missing from the resolved resource: %v", k, got)
		}
	}
}

// An unknown container must be reported UNRESOLVED. Unlike a cadvisor row, a cgroup path
// has no pod name to fall back to, so the resource has no service.name and its series would
// join nothing. cgroupstats declines to export it and retries; see cgroupstats.Resolver.
func TestFillContainerResourceReportsAnUnresolvableContainer(t *testing.T) {
	s := newKubeletScraper(t, "http://unused", &fakeMetaSource{}, &captureExporter{}, false)

	res := pcommon.NewResource()
	unknown := fmt.Sprintf("%064x", 0xdeadbeef)
	ok, answered := s.objects.FillContainerResource(context.Background(), res, unknown, uid1)
	if ok {
		t.Fatal("a container id the metadata service does not know reported RESOLVED")
	}
	if !answered {
		t.Error("a 404 from the metadata service reported that it had not ANSWERED; the sampler would then keep the cgroup on the fast retry forever instead of giving up on it")
	}

	attrs := resourceAttrs(res)
	if attrs["container.id"] != unknown {
		t.Errorf("container.id = %v, want the cgroup's own id", attrs["container.id"])
	}
	if attrs["k8s.pod.uid"] != uid1 {
		t.Errorf("k8s.pod.uid = %v, want %q", attrs["k8s.pod.uid"], uid1)
	}
	if _, ok := attrs["service.name"]; ok {
		t.Errorf("the unresolved resource carries service.name %v — if a cgroup path could produce one, the sampler would not have to decline it", attrs["service.name"])
	}
}

// The pause container's cgroup is an ordinary child of the pod slice, so the cgroup sampler
// discovers every pod's SANDBOX. Only its id not resolving keeps it out of the payload, so
// the seam must not invent an identity from the pod uid. internal/server's
// TestSandboxContainerIDDoesNotResolve covers the server half.
func TestFillContainerResourceDoesNotResolveASandboxID(t *testing.T) {
	s := newKubeletScraper(t, "http://unused", &fakeMetaSource{}, &captureExporter{}, false)

	res := pcommon.NewResource()
	// The pod uid1 names IS resolvable by name; falling back to it would create a phantom
	// per-pod resource.
	ok, answered := s.objects.FillContainerResource(context.Background(), res, pauseCID, uid1)
	if ok {
		t.Fatalf("the pod sandbox resolved, so every pod would mint a second resource carrying the pause container's numbers: %v", resourceAttrs(res))
	}
	// The refusal is DEFINITIVE, which puts the sandbox on the slow retry. Reported as
	// "could not ask", it would be retried at the fast cadence for the life of the node.
	if !answered {
		t.Error("the sandbox's 404 was classified as an unanswered lookup")
	}
}

// cgroupstats retries rarely when the service does not know an id and promptly when it
// could not answer. That rests on a typed error surviving status code →
// metaclient.StatusError → metaclient.IsNotFound → containerMeta → here, so this uses the
// real metaclient and an HTTP server. Flattening any hop would turn an outage into
// abandoned containers.
func TestFillContainerResourceDistinguishesA404FromAnUnreachableService(t *testing.T) {
	var status atomic.Int64
	status.Store(http.StatusNotFound)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", int(status.Load()))
	}))
	defer srv.Close()
	mc := metaclient.New(metaclient.Config{Base: srv.URL, Timeout: 5 * time.Second})
	s := newKubeletScraper(t, "http://unused", mc, &captureExporter{}, false)

	// A 404 is a definitive answer.
	if ok, answered := s.objects.FillContainerResource(context.Background(), pcommon.NewResource(), fmt.Sprintf("%064x", 1), uid1); ok || !answered {
		t.Errorf("a 404 reported (ok=%v, answered=%v), want (false, true): an unplaceable container the service KNOWS nothing about must be able to be given up on", ok, answered)
	}

	// A 503 says nothing about the container.
	status.Store(http.StatusServiceUnavailable)
	id503 := fmt.Sprintf("%064x", 2)
	if ok, answered := s.objects.FillContainerResource(context.Background(), pcommon.NewResource(), id503, uid1); ok || answered {
		t.Errorf("a 503 reported (ok=%v, answered=%v), want (false, false): a service that cannot answer must not produce a verdict about a container", ok, answered)
	}
	// The negative CACHE keeps the classification: reading a cached nil as "definitive"
	// would turn one unreachable minute into a verdict.
	if ok, answered := s.objects.FillContainerResource(context.Background(), pcommon.NewResource(), id503, uid1); ok || answered {
		t.Errorf("the cached 503 reported (ok=%v, answered=%v), want (false, false)", ok, answered)
	}

	// A service that is not there at all.
	mc = metaclient.New(metaclient.Config{Base: "http://" + testsupport.FreeAddr(t), Timeout: 5 * time.Second})
	s = newKubeletScraper(t, "http://unused", mc, &captureExporter{}, false)
	if ok, answered := s.objects.FillContainerResource(context.Background(), pcommon.NewResource(), fmt.Sprintf("%064x", 3), uid1); ok || answered {
		t.Errorf("an unreachable metadata service reported (ok=%v, answered=%v), want (false, false)", ok, answered)
	}
}

// The cgroup sampler rebuilds every container's resource on EVERY export, because a cached
// one would diverge from the cadvisor resource once a label is edited. That is affordable
// only while a rebuild is a cache hit and a miss beneath it is a 304, which this pins
// against a real metaclient and HTTP server.
func TestFillContainerResourceIsA304InTheSteadyState(t *testing.T) {
	const etag = `"v1"`
	md := kubemeta.ContainerMetadata{
		ContainerID: appCID,
		Container:   kubemeta.Container{Name: "app", Image: "img:1"},
		Pod:         kubemeta.Pod{Name: "pod1", Namespace: "ns1", UID: uid1, NodeName: "node1"},
	}
	body, err := json.Marshal(md)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var requests, conditional, bodies int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		revalidating := r.Header.Get("If-None-Match") == etag
		if revalidating {
			conditional++
		} else {
			bodies++
		}
		mu.Unlock()
		w.Header().Set("ETag", etag)
		// Stands in for -metadata-cache-ttl; one second, so the wait below is short.
		w.Header().Set("Cache-Control", "max-age=1")
		if revalidating {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	// ONE metaclient, as the agent has: it holds the ETag.
	mc := metaclient.New(metaclient.Config{Base: srv.URL, Timeout: 5 * time.Second})

	// Promscrape's own TTL cache, shared with the cadvisor rows, absorbs all but the first
	// of these.
	s := newKubeletScraper(t, "http://unused", mc, &captureExporter{}, false)
	for range 20 {
		if ok, _ := s.objects.FillContainerResource(context.Background(), pcommon.NewResource(), appCID, uid1); !ok {
			t.Fatal("the container did not resolve")
		}
	}
	mu.Lock()
	got, gotBodies := requests, bodies
	mu.Unlock()
	if got != 1 || gotBodies != 1 {
		t.Fatalf("20 per-export rebuilds cost %d requests (%d with a body), want exactly 1: the resolver's own cache is what makes rebuilding per export affordable", got, gotBodies)
	}

	// A fresh Scraper has an empty cache, so the lookup reaches metaclient, whose entry
	// must be STALE but still hold the ETag. metaclient's clock is injectable only inside
	// its own package, hence the wall-clock wait.
	time.Sleep(1100 * time.Millisecond)
	s2 := newKubeletScraper(t, "http://unused", mc, &captureExporter{}, false)
	if ok, _ := s2.objects.FillContainerResource(context.Background(), pcommon.NewResource(), appCID, uid1); !ok {
		t.Fatal("the container did not resolve after the cache expired")
	}
	mu.Lock()
	got, gotBodies, gotCond := requests, bodies, conditional
	mu.Unlock()
	if got != 2 || gotCond != 1 {
		t.Errorf("the expired-cache rebuild made %d requests total with %d conditional, want 2 and 1", got, gotCond)
	}
	if gotBodies != 1 {
		t.Errorf("the metadata service sent %d bodies, want 1: a stale entry must revalidate with If-None-Match and be answered 304, not re-fetched whole", gotBodies)
	}
}

// With no scrape pipeline on, the cgroup sampler gets a Resolver of its own instead of the
// Scraper's. The resource must be identical either way, or series would change across nodes
// and across a restart that toggled the pipelines.
func TestStandaloneResolverBuildsTheScrapersResource(t *testing.T) {
	src := &fakeMetaSource{}
	builders, err := attrs.NewBuilders(nil, nil) // the shipped defaults, instance prefix included
	if err != nil {
		t.Fatal(err)
	}
	node := func() *attrs.NodeInfo { return &attrs.NodeInfo{Name: "node1"} }
	s := New(Config{
		Node: "node1", NodeInfo: node, Attrs: builders,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Kubelet: KubeletConfig{Meta: src},
	})
	alone := NewResolver(ResolverConfig{Meta: src, Node: "node1", NodeInfo: node, Attrs: builders})

	for _, id := range []string{appCID, fmt.Sprintf("%064x", 7)} { // resolvable, unknown
		shared, own := pcommon.NewResource(), pcommon.NewResource()
		ok1, answered1 := s.Resolver().FillContainerResource(context.Background(), shared, id, uid1)
		ok2, answered2 := alone.FillContainerResource(context.Background(), own, id, uid1)
		if ok1 != ok2 || answered1 != answered2 {
			t.Errorf("%s: verdicts differ: scraper (%v, %v), standalone (%v, %v)", id, ok1, answered1, ok2, answered2)
		}
		if !reflect.DeepEqual(resourceAttrs(shared), resourceAttrs(own)) {
			t.Errorf("%s: resources differ:\nscraper    %v\nstandalone %v", id, resourceAttrs(shared), resourceAttrs(own))
		}
	}
}
