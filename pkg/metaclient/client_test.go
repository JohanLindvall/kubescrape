// SPDX-License-Identifier: MIT

package metaclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// cachingServer serves a pod body with Cache-Control + ETag and honors
// If-None-Match, counting how many requests actually reached it.
func cachingServer(t *testing.T, etag, body string) (*httptest.Server, *int32) {
	t.Helper()
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestClientServesFromCacheWithinTTL(t *testing.T) {
	srv, hits := cachingServer(t, `"v1"`, `{"name":"web","uid":"u1"}`)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})

	ctx := context.Background()
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web" {
		t.Fatalf("first: pod=%v err=%v", p, err)
	}
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web" {
		t.Fatalf("second: pod=%v err=%v", p, err)
	}
	if n := atomic.LoadInt32(hits); n != 1 {
		t.Fatalf("server hits = %d; want 1 (second served from cache)", n)
	}
}

func TestClientRevalidatesAfterTTL(t *testing.T) {
	srv, hits := cachingServer(t, `"v1"`, `{"name":"web","uid":"u1"}`)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }

	ctx := context.Background()
	_, _ = c.PodByUID(ctx, "u1") // populate cache (hit 1)
	now = now.Add(2 * time.Minute)
	// Stale: a conditional request gets a 304, and the cached value is served.
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web" {
		t.Fatalf("revalidated pod=%v err=%v", p, err)
	}
	if n := atomic.LoadInt32(hits); n != 2 {
		t.Fatalf("server hits = %d; want 2 (one populate + one revalidate)", n)
	}
	// Freshness extended by the 304: the next call serves from cache again.
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatal(err)
	}
	if n := atomic.LoadInt32(hits); n != 2 {
		t.Fatalf("server hits = %d; want 2 (304 refreshed freshness)", n)
	}
}

// Only the entry whose ETag this request validated may have its freshness extended, not
// a newer 200 that a concurrent goroutine stored meanwhile.
func TestClient304DoesNotClobberNewerEntry(t *testing.T) {
	c := &Client{now: time.Now, http: &http.Client{Timeout: 5 * time.Second}, cache: make(map[string]cacheEntry)}
	now := time.Now()
	c.now = func() time.Time { return now }

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "max-age=60")
		if r.Header.Get("If-None-Match") == `"v1"` {
			// While this revalidation is in flight, a concurrent goroutine stores a
			// newer 200 entry under the same key.
			key := "http://" + r.Host + r.URL.Path
			c.mu.Lock()
			c.cache[key] = cacheEntry{
				decoded: &kubemeta.Pod{Name: "web-v2", UID: "u1"},
				etag:    `"v2"`,
				expires: time.Now().Add(time.Hour), // fresh vs. the fake clock
			}
			c.mu.Unlock()
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web-v1","uid":"u1"}`))
	}))
	t.Cleanup(srv.Close)
	c.base = srv.URL
	key := c.base + "/v1/pod-uids/u1"

	ctx := context.Background()
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web-v1" {
		t.Fatalf("populate: pod=%+v err=%v", p, err)
	}
	now = now.Add(2 * time.Minute) // entry goes stale -> next call revalidates

	// The revalidating request still serves the body it validated.
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web-v1" {
		t.Fatalf("revalidate: pod=%+v err=%v", p, err)
	}
	c.mu.Lock()
	entry := c.cache[key]
	c.mu.Unlock()
	if entry.etag != `"v2"` {
		t.Fatalf("cache etag = %s; 304 clobbered the newer 200 entry", entry.etag)
	}
	if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web-v2" {
		t.Fatalf("post-304 cache read: pod=%+v err=%v", p, err)
	}
}

func TestClientCacheIgnoresWaitParam(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"containerId":"cafe01","pod":{"name":"web"}}`))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})

	ctx := context.Background()
	// Both waits stay under the 5s Timeout, since Container refuses one at or past
	// it.
	if _, err := c.Container(ctx, "cafe01", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Container(ctx, "cafe01", 0); err != nil {
		t.Fatal(err)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("server hits = %d; want 1 (wait param must not fragment the cache)", n)
	}
}

// Config.Timeout covers the server-side wait, so a wait at or past it would always end
// in a client deadline that reads as a transport error.
func TestContainerRefusesWaitAtOrPastTimeout(t *testing.T) {
	srv, _ := cachingServer(t, `"v1"`, `{"containerId":"abc"}`)
	var outcomes []string
	c := New(Config{Base: srv.URL, Timeout: time.Second,
		Observe: func(o string) { outcomes = append(outcomes, o) }})
	ctx := context.Background()

	for _, wait := range []time.Duration{time.Second, 2 * time.Second} {
		_, err := c.Container(ctx, "abc", wait)
		if err == nil {
			t.Fatalf("wait %v with Timeout 1s was accepted", wait)
		}
		for _, want := range []string{wait.String(), "1s", "shorter"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name %q", err, want)
			}
		}
	}
	// A refusal is still a lookup, and Observe is called once per lookup.
	if fmt.Sprint(outcomes) != fmt.Sprint([]string{OutcomeError, OutcomeError}) {
		t.Errorf("outcomes = %v, want two %s", outcomes, OutcomeError)
	}

	if _, err := c.Container(ctx, "abc", 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	c2 := New(Config{Base: srv.URL, Timeout: 0})
	if _, err := c2.Container(ctx, "abc", time.Hour); err != nil {
		t.Fatal(err)
	}
}

// no-store and no-cache beat an accompanying max-age in either order. kubescrape's own
// server never combines them, but other servers do.
func TestNoStoreNoCacheNeverCached(t *testing.T) {
	for _, cc := range []string{"no-store, max-age=60", "max-age=60, no-cache", "private, no-store"} {
		t.Run(cc, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.Header().Set("Cache-Control", cc)
				w.Header().Set("ETag", `"v1"`)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
			}))
			t.Cleanup(srv.Close)
			c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
			for i := range 2 {
				if p, err := c.PodByUID(context.Background(), "u1"); err != nil || p.Name != "web" {
					t.Fatalf("lookup %d: pod=%+v err=%v", i, p, err)
				}
			}
			if n := hits.Load(); n != 2 {
				t.Fatalf("hits = %d, want 2 (%q must not be cached)", n, cc)
			}
		})
	}
}

func TestClientDoesNotCacheWithoutHeaders(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web"}`))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})

	ctx := context.Background()
	_, _ = c.PodByUID(ctx, "u1")
	_, _ = c.PodByUID(ctx, "u1")
	if n := hits.Load(); n != 2 {
		t.Fatalf("server hits = %d; want 2 (no cache headers = no caching)", n)
	}
}

func TestClientEndpoints(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/pods/ns1/pod1":
			_, _ = w.Write([]byte(`{"name":"pod1","namespace":"ns1","uid":"u1"}`))
		case "/v1/nodes/node1/metadata":
			_, _ = w.Write([]byte(`{"name":"node1","labels":{"zone":"eu-1"}}`))
		case "/v1/nodes/node1/targets":
			_, _ = w.Write([]byte(`{"targets":[{"url":"http://10.0.0.5:8080/metrics","pod":{"name":"pod1","namespace":"ns1"}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := New(Config{Base: srv.URL, Timeout: time.Second})

	pod, err := c.PodByName(context.Background(), "ns1", "pod1")
	if err != nil || pod.Name != "pod1" || pod.UID != "u1" {
		t.Fatalf("PodByName = %+v, %v", pod, err)
	}
	node, err := c.Node(context.Background(), "node1")
	if err != nil || node.Labels["zone"] != "eu-1" {
		t.Fatalf("Node = %+v, %v", node, err)
	}
	targets, err := c.NodeTargets(context.Background(), "node1")
	if err != nil || len(targets) != 1 || targets[0].Pod.Name != "pod1" {
		t.Fatalf("NodeTargets = %+v, %v", targets, err)
	}

	// 404s surface as StatusError, recognized by IsNotFound even when wrapped.
	_, err = c.PodByName(context.Background(), "ns1", "missing")
	if !IsNotFound(err) {
		t.Fatalf("IsNotFound(%v) = false", err)
	}
	if !IsNotFound(fmt.Errorf("looking up pod: %w", err)) {
		t.Fatal("IsNotFound must unwrap")
	}
	if IsNotFound(errors.New("other")) {
		t.Fatal("IsNotFound on unrelated error")
	}
	var se *StatusError
	if !errors.As(err, &se) || se.Code != http.StatusNotFound || se.Error() == "" {
		t.Fatalf("StatusError = %+v", err)
	}
}

// Churning through more distinct URLs than the cap must not grow the map without limit.
func TestCacheEviction(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "max-age=3600")
		w.Header().Set("ETag", `"x"`)
		_, _ = w.Write([]byte(`{"name":"p","namespace":"ns","uid":"u"}`))
	}))
	defer srv.Close()

	c := New(Config{Base: srv.URL, Timeout: time.Second})
	for i := range maxCacheEntries + 100 {
		if _, err := c.PodByUID(context.Background(), fmt.Sprintf("uid-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.mu.Lock()
	n := len(c.cache)
	c.mu.Unlock()
	if n > maxCacheEntries {
		t.Fatalf("cache size = %d, want <= %d", n, maxCacheEntries)
	}
	if n == 0 {
		t.Fatal("cache unexpectedly empty")
	}
}

func TestPodByIP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/pod-ips/10.0.0.9" {
			_, _ = w.Write([]byte(`{"name":"web-9","namespace":"ns","uid":"u9"}`))
			return
		}
		http.Error(w, "no live pod", http.StatusNotFound)
	}))
	defer srv.Close()

	c := New(Config{Base: srv.URL, Timeout: time.Second})
	pod, err := c.PodByIP(context.Background(), "10.0.0.9")
	if err != nil || pod.Name != "web-9" {
		t.Fatalf("pod=%+v err=%v", pod, err)
	}
	if _, err := c.PodByIP(context.Background(), "10.9.9.9"); !IsNotFound(err) {
		t.Fatalf("want 404, got %v", err)
	}
}

func BenchmarkCacheHitPod(b *testing.B) {
	s := newSrv(b)
	s.maxAge = "3600"
	s.body = `{"name":"web-abc","namespace":"prod","uid":"u1","nodeName":"n1","podIP":"10.0.0.1",` +
		`"labels":{"app":"web","tier":"fe","team":"core"},"annotations":{"prometheus.io/scrape":"true"},` +
		`"createdAt":"2026-07-01T10:00:00Z","phase":"Running","containers":[` +
		`{"name":"app","image":"img:1","id":"c1","ports":[{"name":"http","port":8080}]},` +
		`{"name":"sidecar","image":"img2:1","id":"c2"}]}`
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	if _, err := c.PodByUID(ctx, "u1"); err != nil { // populate
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		p, err := c.PodByUID(ctx, "u1")
		if err != nil || p.Name != "web-abc" {
			b.Fatal(err)
		}
	}
}

// Cache hits return shallow copies of one decoded value, so overwriting top-level fields
// of a result must not corrupt the next caller's.
func TestCacheHitShallowCopyIsolation(t *testing.T) {
	s := newSrv(t)
	s.maxAge = "3600"
	s.body = `{"name":"web","uid":"u1","labels":{"app":"web"}}`
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()

	p1, err := c.PodByUID(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	p1.Name = "CLOBBERED"
	p1.Labels = nil

	p2, err := c.PodByUID(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	if p2.Name != "web" || p2.Labels["app"] != "web" {
		t.Fatalf("cache corrupted by caller mutation: %+v", p2)
	}
}

// A result served by a hit or by a 304 is the caller's own struct too, not the cache's.
func TestCachedResultsAreCopies(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "60"
	s.body = `{"name":"web","uid":"u1"}`
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	for _, step := range []struct {
		name    string
		advance time.Duration
		hits    int64
	}{
		{"fetch", 0, 1},
		{"hit", 0, 1},
		{"not modified", 2 * time.Minute, 2},
		{"hit after not modified", 0, 2},
	} {
		now = now.Add(step.advance)
		p, err := c.PodByUID(t.Context(), "u1")
		if err != nil {
			t.Fatal(err)
		}
		if n := s.hits.Load(); n != step.hits {
			t.Fatalf("%s: server hits = %d, want %d", step.name, n, step.hits)
		}
		if p.Name != "web" {
			t.Fatalf("%s: name = %q; an earlier caller's write reached the cache", step.name, p.Name)
		}
		p.Name = "CLOBBERED"
	}
}

// Two hits share one Labels map and one NodeTargets backing array with the cache. That is
// the documented read-only contract; deep copies would cost the hit path's allocation
// budget (TestCacheHitAllocationBudget).
func TestCacheHitsShareMapsAndSlicesWithTheCache(t *testing.T) {
	s := newSrv(t)
	s.maxAge = "3600"
	s.body = `{"name":"web","uid":"u1","labels":{"app":"web"},"targets":[{"url":"http://a"},{"url":"http://b"}]}`
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()

	p1, err := c.PodByUID(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := c.PodByUID(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	if p1 == p2 {
		t.Fatal("two lookups returned the same *Pod: the struct must be the caller's own")
	}
	if reflect.ValueOf(p1.Labels).UnsafePointer() != reflect.ValueOf(p2.Labels).UnsafePointer() {
		t.Error("two hits returned different Labels maps: the hit path now deep-copies — update the " +
			"package doc's read-only contract and TestCacheHitAllocationBudget together with it")
	}

	t1, err := c.NodeTargets(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := c.NodeTargets(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if len(t1) != 2 || len(t2) != 2 {
		t.Fatalf("targets = %d, %d; want 2 each", len(t1), len(t2))
	}
	if &t1[0] != &t2[0] {
		t.Error("two NodeTargets hits returned different backing arrays: the hit path now copies — " +
			"update the NodeTargets doc and the package doc with it")
	}
	if n := s.hits.Load(); n != 2 {
		t.Errorf("server hits = %d, want 2 (one per URL): the second lookups must be cache hits", n)
	}
}

// There is deliberately no single-flight: concurrent lookups of one stale URL each issue
// a conditional GET, and those are cheap 304s. The handler holds every revalidation until
// all n have arrived, so single-flighting would fail this test on its timeout.
func TestConcurrentRevalidationNoSingleFlight(t *testing.T) {
	const n = 8
	var hits, arrived, timedOut atomic.Int32
	all := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("If-None-Match") == `"v1"` {
			// Nothing answers until every revalidation is in flight. NewTransport
			// sets no MaxConnsPerHost, so n connections are allowed.
			if arrived.Add(1) == n {
				close(all)
			}
			select {
			case <-all:
			case <-time.After(2 * time.Second):
				timedOut.Add(1)
			}
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
	}))
	t.Cleanup(srv.Close)

	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	base := time.Now()
	now := base
	var mu sync.Mutex
	c.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }

	if _, err := c.PodByUID(context.Background(), "u1"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	now = base.Add(2 * time.Minute) // entry is now stale
	mu.Unlock()

	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if p, err := c.PodByUID(context.Background(), "u1"); err != nil || p.Name != "web" {
				t.Errorf("revalidating lookup: pod=%+v err=%v", p, err)
			}
		})
	}
	wg.Wait()

	if k := timedOut.Load(); k != 0 {
		t.Fatalf("%d revalidations waited out the barrier: only %d of %d concurrent lookups reached the "+
			"service — single-flight was added, so flip this test", k, arrived.Load(), n)
	}
	if got := hits.Load(); got != n+1 {
		t.Fatalf("hits = %d; want %d (one populate + one revalidation per concurrent lookup)", got, n+1)
	}
}

func TestObserveNilSafe(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: time.Second, Observe: nil})
	if _, err := c.PodByUID(context.Background(), "u1"); !IsNotFound(err) {
		t.Fatalf("err = %v; want 404", err)
	}
}

// Only 200s with a max-age are cached, so every lookup of an unresolvable ID costs a
// round trip.
func TestNotFoundIsNotCached(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		http.Error(w, "no live pod", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	c := New(Config{Base: srv.URL, Timeout: time.Second})
	for range 3 {
		if _, err := c.PodByIP(context.Background(), "10.0.0.9"); !IsNotFound(err) {
			t.Fatalf("err = %v; want 404", err)
		}
	}
	if got := hits.Load(); got != 3 {
		t.Fatalf("hits = %d, want 3 (negative results are not cached)", got)
	}
}

// Every request carries the wait, zero included, because a lookup naming none gets the
// service's own -wait-timeout. It is not part of the cache key, so a stale entry is
// revalidated under a new wait rather than fetched again.
func TestContainerWaitIsSentButNotKeyed(t *testing.T) {
	var mu sync.Mutex
	var queries, conds []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		conds = append(conds, r.Header.Get("If-None-Match"))
		mu.Unlock()
		w.Header().Set("Cache-Control", "max-age=10")
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_, _ = w.Write([]byte(`{"containerId":"abc","container":{"name":"c"},"pod":{"name":"p","namespace":"ns"}}`))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()

	if _, err := c.Container(ctx, "abc", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Container(ctx, "abc", 2*time.Second); err != nil { // a fresh hit: no request
		t.Fatal(err)
	}
	now = now.Add(11 * time.Second)
	if _, err := c.Container(ctx, "abc", 250*time.Millisecond); err != nil { // stale: revalidated
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"wait=0s", "wait=250ms"}; !slices.Equal(queries, want) {
		t.Fatalf("queries = %q, want %q: the wait must be sent on every request and only there", queries, want)
	}
	if want := []string{"", `"v1"`}; !slices.Equal(conds, want) {
		t.Fatalf("If-None-Match = %q, want %q: a lookup under a different wait must revalidate the "+
			"one cached entry, not fetch a second one", conds, want)
	}
}

type srv struct {
	*httptest.Server
	hits     atomic.Int64
	conds    atomic.Int64 // requests carrying If-None-Match
	etag     string
	maxAge   string // "" = no Cache-Control
	body     string
	code     int
	mu       sync.Mutex
	lastETag string
}

func newSrv(t testing.TB) *srv {
	s := &srv{body: `{"name":"p","namespace":"ns"}`, code: 200}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		s.mu.Lock()
		etag, maxAge, body, code := s.etag, s.maxAge, s.body, s.code
		s.lastETag = r.Header.Get("If-None-Match")
		s.mu.Unlock()
		if r.Header.Get("If-None-Match") != "" {
			s.conds.Add(1)
		}
		if maxAge != "" {
			w.Header().Set("Cache-Control", "max-age="+maxAge)
		}
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		if code == 304 || (etag != "" && r.Header.Get("If-None-Match") == etag && code == 200) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(s.Close)
	return s
}

func TestAudit_ETagRevalidation(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "10"
	var outcomes []string
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second,
		Observe: func(o string) { outcomes = append(outcomes, o) }})
	now := time.Now()
	c.now = func() time.Time { return now }

	ctx := context.Background()
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if s.hits.Load() != 1 {
		t.Fatalf("fresh cache hit still made %d requests", s.hits.Load())
	}
	now = now.Add(11 * time.Second)
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if s.conds.Load() != 1 {
		t.Fatalf("stale entry did not revalidate with If-None-Match")
	}
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if s.hits.Load() != 2 {
		t.Fatalf("the 304 did not refresh the entry's expiry (hits=%d)", s.hits.Load())
	}
	want := []string{OutcomeOK, OutcomeCached, OutcomeNotModified, OutcomeCached}
	if fmt.Sprint(outcomes) != fmt.Sprint(want) {
		t.Fatalf("outcomes = %v, want %v", outcomes, want)
	}
}

// An ETag without Cache-Control is never cached, so every lookup is a full GET.
func TestAudit_ETagWithoutMaxAge(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "" // ETag but no max-age
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	for range 3 {
		if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
			t.Fatal(err)
		}
	}
	if s.conds.Load() != 0 {
		t.Fatalf("If-None-Match sent for an entry that was never cached")
	}
	if s.hits.Load() != 3 {
		t.Fatalf("hits = %d, want 3", s.hits.Load())
	}
	t.Logf("CONTRACT: an ETag without Cache-Control:max-age is not cached at all (%d full GETs) — "+
		"caching is gated on max-age>0 only", s.hits.Load())
}

// Cacheable but not revalidatable: a stale entry must fall back to a full GET, not send
// an empty If-None-Match.
func TestAudit_MaxAgeWithoutETag(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = "", "10"
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(11 * time.Second)
	if _, err := c.PodByName(ctx, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if s.conds.Load() != 0 {
		t.Fatal("sent If-None-Match with no ETag")
	}
	if s.hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2", s.hits.Load())
	}
}

// A 304 with no cached entry must surface as an error, not as a zero object.
func TestAudit_UnsolicitedNotModified(t *testing.T) {
	s := newSrv(t)
	s.code = 304
	var outcome string
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second,
		Observe: func(o string) { outcome = o }})
	pod, err := c.PodByName(context.Background(), "ns", "p")
	if err == nil {
		t.Fatalf("BUG: an unsolicited 304 with no cached entry returned pod %+v and no error", pod)
	}
	var se *StatusError
	if !as(err, &se) || se.Code != 304 {
		t.Fatalf("err = %v (%T), want *StatusError{304}", err, err)
	}
	if outcome != OutcomeError {
		t.Errorf("outcome = %q, want %q", outcome, OutcomeError)
	}
}

func as(err error, target **StatusError) bool {
	se, ok := err.(*StatusError)
	if ok {
		*target = se
	}
	return ok
}

// Once the entry is stale the revalidation carries the old ETag and gets a 200 with a
// new one; that lookup and later hits serve the new body.
func TestAudit_ETagChangeRefetches(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "10"
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()
	p, err := c.PodByName(ctx, "ns", "p")
	if err != nil || p.Name != "p" {
		t.Fatalf("%+v %v", p, err)
	}
	s.mu.Lock()
	s.etag, s.body = `"v2"`, `{"name":"p2","namespace":"ns"}`
	s.mu.Unlock()
	now = now.Add(11 * time.Second)
	p, err = c.PodByName(ctx, "ns", "p")
	if err != nil {
		t.Fatal(err)
	}
	if p.Name != "p2" {
		t.Fatalf("stale body served after the ETag changed: %+v", p)
	}
	p, err = c.PodByName(ctx, "ns", "p")
	if err != nil || p.Name != "p2" {
		t.Fatalf("cache not updated with the new body: %+v %v", p, err)
	}
}

func TestAudit_ConcurrentSameURL(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "60"
	var observed atomic.Int64
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second,
		Observe: func(string) { observed.Add(1) }})

	const n = 64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range n {
		wg.Go(func() {
			<-start
			pod, err := c.PodByName(context.Background(), "ns", "p")
			if err != nil {
				t.Errorf("PodByName: %v", err)
				return
			}
			if pod.Name != "p" {
				t.Errorf("pod = %+v", pod)
			}
		})
	}
	close(start)
	wg.Wait()
	if observed.Load() != n {
		t.Errorf("Observe called %d times for %d lookups", observed.Load(), n)
	}
	t.Logf("NO SINGLEFLIGHT: %d concurrent lookups of one URL produced %d server requests "+
		"(the cache dedupes only AFTER the first response lands)", n, s.hits.Load())
}

func TestAudit_ConcurrentMixedURLsRace(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "1"
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			for j := range 20 {
				var err error
				switch j % 4 {
				case 0:
					_, err = c.Container(ctx, fmt.Sprintf("containerd://c%d", i%4), time.Second)
				case 1:
					_, err = c.PodByName(ctx, "ns", fmt.Sprintf("p%d", i%4))
				case 2:
					_, err = c.PodByUID(ctx, fmt.Sprintf("u%d", i%4))
				case 3:
					_, err = c.PodByIP(ctx, fmt.Sprintf("10.0.0.%d", i%4))
				}
				if err != nil {
					t.Errorf("lookup %d: %v", j%4, err)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestAudit_ObserveOutcomes(t *testing.T) {
	s := newSrv(t)
	var got []string
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second,
		Observe: func(o string) { got = append(got, o) }})
	ctx := context.Background()

	s.mu.Lock()
	s.code = 404
	s.mu.Unlock()
	_, err := c.PodByName(ctx, "ns", "gone")
	if !IsNotFound(err) {
		t.Fatalf("IsNotFound(%v) = false", err)
	}

	s.mu.Lock()
	s.code = 500
	s.mu.Unlock()
	if _, err := c.PodByName(ctx, "ns", "boom"); err == nil {
		t.Fatal("500 returned nil error")
	}

	dead := New(Config{Base: "http://127.0.0.1:1", Timeout: 200 * time.Millisecond,
		Observe: func(o string) { got = append(got, o) }})
	if _, err := dead.PodByName(ctx, "ns", "x"); err == nil {
		t.Fatal("dead server returned nil error")
	}

	want := []string{OutcomeNotFound, OutcomeError, OutcomeError}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("outcomes = %v, want %v", got, want)
	}
}

// A 200 whose body does not decode is reported as OutcomeError and is not cached.
func TestAudit_MalformedJSONObservedNotCached(t *testing.T) {
	s := newSrv(t)
	s.maxAge = "10"
	s.body = `{"name": ` // truncated JSON
	var got []string
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second,
		Observe: func(o string) { got = append(got, o) }})
	if _, err := c.PodByName(context.Background(), "ns", "p"); err == nil {
		t.Fatal("truncated JSON decoded without error")
	}
	if len(got) != 1 || got[0] != OutcomeError {
		t.Fatalf("outcome = %v, want [%s]: a body that fails to decode must not be reported ok", got, OutcomeError)
	}
	// The second call reaches the server again, instead of failing from a poisoned
	// entry for the whole TTL.
	if _, err := c.PodByName(context.Background(), "ns", "p"); err == nil {
		t.Fatal("second call decoded without error")
	}
	if s.hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2 (malformed 200 must not be cached)", s.hits.Load())
	}
}

// The runtime prefix is stripped before the URL is built, so "containerd://x" and "x"
// share a cache entry.
func TestAudit_ContainerNormalizesID(t *testing.T) {
	s := newSrv(t)
	s.maxAge = "60"
	s.body = `{"containerId":"abc","container":{"name":"c"},"pod":{"name":"p","namespace":"ns"}}`
	var paths []string
	var mu sync.Mutex
	s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Cache-Control", "max-age=60")
		_, _ = w.Write([]byte(s.body))
	})
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	if _, err := c.Container(ctx, "containerd://abc", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Container(ctx, "abc", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 1 {
		t.Fatalf("made %d requests (%v); the normalized ID + wait-stripped key must share one entry", len(paths), paths)
	}
	if paths[0] != "/v1/containers/abc" {
		t.Fatalf("path = %q, want /v1/containers/abc", paths[0])
	}
}

// The cache stores one decoded value per URL, so an entry that cannot be copied into the
// caller's type is dropped and re-fetched unconditionally: an If-None-Match would only
// earn another 304.
func TestCacheTypeMismatchRefetches(t *testing.T) {
	s := newSrv(t)
	s.etag, s.maxAge = `"v1"`, "3600"
	s.body = `{"name":"web","namespace":"ns","uid":"u1"}`
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	u := c.base + "/v1/pods/ns/web"

	if _, err := getObject[kubemeta.Pod](ctx, c, u, request{}); err != nil {
		t.Fatal(err)
	}
	if n := s.hits.Load(); n != 1 {
		t.Fatalf("hits = %d after populate, want 1", n)
	}

	type nameOnly struct {
		Name string `json:"name"`
	}
	other, err := getObject[nameOnly](ctx, c, u, request{})
	if err != nil {
		t.Fatal(err)
	}
	if other.Name != "web" {
		t.Fatalf("mismatched-type lookup returned %+v", other)
	}
	if n := s.hits.Load(); n != 2 {
		t.Fatalf("hits = %d; a type-mismatched entry must be re-fetched, not served from a retained body", n)
	}
	s.mu.Lock()
	cond := s.lastETag
	s.mu.Unlock()
	if cond != "" {
		t.Fatalf("re-fetch sent If-None-Match %q; it must not revalidate an entry it cannot decode", cond)
	}

	again, err := getObject[nameOnly](ctx, c, u, request{})
	if err != nil {
		t.Fatal(err)
	}
	if n := s.hits.Load(); n != 2 || again.Name != "web" {
		t.Fatalf("hits = %d, name = %q; the re-fetch should have cached the new type", n, again.Name)
	}
}

// An entry of the caller's type, stored between the mismatch and the write lock, survives.
func TestCacheTypeMismatchKeepsConcurrentReplacement(t *testing.T) {
	if testrace.Enabled {
		t.Skip("replaces the entry under a read lock while the lookup waits for the write lock, which the race detector cannot order")
	}
	const key = "http://metadata.test/v1/pod-uids/u1"
	c := New(Config{Base: "http://metadata.test"})
	c.http.Transport = responseTransport(func(*http.Request) (*http.Response, error) {
		// Not cacheable, so the response cannot replace a wrongly dropped entry.
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Cache-Control": {"no-store"}},
			Body: io.NopCloser(strings.NewReader(`{"name":"web"}`))}, nil
	})
	expires := time.Now().Add(time.Hour)
	c.cache[key] = cacheEntry{decoded: &kubemeta.NodeMetadata{}, expires: expires, used: time.Now()}

	c.mu.RLock()
	done := make(chan error, 1)
	go func() {
		_, err := c.PodByUID(context.Background(), "u1")
		done <- err
	}()
	// TryRLock fails once the lookup is waiting for the write lock.
	for deadline := time.Now().Add(10 * time.Second); c.mu.TryRLock(); time.Sleep(time.Millisecond) {
		c.mu.RUnlock()
		if time.Now().After(deadline) {
			c.mu.RUnlock()
			t.Fatal("the lookup never asked for the write lock")
		}
	}
	replacement := &kubemeta.Pod{Name: "newer"}
	c.cache[key] = cacheEntry{decoded: replacement, expires: expires, used: time.Now()}
	c.mu.RUnlock()

	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := c.cache[key].decoded; got != replacement {
		t.Fatalf("cached value = %v; the lookup dropped an entry of its own type", got)
	}
}

// The sweep must not delete on expiry: a stale entry still holds the ETag, and a URL read
// less often than the sweep would re-fetch a full body every time.
func TestSweepKeepsStaleEntriesForRevalidation(t *testing.T) {
	srv, hits := cachingServer(t, `"v1"`, `{"name":"web","uid":"u1"}`)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }

	ctx := context.Background()
	_, _ = c.PodByUID(ctx, "u1") // populate (hit 1)

	// Each read is past the 10s TTL, so each is a conditional GET answered 304.
	for i := range 3 {
		now = now.Add(time.Minute)
		if p, err := c.PodByUID(ctx, "u1"); err != nil || p.Name != "web" {
			t.Fatalf("read %d: pod=%v err=%v", i, p, err)
		}
	}
	if n := atomic.LoadInt32(hits); n != 4 {
		t.Fatalf("server hits = %d; want 4 (one populate + three revalidations)", n)
	}
	if got := len(c.cache); got != 1 {
		t.Fatalf("cache entries = %d; want 1 — the entry the slow poller keeps revalidating", got)
	}

	// Past the idle window it is swept, or a dead container's pod document would be
	// held forever.
	now = now.Add(cacheMaxIdle + time.Minute)
	c.mu.Lock()
	c.evictLocked()
	c.mu.Unlock()
	if got := len(c.cache); got != 0 {
		t.Fatalf("cache entries = %d; want 0 — an idle entry is never asked for again", got)
	}
}

// encoding/json's bare error names neither the package nor the URL. Both a cacheable 200
// and a no-store one must be wrapped.
func TestDecodeErrorNamesThePackageAndTheURL(t *testing.T) {
	for _, maxAge := range []string{"10", ""} {
		name := "cacheable"
		if maxAge == "" {
			name = "no-store"
		}
		t.Run(name, func(t *testing.T) {
			s := newSrv(t)
			s.maxAge = maxAge
			s.body = `{"name": ` // truncated JSON
			c := New(Config{Base: s.URL, Timeout: 5 * time.Second})

			_, err := c.PodByName(context.Background(), "ns", "p")
			if err == nil {
				t.Fatal("truncated JSON decoded without error")
			}
			var de *DecodeError
			if !errors.As(err, &de) {
				t.Fatalf("err = %v (%T), want a *DecodeError", err, err)
			}
			if !strings.Contains(de.URL, "/v1/pods/ns/p") {
				t.Errorf("DecodeError.URL = %q, want the requested endpoint", de.URL)
			}
			msg := err.Error()
			if !strings.Contains(msg, "metaclient") {
				t.Errorf("the error does not name this package: %q", msg)
			}
			if !strings.Contains(msg, de.URL) {
				t.Errorf("the error does not name the URL: %q", msg)
			}
			// The json error itself must stay reachable.
			var se *json.SyntaxError
			if !errors.As(err, &se) && !errors.Is(err, io.ErrUnexpectedEOF) && de.Unwrap() == nil {
				t.Errorf("the wrapped encoding/json error is unreachable: %v", err)
			}
		})
	}
}

// The over-cap eviction sweeps idle entries too, so it must advance lastSweep, or the next
// insert repeats the full sweep under the shared mutex.
func TestOverCapEvictionAdvancesSweepCadence(t *testing.T) {
	c := New(Config{Base: "http://unused", Timeout: time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }

	c.mu.Lock()
	for i := 0; i <= maxCacheEntries; i++ {
		c.cache[fmt.Sprintf("u%d", i)] = cacheEntry{used: now}
	}
	c.evictLocked()
	got, sweep := len(c.cache), c.lastSweep
	c.mu.Unlock()

	if got > evictLowWater {
		t.Fatalf("cache entries = %d after the over-cap eviction, want <= %d", got, evictLowWater)
	}
	if !sweep.Equal(now) {
		t.Fatalf("lastSweep = %v, want %v: the over-cap eviction swept idles without recording it", sweep, now)
	}
}
