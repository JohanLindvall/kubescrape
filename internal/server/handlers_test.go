// SPDX-License-Identifier: MIT

// Tests for the lookup handlers (handlers.go): wait budgets, and the
// metadata response caching (Cache-Control/ETag, httpcache.go) they serve
// through.
package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// A client-supplied wait must only ever SHORTEN the server budget. Both the
// duration form and the plain-seconds form (including values that would
// overflow naive Duration arithmetic) clamp to MaxWait.
func TestWaitClampsToMaxWait(t *testing.T) {
	st := store.New(time.Minute)
	const maxWait = 50 * time.Millisecond
	srv := httptest.NewServer(newAPI(st, maxWait).Handler())
	defer srv.Close()

	for _, q := range []string{
		"wait=1h",                  // duration beyond max
		"wait=3600",                // plain seconds beyond max
		"wait=9223372036854775807", // would overflow secs*time.Second without the pre-clamp
	} {
		start := time.Now()
		getJSON(t, srv.URL+"/v1/containers/nope?"+q, http.StatusNotFound, nil)
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("%s: waited %v; want clamp to the %v MaxWait", q, elapsed, maxWait)
		}
	}
}

// Hostile/degenerate wait values: rejected or degraded, never a long block.
func TestWaitParameterEdgeCases(t *testing.T) {
	st := store.New(time.Minute)
	srv := testServer(t, st, closedChan())

	// Rejected outright.
	for _, q := range []string{
		"wait=-3600",                // negative seconds
		"wait=-9223372037",          // negative overflow: wraps positive in the naive multiplication
		"wait=-1h",                  // negative duration
		"wait=1e18",                 // scientific notation is neither form
		"wait=99999999999999999999", // overflows int64 in both parsers
		"wait=%20",                  // whitespace
	} {
		getJSON(t, srv.URL+"/v1/containers/nope?"+q, http.StatusBadRequest, nil)
	}
	// wait=0 degrades to a non-blocking miss.
	start := time.Now()
	getJSON(t, srv.URL+"/v1/containers/nope?wait=0", http.StatusNotFound, nil)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("wait=0 blocked for %v", elapsed)
	}
}

// The ETag must be stable across identical responses (map-key JSON ordering
// is deterministic in encoding/json); a changing ETag would defeat every
// metaclient revalidation.
func TestETagStableAcrossIdenticalResponses(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := cachingServer(t, st, 10*time.Second)

	get := func() string {
		resp, err := http.Get(srv.URL + "/v1/containers/cafe01")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d", resp.StatusCode)
		}
		return resp.Header.Get("ETag")
	}
	first := get()
	if first == "" {
		t.Fatal("no ETag")
	}
	for range 5 {
		if got := get(); got != first {
			t.Fatalf("ETag changed across identical responses: %q -> %q", first, got)
		}
	}
}

// CacheTTL 0 disables the whole conditional-request surface: no ETag header,
// and If-None-Match (even "*") is ignored — always a full 200.
func TestCacheTTLZeroDisables304(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := testServer(t, st, closedChan()) // CacheTTL 0

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/containers/cafe01", nil)
	req.Header.Set("If-None-Match", "*")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d; want 200 with caching disabled", resp.StatusCode)
	}
	if et := resp.Header.Get("ETag"); et != "" {
		t.Fatalf("ETag %q; want none with caching disabled", et)
	}
}

// If-None-Match may carry a LIST of entity tags, and weak comparison (W/) must
// match. Both work.
func TestIfNoneMatchMultipleETags(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := cachingServer(t, st, 10*time.Second)

	etag := condGet(t, srv.URL+"/v1/containers/cafe01", "", http.StatusOK)
	for _, hdr := range []string{
		`"deadbeef", ` + etag,
		etag + `, "deadbeef"`,
		`"a", W/` + etag + `, "b"`,
		`*`,
	} {
		condGet(t, srv.URL+"/v1/containers/cafe01", hdr, http.StatusNotModified)
	}
	// A non-matching list is a full 200.
	condGet(t, srv.URL+"/v1/containers/cafe01", `"nope", W/"other"`, http.StatusOK)
}

// etagMatches runs on every cached revalidation of every unauthenticated
// metadata route, over a header the client wrote: splitting it into a slice
// first cost an allocation per request, and a header of nothing but commas
// (bounded only by MaxHeaderBytes) a ~200 KB transient one. Matching,
// non-matching and hostile lists alike must allocate nothing — and still
// answer what the list says.
func TestETagMatchesIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations")
	}
	const etag = `"0123456789abcdef0123456789abcdef"`
	hostile := strings.Repeat(",", 12000) + etag
	for _, tc := range []struct {
		name, header string
		want         bool
	}{
		{"single", etag, true},
		{"weak in a list", `"a", W/` + etag + `, "b"`, true},
		{"star", `*`, true},
		{"no match", `"a", "b", W/"c"`, false},
		{"empty members", `,, ,`, false},
		{"commas then the tag", hostile, true},
	} {
		if got := etagMatches(tc.header, etag); got != tc.want {
			t.Errorf("%s: etagMatches = %v, want %v", tc.name, got, tc.want)
		}
		if allocs := testing.AllocsPerRun(20, func() { etagMatches(tc.header, etag) }); allocs != 0 {
			t.Errorf("%s: etagMatches allocated %.0f times per call, want 0", tc.name, allocs)
		}
	}
}

// max-age has second granularity, so a sub-second -metadata-cache-ttl used to
// truncate to "max-age=0" — which tells the client to cache NOTHING (the
// opposite of a short cache) while the server still hashed an ETag per
// response. Any non-zero TTL must round up to at least a second; TTL 0 disables
// caching before the header is written (TestCacheTTLZeroDisables304).
func TestSubSecondCacheTTLRoundsUp(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := cachingServer(t, st, 500*time.Millisecond)

	resp, err := http.Get(srv.URL + "/v1/containers/cafe01")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if got := resp.Header.Get("Cache-Control"); got != "max-age=1" {
		t.Fatalf("Cache-Control = %q; want max-age=1 (a sub-second TTL must not disable client caching)", got)
	}
}

func cachingServer(t *testing.T, st *store.Store, ttl time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(New(Config{
		Store:    st,
		Services: services.NewIndex(),
		Resolver: stubResolver{},
		MaxWait:  500 * time.Millisecond,
		CacheTTL: ttl,
		Ready:    closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func condGet(t *testing.T, url, inm string, want int) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if inm != "" {
		req.Header.Set("If-None-Match", inm)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != want {
		t.Fatalf("If-None-Match %q: status %d, want %d", inm, resp.StatusCode, want)
	}
	return resp.Header.Get("ETag")
}

// A node-targets 304 answered from the ETag memo must never extend a client's
// entitlement past the memo's builtAt+TTL. builtAt is refreshed by WHOEVER
// rebuilds the list (a second agent during a rolling update, an operator's
// curl, a restarted client), so a revalidation can arrive from a client whose
// own copy dates from an earlier window; re-stamping a full max-age on a memo
// already almost a TTL old would let that client serve its copy for ~2×TTL
// after the list changed. The 304 must grant only the remaining window
// (floored — rounding up would over-promise), and once nothing remains the
// store must be consulted.
// The wall-clock fallback, which is what runs when a deployment has not wired
// every change-token source (see Config.OwnerGeneration). Its arithmetic is
// unchanged and still has to hold: without a token the memo cannot know a store
// write happened, so staleness is bounded by builtAt+TTL and a 304 hands out
// only what remains of that window. With the token wired this scenario does not
// arise at all — the change at t=3 is noticed immediately, which is what
// TestNodeTargetsMemoRebuildsWhenAnySourceChanges pins.
func TestNodeTargetsMemo304GrantsOnlyTheRemainingTTLWithoutAChangeToken(t *testing.T) {
	s := targetsFixture{pods: 3, cacheTTL: 10 * time.Second, noOwnerGen: true}.build(t)
	base := time.Now()
	now := base
	s.now = func() time.Time { return now }
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	url := srv.URL + "/v1/nodes/node1/targets"

	revalidate := func(t *testing.T, etag string) (int, string, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		req.Header.Set("If-None-Match", etag)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode, resp.Header.Get("Cache-Control"), resp.Header.Get("ETag")
	}

	// t=0: client A takes the 200 and its full 10s window.
	etag := getETag(t, url, "")
	if etag == "" {
		t.Fatal("no ETag on the first response")
	}

	// t=2: a second requester with no validator rebuilds the unchanged list,
	// refreshing the memo's builtAt to t=2.
	now = base.Add(2 * time.Second)
	if got := getETag(t, url, ""); got != etag {
		t.Fatalf("unchanged list renamed: %q -> %q", etag, got)
	}
	builds := s.targetBuilds.Load()

	// t=3: the node's target list actually changes. With no change token the
	// memo does not notice — it is bounded by time, not invalidated by store
	// writes. That is precisely the limitation the token removes.
	addPod(s.store)

	// t=10: client A's window lapsed; it revalidates. The memo (age 8s) still
	// answers 304 — up-to-TTL staleness is the trade the memo makes — but the
	// grant is the REMAINING 2s, not a fresh 10: max-age=10 here would entitle
	// A to the t=0 list until t=20, ~2×TTL after the change at t=3.
	now = base.Add(10 * time.Second)
	status, cc, _ := revalidate(t, etag)
	if status != http.StatusNotModified {
		t.Fatalf("revalidation inside the memo window: status = %d, want 304", status)
	}
	if cc != "max-age=2" {
		t.Errorf("Cache-Control = %q, want max-age=2 (TTL 10s minus memo age 8s, floored)", cc)
	}
	if n := s.targetBuilds.Load(); n != builds {
		t.Errorf("builds = %d, want %d: a memo 304 must not derive the response", n, builds)
	}

	// t=11.5: 500ms of the memo's window remain, which floors to no grant at
	// all — the memo counts as expired, the store is consulted, and the changed
	// list becomes a 200 under a new tag. Client A's total entitlement never
	// passed t=12 = builtAt+TTL.
	now = base.Add(11*time.Second + 500*time.Millisecond)
	status, _, newTag := revalidate(t, etag)
	if status != http.StatusOK {
		t.Fatalf("revalidation past the remaining window: status = %d, want 200", status)
	}
	if newTag == etag {
		t.Error("changed list served under the old tag")
	}
	if n := s.targetBuilds.Load(); n != builds+1 {
		t.Errorf("builds = %d, want %d: an expired memo must consult the store", n, builds+1)
	}
}

// A plain-integer ?wait= with a SUB-SECOND MaxWait must clamp to MaxWait, not
// truncate to zero whole seconds (which silently made the lookup non-blocking).
func TestWaitBudgetSubSecondMaxWait(t *testing.T) {
	s := New(Config{MaxWait: 700 * time.Millisecond})
	for _, tc := range []struct {
		q    string
		want time.Duration
	}{
		{"?wait=1", 700 * time.Millisecond},              // integer form clamps to MaxWait
		{"?wait=1s", 700 * time.Millisecond},             // duration form clamps identically
		{"?wait=200ms", 200 * time.Millisecond},          // shorter than MaxWait honored
		{"?wait=99999999999999", 700 * time.Millisecond}, // overflow-guard path
		{"", 700 * time.Millisecond},                     // default = MaxWait
	} {
		r := httptest.NewRequest("GET", "/v1/containers/x"+tc.q, nil)
		got, err := s.waitBudget(r)
		if err != nil {
			t.Fatalf("%q: %v", tc.q, err)
		}
		if got != tc.want {
			t.Fatalf("%q: budget = %v, want %v", tc.q, got, tc.want)
		}
	}
}

// /v1/pod-ips 200s must carry NO freshness lifetime even with a CacheTTL
// configured: the IP index exists for immediacy (IPs recycle), and a cached
// entry would let metaclient re-serve the OLD owner of a recycled IP for up to
// the TTL. It is spelled `no-store` rather than left blank — silence lets a
// shared cache store and heuristically freshen the response anyway. The
// pod-name/uid endpoints keep their cache headers.
func TestPodByIPUncached(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := cachingServer(t, st, 10*time.Second)

	get := func(path string) http.Header {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status = %d", path, resp.StatusCode)
		}
		return resp.Header
	}
	if h := get("/v1/pod-ips/10.1.2.3"); h.Get("Cache-Control") != "no-store" || h.Get("ETag") != "" {
		t.Fatalf("pod-ips cache headers = %q / %q; want no-store and no ETag",
			h.Get("Cache-Control"), h.Get("ETag"))
	}
	if h := get("/v1/pod-uids/pod-uid"); h.Get("Cache-Control") == "" {
		t.Fatal("pod-uids lost its cache headers")
	}
}

// The two routes whose answers must never be stored say so EXPLICITLY, on
// misses as well as hits. A response with no explicit freshness information is
// storable and heuristically freshenable by a shared cache (RFC 9111 4.2.2),
// and 404 is one of the statuses that applies to (RFC 9110 15.1) — so "we sent
// no Cache-Control" was never the same as "do not store this". What that cost:
// a cached /v1/pod-ips answer outlives the pod that took the recycled address,
// and a cached /v1/self answer — the one response that names its CALLER —
// hands the first asker's identity to the next.
func TestNoStoreOnCallerAndPodIPRoutes(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st) // owns 10.1.2.3; nothing owns the loopback address the test client calls from
	srv := cachingServer(t, st, 10*time.Second)

	for _, tc := range []struct {
		path, want string
		status     int
	}{
		{"/v1/pod-ips/10.1.2.3", "no-store", http.StatusOK},
		{"/v1/pod-ips/10.9.9.9", "no-store", http.StatusNotFound},
		// The /v1/self 200 stays privately CACHEABLE on purpose (private +
		// max-age + ETag makes a self-attributes re-read a 304); only its 404,
		// which carries no lifetime at all, needs the explicit refusal.
		{"/v1/self", "private, no-store", http.StatusNotFound},
	} {
		resp, err := http.Get(srv.URL + tc.path)
		if err != nil {
			t.Fatal(err)
		}
		cc := resp.Header.Get("Cache-Control")
		code := resp.StatusCode
		_ = resp.Body.Close()
		if code != tc.status {
			t.Fatalf("%s: status = %d, want %d", tc.path, code, tc.status)
		}
		if cc != tc.want {
			t.Errorf("%s: Cache-Control = %q, want %q", tc.path, cc, tc.want)
		}
	}
}

// The node-targets route carries the writeCached treatment like the other
// metadata 200s: a stable ETag across identical requests (the target order
// must be deterministic — PodsOnNode iterates a map) and a 304 on
// If-None-Match, so agents stop re-downloading every pod document on the
// node each scrape cycle when nothing changed.
func TestNodeTargetsCachedWithStableETag(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	// MANY pods, each with several annotated ports. The property under test is
	// that the response is SORTED before hashing, because PodsOnNode iterates a
	// map and Go randomizes map order per range — with a single pod and a
	// single target the slice is trivially ordered and the test could not fail
	// however the handler behaved, which is what it did for its whole life.
	// Enough targets that an unsorted body would differ across requests with
	// overwhelming probability.
	for i := range 12 {
		addTargetPod(st, i)
	}
	srv := cachingServer(t, st, 10*time.Second)

	url := srv.URL + "/v1/nodes/node1/targets"
	etag := condGet(t, url, "", http.StatusOK)
	if etag == "" {
		t.Fatal("no ETag on the targets response")
	}
	for range 20 { // deterministic body → stable tag
		if e := condGet(t, url, "", http.StatusOK); e != etag {
			t.Fatalf("ETag changed across identical requests: %q vs %q "+
				"(the targets response must be sorted before hashing)", e, etag)
		}
	}
	condGet(t, url, etag, http.StatusNotModified)

	// With caching disabled (TTL 0) the route stays a plain 200, no ETag.
	plain := cachingServer(t, st, 0)
	if e := condGet(t, plain.URL+"/v1/nodes/node1/targets", "", http.StatusOK); e != "" {
		t.Fatalf("TTL 0 must not stamp an ETag, got %q", e)
	}
}
