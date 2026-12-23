// SPDX-License-Identifier: MIT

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

// A client's wait may only shorten the server's budget, in both the duration
// and the plain-seconds form.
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

func TestWaitParameterEdgeCases(t *testing.T) {
	st := store.New(time.Minute)
	srv := testServer(t, st, closedChan())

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
	// wait=0 is a non-blocking miss.
	start := time.Now()
	getJSON(t, srv.URL+"/v1/containers/nope?wait=0", http.StatusNotFound, nil)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("wait=0 blocked for %v", elapsed)
	}
}

// A changing ETag would defeat every client revalidation.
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

// CacheTTL 0 disables conditional requests: no ETag, and If-None-Match is
// ignored, even "*".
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

// If-None-Match may be a list, and weak tags must match.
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
	condGet(t, srv.URL+"/v1/containers/cafe01", `"nope", W/"other"`, http.StatusOK)
}

// etagMatches runs on every revalidation of unauthenticated routes over a
// client-written header, so no list may make it allocate.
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

// max-age has second granularity, and a sub-second TTL truncated to 0 would
// tell the client to cache nothing. Any non-zero TTL rounds up to a second.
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

// Without a change token (Config.OwnerGeneration unset) the memo cannot see a
// store write, so staleness is bounded by builtAt+TTL. Any requester may
// refresh builtAt, so a 304 must grant only the remaining window, rounded down:
// a full max-age would let a client serve its copy for ~2×TTL after a change.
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

	// t=0: client A gets the 200 and its 10s window.
	etag := getETag(t, url, "")
	if etag == "" {
		t.Fatal("no ETag on the first response")
	}

	// t=2: another requester rebuilds the unchanged list, so builtAt is t=2.
	now = base.Add(2 * time.Second)
	if got := getETag(t, url, ""); got != etag {
		t.Fatalf("unchanged list renamed: %q -> %q", etag, got)
	}
	builds := s.targetBuilds.Load()

	// t=3: the list changes, which the memo cannot notice.
	addPod(s.store)

	// t=10: client A revalidates. The memo is 8s old and still answers 304, but
	// may grant only the remaining 2s.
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

	// t=11.5: the remaining 500ms floors to nothing, so the store is consulted
	// and the changed list served.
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

// An integer ?wait= with a sub-second MaxWait must clamp to MaxWait, not
// truncate to zero and stop blocking.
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

// Pod IPs recycle, so a cached /v1/pod-ips answer could name the previous
// owner. It must say `no-store`: without it a shared cache may store the
// response anyway. The pod-name and uid routes stay cacheable.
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

// Misses must say no-store too: a shared cache may heuristically store a 404
// with no Cache-Control. A cached /v1/pod-ips answer can outlive the pod, and a
// cached /v1/self answer gives one caller's identity to another.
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
		// A /v1/self 200 stays privately cacheable; only its 404 needs the
		// refusal.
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

// The target order must be deterministic, since PodsOnNode iterates a map, or
// the ETag changes and agents download every pod document each cycle.
func TestNodeTargetsCachedWithStableETag(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	// Many pods with several ports each: with one target an unsorted body would
	// look stable.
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

	// With TTL 0 the route is a plain 200 without an ETag.
	plain := cachingServer(t, st, 0)
	if e := condGet(t, plain.URL+"/v1/nodes/node1/targets", "", http.StatusOK); e != "" {
		t.Fatalf("TTL 0 must not stamp an ETag, got %q", e)
	}
}
