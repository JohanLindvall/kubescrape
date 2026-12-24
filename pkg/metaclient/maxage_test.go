// SPDX-License-Identifier: MIT

package metaclient

// max-age is the server's number, and `secs * time.Second` overflows int64 nanoseconds.
// Config.Base may point at any server, so the lifetime must be clamped.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestMaxAgeIsClamped(t *testing.T) {
	for _, tc := range []struct {
		header string
		want   time.Duration
		why    string
	}{
		{"max-age=60", time.Minute, "an ordinary value passes through"},
		{"max-age=86400", maxCacheTTL, "exactly the cap"},
		{"max-age=86401", maxCacheTTL, "one second past the cap"},
		// Unclamped, the first wraps positive to ~49 years, never revalidated, and
		// the second wraps negative, which turns caching off.
		{"max-age=20000000000", maxCacheTTL, "wraps positive to ~49 years unclamped"},
		{"max-age=9300000000", maxCacheTTL, "wraps negative unclamped"},
		{"max-age=9223372036854775807", maxCacheTTL, "int64 max"},
		{"max-age=0", 0, "zero is not a TTL"},
		{"max-age=-5", 0, "negative is not a TTL"},
		{"max-age=99999999999999999999999", 0, "past int64: Atoi fails, no TTL"},
		{"no-store, max-age=20000000000", 0, "no-store beats any max-age"},
		{"", 0, "absent"},
	} {
		resp := &http.Response{Header: http.Header{}}
		if tc.header != "" {
			resp.Header.Set("Cache-Control", tc.header)
		}
		if got := maxAge(resp); got != tc.want {
			t.Errorf("maxAge(%q) = %v, want %v (%s)", tc.header, got, tc.want, tc.why)
		}
	}
}

// Directive names are case-insensitive (RFC 9111 §5.2) and a repeated Cache-Control
// header is one list (RFC 9110 §5.3), so no-store must beat a max-age in any spelling.
func TestMaxAgeDirectivesAreCaseInsensitiveAndMultiLine(t *testing.T) {
	for _, tc := range []struct {
		lines []string
		want  time.Duration
	}{
		{[]string{"No-Store, max-age=60"}, 0},
		{[]string{"Max-Age=60"}, time.Minute},
		{[]string{"max-age=60", "no-store"}, 0},
		{[]string{"NO-CACHE, max-age=60"}, 0},
		{[]string{"public", "MAX-AGE=120"}, 2 * time.Minute},
		{[]string{"max-age="}, 0},
		{[]string{`max-age="60"`}, time.Minute},
		{[]string{`max-age=60, no-cache="ETag, X-Metadata"`}, 0},
		{[]string{`extension="ignored, max-age=3600", max-age=60`}, time.Minute},
		{[]string{`extension="ignored, max-age=3600"`}, 0},
		{[]string{`extension="ignored, max-age=3600, ignored"`}, 0},
		{[]string{`extension="escaped\", max-age=3600, ignored", max-age=60`}, time.Minute},
		{[]string{"max-age=60, max-age=0"}, 0},
		{[]string{"max-age=0", "max-age=60"}, 0},
		{[]string{"max-age=garbage, max-age=60"}, 0},
		{[]string{"max-age=+60"}, 0},
	} {
		resp := &http.Response{Header: http.Header{}}
		for _, l := range tc.lines {
			resp.Header.Add("Cache-Control", l)
		}
		if got := maxAge(resp); got != tc.want {
			t.Errorf("maxAge(%q) = %v, want %v", tc.lines, got, tc.want)
		}
	}
}

func TestMaxAgeSubtractsAge(t *testing.T) {
	for _, tc := range []struct {
		age  string
		want time.Duration
	}{
		{"0", time.Minute},
		{"45", 15 * time.Second},
		{"60", 0},
		{"120", 0},
		{"9223372036854775807", 0},
		{"invalid", 0},
		{"-1", 0},
	} {
		resp := &http.Response{Header: http.Header{
			"Cache-Control": {"max-age=60"},
			"Age":           {tc.age},
		}}
		if got := maxAge(resp); got != tc.want {
			t.Errorf("Age=%q: maxAge = %v, want %v", tc.age, got, tc.want)
		}
	}
}

// The clamp seen from the outside: an entry must not stay fresh for decades, since the
// idle sweep never reclaims one that is being read.
func TestOverflowingMaxAgeDoesNotPinAnEntryForever(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=20000000000")
		w.Header().Set("ETag", `"v`+strconv.Itoa(int(n))+`"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
	}))
	t.Cleanup(srv.Close)

	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatal(err)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("hits = %d, want 1: the entry is cached for the clamped lifetime", n)
	}
	now = now.Add(maxCacheTTL + time.Hour)
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatal(err)
	}
	if n := hits.Load(); n != 2 {
		t.Fatalf("hits = %d after %v; a max-age that overflows time.Duration must not pin the "+
			"entry past maxCacheTTL", n, maxCacheTTL+time.Hour)
	}
}

// A max-age that wraps negative must not turn caching off.
func TestNegativelyOverflowingMaxAgeStillCaches(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=9300000000")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
	}))
	t.Cleanup(srv.Close)

	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	for i := range 3 {
		if _, err := c.PodByUID(ctx, "u1"); err != nil {
			t.Fatalf("lookup %d: %v", i, err)
		}
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("hits = %d, want 1: a max-age too large to represent must clamp, not disable caching", n)
	}
}
