// SPDX-License-Identifier: MIT

package metaclient

// One Client is shared by every concurrent ingest handler, so serving a cache hit must
// not take the exclusive lock.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// A hit must be servable while another goroutine holds the cache for reading.
func TestCacheHitDoesNotTakeTheExclusiveLock(t *testing.T) {
	srv, hits := cachingServer(t, `"v1"`, `{"name":"web","uid":"u1"}`)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatalf("populate: %v", err)
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	done := make(chan error, 1)
	go func() {
		_, err := c.PodByUID(ctx, "u1")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cache hit failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a cache hit blocked behind a concurrent reader: the hit path must not take the write lock")
	}
	if n := atomic.LoadInt32(hits); n != 1 {
		t.Errorf("server hits = %d, want 1: the second lookup was served from the cache", n)
	}
}

// The idle stamp must still be refreshed well inside the eviction window, or a URL read on
// every push would be swept.
func TestCacheHitRefreshesTheIdleStampWithinTheWindow(t *testing.T) {
	// Long-lived, so every read below is a hit: the 304 path re-stamps under the write
	// lock and would hide whether the hit path does.
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=3600")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		t.Fatalf("populate: %v", err)
	}

	// Read it steadily for well past the idle window, then sweep.
	for elapsed := time.Duration(0); elapsed < 3*cacheMaxIdle; elapsed += cacheMaxIdle / 4 {
		now = now.Add(cacheMaxIdle / 4)
		if _, err := c.PodByUID(ctx, "u1"); err != nil {
			t.Fatalf("read at %v: %v", elapsed, err)
		}
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("server hits = %d, want 1: the reads above must all be cache hits", n)
	}
	c.mu.Lock()
	c.lastSweep = time.Time{}
	c.evictLocked()
	n := len(c.cache)
	c.mu.Unlock()
	if n != 1 {
		t.Fatalf("cache entries = %d, want 1: a continuously-read entry was swept as idle", n)
	}
}

// BenchmarkCacheHitParallel is the hit path under concurrent callers of one Client.
func BenchmarkCacheHitParallel(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"web","uid":"u1"}`))
	}))
	defer srv.Close()
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()
	if _, err := c.PodByUID(ctx, "u1"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.PodByUID(ctx, "u1"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// A hit costs two allocations: the key and the caller's result struct. The wait is only
// rendered when a request is made, and the copy is shallow on purpose
// (TestCacheHitsShareMapsAndSlicesWithTheCache).
func TestCacheHitAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("allocation budgets are meaningless under -race")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "max-age=3600")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"containerId":"abc","name":"web","uid":"u1","pod":{"name":"web"}}`))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{Base: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()

	const ceiling = 2
	for _, tc := range []struct {
		name   string
		lookup func() error
	}{
		{"Container/wait=0", func() error { _, err := c.Container(ctx, "containerd://abc", 0); return err }},
		{"Container/wait=2s", func() error { _, err := c.Container(ctx, "abc", 2*time.Second); return err }},
		{"PodByUID", func() error { _, err := c.PodByUID(ctx, "u1"); return err }},
		{"PodByName", func() error { _, err := c.PodByName(ctx, "ns", "web"); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.lookup(); err != nil { // populate
				t.Fatal(err)
			}
			if got := testing.AllocsPerRun(200, func() {
				if err := tc.lookup(); err != nil {
					t.Fatal(err)
				}
			}); got > ceiling {
				t.Errorf("a warm cache hit allocates %.0f times, want <= %d", got, ceiling)
			}
		})
	}
}
