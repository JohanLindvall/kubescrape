// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/store"
)

// The store caps how many lookups may park, which bounds memory only if each
// costs little. maxHeaderBytes and releaseParkedHead (waitercost_test.go)
// ensure that. The refusal is net/http's own 431, so no handler runs and
// kubescrape_http_requests_total does not count it.
func TestOversizedRequestHeadersAreRefused(t *testing.T) {
	srv := newAPI(store.New(time.Minute), time.Second).HTTPServer(":0")
	base := listenAndServe(t, srv)

	// Over our bound but far under net/http's 1 MiB default, so an unset
	// MaxHeaderBytes fails here.
	req, err := http.NewRequest(http.MethodGet, base+"/v1/containers/abc?wait=0", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Padding", strings.Repeat("p", 64<<10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("oversized-header request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("status %d for a 64 KiB header, want 431: the memory one parked lookup costs is the caller's to choose, "+
			"so the store's waiter cap bounds a count and not the process", resp.StatusCode)
	}
}

// The bound must stay clear of what this API legitimately receives: an agent
// does not recover from a 431. Only bytes are bounded, not the header count.
func TestOrdinaryRequestHeadersArePassed(t *testing.T) {
	srv := newAPI(store.New(time.Minute), time.Second).HTTPServer(":0")
	base := listenAndServe(t, srv)

	for _, tc := range []struct {
		name string
		set  func(http.Header)
	}{
		{
			// A ServiceAccount JWT (~1 KB) plus an ETag is the largest header
			// this API needs.
			name: "an agent's poll",
			set: func(h http.Header) {
				h.Set("Authorization", "Bearer "+strings.Repeat("t", 2<<10))
				h.Set("If-None-Match", `"0123456789abcdef"`)
				h.Set("User-Agent", "kubescrape-agent/test")
			},
		},
		{
			// A service mesh plus a tracing sidecar.
			name: "a mesh's worth of forwarding headers",
			set: func(h http.Header) {
				for i := range 128 {
					h.Set(fmt.Sprintf("X-Forwarded-P%d", i), "some-value")
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, base+"/v1/containers/abc?wait=0", nil)
			if err != nil {
				t.Fatal(err)
			}
			tc.set(req.Header)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("ordinary request: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusRequestHeaderFieldsTooLarge {
				t.Fatalf("status 431 for an ordinary agent request: the header bound (%d bytes) "+
					"is below what this API sends", maxHeaderBytes)
			}
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status %d, want 404 (the container is unknown to an empty store)", resp.StatusCode)
			}
		})
	}
}

// The client must be able to read the 431, rather than see a reset.
func TestOversizedHeaderRefusalIsAReadableResponse(t *testing.T) {
	srv := newAPI(store.New(time.Minute), time.Second).HTTPServer(":0")
	base := listenAndServe(t, srv)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/pods/ns/name", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Padding", strings.Repeat("p", 32<<10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("no readable response to an oversized-header request: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("status %d, want 431", resp.StatusCode)
	}
}
