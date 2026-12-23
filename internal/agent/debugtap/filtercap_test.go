// SPDX-License-Identifier: MIT

package debugtap

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// Filters are ANDed and matchAll stops only at one that does not match, so a
// long list that all match walks every attribute once per filter, on the
// exporting goroutine (for logs, the node's single sweep goroutine).
// maxSubscribers does not bound that work.
func TestAttrFilterCountIsBounded(t *testing.T) {
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	// Thousands of filters that all match, so none short-circuits.
	q := make(url.Values)
	for range 5000 {
		q.Add("attr", "*/*=*")
	}
	resp, err := http.Get(srv.URL + "?signal=logs&" + q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 512)
	n, _ := resp.Body.Read(body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("5000-filter stream = %d, want 400", resp.StatusCode)
	}
	// The refusal must name the limit, so the operator can fix the query.
	if msg := string(body[:n]); !strings.Contains(msg, strconv.Itoa(maxAttrFilters)) {
		t.Errorf("refusal does not name the limit: %q", msg)
	}
	// A refused request must cost nothing per export.
	if got := tap.active.Load(); got != 0 {
		t.Fatalf("refused stream still attached: active=%d", got)
	}
}

// One past the cap is refused; exactly the cap is served.
func TestAttrFilterCapBoundaries(t *testing.T) {
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	get := func(filters int) *http.Response {
		t.Helper()
		q := make(url.Values)
		q.Set("signal", "logs")
		for i := range filters {
			q.Add("attr", fmt.Sprintf("k8s.namespace.name=team-%d*", i))
		}
		req, err := http.NewRequest("GET", srv.URL+"?"+q.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		// The stream never ends on its own; cancelling the request detaches.
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		resp, err := http.DefaultClient.Do(req.WithContext(ctx))
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := get(maxAttrFilters + 1)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("%d filters = %d, want 400", maxAttrFilters+1, resp.StatusCode)
	}

	resp = get(maxAttrFilters)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%d filters = %d, want 200", maxAttrFilters, resp.StatusCode)
	}
}

// Matching a glob costs time linear in its length, per resource attribute, per
// export, so maxAttrFilters alone does not bound the work: a few very long
// globs cost as much as many short ones.
func TestAttrFilterSizeIsBounded(t *testing.T) {
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	q := make(url.Values)
	q.Set("signal", "logs")
	// Inside maxAttrFilters and under net/http's 1 MiB request line, so only
	// the endpoint's own ceiling can refuse this.
	for range 8 {
		q.Add("attr", "*"+strings.Repeat("a", 100<<10)+"*=*")
	}
	req, err := http.NewRequest("GET", srv.URL+"?"+q.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	// Detaches the stream if the request was wrongly accepted.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r2, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 512)
	n, _ := r2.Body.Read(body)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusBadRequest {
		t.Fatalf("eight 100 KiB globs = %d, want 400", r2.StatusCode)
	}
	if msg := string(body[:n]); !strings.Contains(msg, strconv.Itoa(maxAttrFilterBytes)) {
		t.Errorf("refusal does not name the limit: %q", msg)
	}
	if got := tap.active.Load(); got != 0 {
		t.Fatalf("refused stream still attached: active=%d", got)
	}
}

// One byte past the ceiling is refused; exactly the ceiling is served.
func TestAttrFilterSizeBoundaries(t *testing.T) {
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	get := func(globBytes int) *http.Response {
		t.Helper()
		const key = "k8s.namespace.name="
		q := make(url.Values)
		q.Set("signal", "logs")
		q.Add("attr", key+strings.Repeat("a", globBytes-len(key)))
		req, err := http.NewRequest("GET", srv.URL+"?"+q.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		resp, err := http.DefaultClient.Do(req.WithContext(ctx))
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := get(maxAttrFilterBytes + 1)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("a %d-byte filter = %d, want 400", maxAttrFilterBytes+1, resp.StatusCode)
	}

	resp = get(maxAttrFilterBytes)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("a %d-byte filter = %d, want 200", maxAttrFilterBytes, resp.StatusCode)
	}
}
