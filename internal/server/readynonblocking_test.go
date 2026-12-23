// SPDX-License-Identifier: MIT

package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// A `?wait=0` lookup cannot block, so during the initial sync it must not park,
// count against the blocked-lookup cap or be shed by it. Agents send such
// lookups routinely, and they would take the slots reserved for requests that
// wait.
func TestNonBlockingLookupsDoNotSpendTheReadinessParkBudget(t *testing.T) {
	st := store.New(time.Minute, store.WithMaxWaiters(1))
	// One slot, held below by a blocking lookup, so a stolen slot is
	// observable.
	api := New(Config{
		Store:    st,
		Services: services.NewIndex(),
		Resolver: stubResolver{},
		MaxWait:  30 * time.Second,
		Ready:    make(chan struct{}), // never closed: the caches never sync
	})
	srv := httptest.NewServer(api.Handler())
	defer srv.Close()

	client := &http.Client{Timeout: 10 * time.Second}
	get := func(query string) (int, string) {
		resp, err := client.Get(srv.URL + "/v1/containers/" + strings.Repeat("a", 64) + query)
		if err != nil {
			t.Fatalf("GET %s: %v", query, err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		resp, err := client.Get(srv.URL + "/v1/containers/" + strings.Repeat("b", 64) + "?wait=30s")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for api.readyParked.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the blocking lookup never parked on the readiness gate")
		}
		time.Sleep(time.Millisecond)
	}

	shedBefore := st.ShedLookups()
	code, body := get("?wait=0")

	// Still a 503, since a 404 would claim an unread cache was read, but the
	// sync's 503 and not the cap's.
	if code != http.StatusServiceUnavailable {
		t.Fatalf("wait=0 during the initial sync: status %d, want 503; body %q", code, body)
	}
	if strings.Contains(body, store.ErrTooManyWaiters.Error()) {
		t.Errorf("wait=0 during the initial sync was refused by the blocked-lookup cap (%q): a lookup that "+
			"declined to block took a slot from the ones that did, and the agent is told the service is "+
			"overloaded when it is merely still syncing", body)
	}
	if !strings.Contains(body, errNotSynced.Error()) {
		t.Errorf("wait=0 during the initial sync: body %q, want it to name the sync — that is the condition "+
			"this pod is actually in", body)
	}
	if got := st.ShedLookups() - shedBefore; got != 0 {
		t.Errorf("ShedLookups moved by %d for a lookup that cannot block: kubescrape_container_lookups_shed_total "+
			"is the abuse signal, and every agent's ?wait=0 cadvisor lookup would move it through the whole of "+
			"a rolling update", got)
	}
	// The blocking lookup must still hold its slot.
	if got := api.readyParked.Load(); got != 1 {
		t.Errorf("readyParked = %d after the non-blocking lookup, want 1", got)
	}

	api.Drain()
	wg.Wait()
}

// Once synced, a wait=0 lookup is answered even with the cap full.
func TestNonBlockingLookupIsUnaffectedOnceSynced(t *testing.T) {
	st := store.New(time.Minute, store.WithMaxWaiters(1))
	ready := make(chan struct{})
	close(ready)
	api := New(Config{
		Store:    st,
		Services: services.NewIndex(),
		Resolver: stubResolver{},
		MaxWait:  30 * time.Second,
		Ready:    ready,
	})
	srv := httptest.NewServer(api.Handler())
	defer srv.Close()

	shedBefore := st.ShedLookups()
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(
		srv.URL + "/v1/containers/" + strings.Repeat("c", 64) + "?wait=0")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("wait=0 against a synced empty store: status %d, want 404; body %q", resp.StatusCode, b)
	}
	if got := st.ShedLookups() - shedBefore; got != 0 {
		t.Errorf("ShedLookups moved by %d for a synced non-blocking lookup", got)
	}
}
