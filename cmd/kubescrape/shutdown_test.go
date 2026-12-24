// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// parkedServer starts an HTTP server whose handler blocks until release is
// closed. It returns the server, its URL and a func that waits until a request is
// in the handler.
func parkedServer(t *testing.T, release <-chan struct{}) (*http.Server, string, func()) {
	t.Helper()
	entered := make(chan struct{})
	var once bool
	mux := http.NewServeMux()
	mux.HandleFunc("/park", func(w http.ResponseWriter, _ *http.Request) {
		if !once {
			once = true
			close(entered)
		}
		<-release
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	return srv, "http://" + ln.Addr().String(), func() {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("request never reached the handler")
		}
	}
}

// The drain must run before srv.Shutdown, which waits for in-flight handlers:
// released any later, a parked handler would exhaust the budget and the process
// exit would cut its connection.
func TestShutdownHTTPDrainsBeforeShuttingDown(t *testing.T) {
	release := make(chan struct{})
	srv, url, waitEntered := parkedServer(t, release)

	go func() { _, _ = http.Get(url + "/park") }()
	waitEntered()

	log, h := newCapturingLogger()
	drained := 0
	err := shutdownHTTP(context.Background(), srv,
		func() int { drained = 1; close(release); return drained },
		func() int64 { return 0 },
		5*time.Second, log)
	if err != nil {
		t.Fatalf("shutdownHTTP: %v", err)
	}
	if drained != 1 {
		t.Fatal("the drain never ran")
	}
	if warns := h.at(slog.LevelWarn); len(warns) != 0 {
		t.Fatalf("clean shutdown warned: %v", warns)
	}
	if infos := h.at(slog.LevelInfo); len(infos) != 1 || !strings.Contains(infos[0], "released blocked container lookups") {
		t.Fatalf("infos = %v, want the released-lookups line", infos)
	}
}

// Requests still in flight when the budget expires are cut by the process exit,
// so a WARN must name the budget and their number.
func TestShutdownHTTPWarnsWhenTheBudgetExpires(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	srv, url, waitEntered := parkedServer(t, release)

	go func() { _, _ = http.Get(url + "/park") }()
	waitEntered()

	log, h := newCapturingLogger()
	// Nothing to drain, so the request stays parked.
	err := shutdownHTTP(context.Background(), srv,
		func() int { return 0 },
		func() int64 { return 3 },
		100*time.Millisecond, log)
	// Returning an error here would mask the real runErr.
	if err != nil {
		t.Fatalf("shutdownHTTP returned %v, want nil for a missed deadline", err)
	}
	warns := h.at(slog.LevelWarn)
	if len(warns) != 1 || !strings.Contains(warns[0], "budget exceeded") {
		t.Fatalf("warns = %v, want one budget-exceeded line", warns)
	}
	if got := h.attr(slog.LevelWarn, "requestsInFlight"); got != "3" {
		t.Fatalf("requestsInFlight attr = %q, want 3: the count is what makes the warning actionable", got)
	}
	if got := h.attr(slog.LevelWarn, "budget"); got == "" {
		t.Error("the warning does not name the budget it exceeded")
	}
	if infos := h.at(slog.LevelInfo); len(infos) != 0 {
		t.Fatalf("infos = %v, want none", infos)
	}
}

// At its deadline http.Server.Shutdown returns without closing active
// connections; only the process exit cuts them. The WARN's wording relies on
// that, so update it if Go changes this.
func TestShutdownDeadlineDoesNotCloseConnections(t *testing.T) {
	release := make(chan struct{})
	srv, url, waitEntered := parkedServer(t, release)

	type result struct {
		code int
		err  error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := http.Get(url + "/park")
		if err != nil {
			done <- result{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.ReadAll(resp.Body)
		done <- result{code: resp.StatusCode}
	}()
	waitEntered()

	log, _ := newCapturingLogger()
	if err := shutdownHTTP(context.Background(), srv,
		func() int { return 0 }, func() int64 { return 1 },
		100*time.Millisecond, log); err != nil {
		t.Fatalf("shutdownHTTP: %v", err)
	}

	// Nothing was closed: the request is still parked.
	select {
	case got := <-done:
		t.Fatalf("the client finished at the shutdown deadline (%+v); Shutdown is not supposed to close an active connection", got)
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("the client got a transport error after the shutdown deadline: %v", got.err)
		}
		if got.code != http.StatusServiceUnavailable {
			t.Fatalf("client status = %d, want %d (the handler's own response)", got.code, http.StatusServiceUnavailable)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler's response never reached the client")
	}
}

// After the inline join the deferred one must not ask for a budget: past a spent
// deadline stepBudget logs that exports were lost, after "shutdown complete". On
// an early return it is the only join and must stop and wait.
func TestTheBackstopJoinIsANoOpAfterTheInlineJoin(t *testing.T) {
	var wg sync.WaitGroup
	stops, budgets := 0, 0
	stop := func() { stops++ }
	budget := func() time.Duration { budgets++; return 0 }

	joinOnEarlyReturn(true, stop, &wg, budget)
	if stops != 0 || budgets != 0 {
		t.Fatalf("after the inline join the backstop called stop %d times and asked for a budget %d times, want 0: "+
			"asking stepBudget for a budget past a spent deadline logs the deadline WARN after 'shutdown complete'", stops, budgets)
	}

	joinOnEarlyReturn(false, stop, &wg, budget)
	if stops != 1 || budgets != 1 {
		t.Fatalf("on an early return the backstop called stop %d times and asked for a budget %d times, want 1 each: "+
			"it is the only join before the deferred exporter.Close", stops, budgets)
	}
}
