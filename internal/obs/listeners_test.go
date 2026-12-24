// SPDX-License-Identifier: MIT

package obs

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// listenerStarters are the two diagnostic listeners, each bound to addr.
func listenerStarters(addr string, log *slog.Logger) map[string]func() (func(), error) {
	return map[string]func() (func(), error){
		"metrics": func() (func(), error) { return ServeMetrics(addr, true, log) },
		"pprof":   func() (func(), error) { return ServePprof(addr, log) },
	}
}

// A failed bind is returned, not only logged: with -self-metrics-interval=0 the
// metrics port is the only delivery path for kubescrape_*, so a caller must be able to
// refuse to start.
func TestListenersReturnTheirBindFailure(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	addr := held.Addr().String()

	for name, start := range listenerStarters(addr, slog.New(slog.DiscardHandler)) {
		stop, err := start()
		if err == nil {
			stop()
			t.Fatalf("%s: binding an occupied %s returned no error", name, addr)
		}
		if !strings.Contains(err.Error(), addr) {
			t.Errorf("%s: the bind error %q does not name the address", name, err)
		}
		stop() // the stopper returned beside an error must be safe to call
	}
}

// The bind is synchronous, so the listener serves by the time the call returns. The
// stopper is idempotent because both a defer and an error path may call it.
func TestListenersServeUntilStopped(t *testing.T) {
	for name, path := range map[string]string{"metrics": "/metrics", "pprof": "/debug/pprof/"} {
		t.Run(name, func(t *testing.T) {
			addr := freeLoopbackAddr(t)
			failures := &testsupport.LogRecords{Level: slog.LevelError}
			stop, err := listenerStarters(addr, slog.New(failures))[name]()
			if err != nil {
				t.Fatal(err)
			}
			client := &http.Client{Timeout: 10 * time.Second}
			resp, err := client.Get("http://" + addr + path)
			if err != nil {
				stop()
				t.Fatalf("GET %s right after the call returned: %v", path, err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s = %d, want 200", path, resp.StatusCode)
			}
			client.CloseIdleConnections()

			stop()
			stop() // idempotent (sync.Once)
			if _, err := client.Get("http://" + addr + path); !errors.Is(err, syscall.ECONNREFUSED) {
				t.Errorf("GET %s after stop: err = %v, want connection refused", path, err)
			}
			if logged := failures.Take(); len(logged) != 0 {
				t.Errorf("a normal stop logged a failure: %v", logged)
			}
		})
	}
}

// Repeated because the stop races the background goroutine's start. The log is
// complete once the stopper returns, so it can be checked for a false failure.
func TestListenersStoppedImmediatelyRefuseConnections(t *testing.T) {
	for _, name := range []string{"metrics", "pprof"} {
		t.Run(name, func(t *testing.T) {
			for i := range 100 {
				addr := freeLoopbackAddr(t)
				failures := &testsupport.LogRecords{Level: slog.LevelError}
				stop, err := listenerStarters(addr, slog.New(failures))[name]()
				if err != nil {
					t.Fatal(err)
				}
				stop()
				conn, err := net.Dial("tcp", addr)
				if err == nil {
					_ = conn.Close()
				}
				if !errors.Is(err, syscall.ECONNREFUSED) {
					t.Fatalf("try %d: dial after stop: err = %v, want connection refused", i, err)
				}
				if logged := failures.Take(); len(logged) != 0 {
					t.Fatalf("try %d: a normal stop logged a failure: %v", i, logged)
				}
			}
		})
	}
}

// The handler finishes only once the shutdown has begun, so the request is in progress
// throughout the stop.
func TestStopperLetsRequestsInProgressFinish(t *testing.T) {
	entered, stopping := make(chan struct{}), make(chan struct{})
	srv := newServer(freeLoopbackAddr(t), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-stopping:
		case <-r.Context().Done(): // the stop cut the connection
		}
	}))
	srv.RegisterOnShutdown(func() { close(stopping) })
	stop, err := serve(srv, "test", "/", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-entered
		stop()
	}()

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get("http://" + srv.Addr)
	if err != nil {
		t.Fatalf("the request in progress did not finish: %v", err)
	}
	_ = resp.Body.Close()
	stop() // waits for the one above
}

// freeLoopbackAddr returns a loopback address that was free a moment ago: the
// listeners take an address, and a :0 bind would hide the port they got. The host is
// random so that another process is unlikely to take the port. Where only 127.0.0.1 is
// configured, as on macOS, that is more likely.
func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	octet := func() int { return 1 + rand.IntN(254) }
	ln, err := net.Listen("tcp", fmt.Sprintf("127.%d.%d.%d:0", octet(), octet(), octet()))
	if err != nil {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}
