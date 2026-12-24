// SPDX-License-Identifier: MIT

package cli

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// The pending gates are logged as `gates`, the first warning comes at the grace
// and repeats are throttled, and readiness is reported once the last gate clears.
func TestWatchGatesWarnsUnderGatesThenReportsReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var clear atomic.Bool
		var buf testsupport.LogBuffer
		w := GateWatch{
			Pending: func() []string {
				if clear.Load() {
					return nil
				}
				return []string{"pods", "services"}
			},
			Poll: time.Millisecond, Grace: 10 * time.Millisecond, ReWarn: time.Second,
			NotReady: "not ready", Note: "check RBAC", ShuttingDown: "shutting down",
		}
		type result struct {
			ready  bool
			waited time.Duration
		}
		done := make(chan result, 1)
		go func() {
			ready, waited := WatchGates(context.Background(), slog.New(NewLogfmtHandler(&buf, slog.LevelInfo)), w)
			done <- result{ready, waited}
		}()
		// warnings counts them once the polls due after d have run.
		warnings := func(d time.Duration) int {
			time.Sleep(d)
			synctest.Wait()
			return strings.Count(buf.String(), "not ready")
		}
		if n := warnings(w.Grace - w.Poll); n != 0 {
			t.Errorf("warned %d times before the grace", n)
		}
		if n := warnings(w.Poll); n != 1 {
			t.Errorf("warned %d times at the grace, want 1", n)
		}
		// More polls pass, and ReWarn must hold back every one of them.
		if n := warnings(w.ReWarn - w.Poll); n != 1 {
			t.Errorf("warned %d times inside one ReWarn window, want 1", n)
		}
		clear.Store(true)
		r := <-done
		if want := w.Grace + w.ReWarn; !r.ready || r.waited != want {
			t.Errorf("WatchGates = (%v, %v), want ready after %v", r.ready, r.waited, want)
		}
		out := buf.String()
		for _, want := range []string{"level=WARN", "gates=pods,services", "elapsed=", `note="check RBAC"`} {
			if !strings.Contains(out, want) {
				t.Errorf("the warning lacks %q:\n%s", want, out)
			}
		}
	})
}

// A shutdown with gates pending says so once; one with none pending says nothing.
func TestWatchGatesReportsAShutdownBeforeReady(t *testing.T) {
	for _, pending := range [][]string{{"metadata-service"}, nil} {
		var buf testsupport.LogBuffer
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ready, _ := WatchGates(ctx, slog.New(NewLogfmtHandler(&buf, slog.LevelInfo)), GateWatch{
			Pending: func() []string { return pending },
			Poll:    time.Hour, Grace: time.Hour, ReWarn: time.Hour,
			NotReady: "not ready", ShuttingDown: "shutting down before becoming ready",
		})
		if ready {
			t.Errorf("pending=%v: a cancelled watch reported ready", pending)
		}
		said := strings.Contains(buf.String(), `msg="shutting down before becoming ready" gates=metadata-service`)
		if said != (pending != nil) {
			t.Errorf("pending=%v: shutdown line present=%v:\n%s", pending, said, buf.String())
		}
	}
}
