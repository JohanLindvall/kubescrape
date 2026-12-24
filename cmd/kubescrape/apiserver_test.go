// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// capturingHandler collects records so a test can assert on their level.
type capturingHandler struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (h *capturingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *capturingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = append(h.recs, r.Clone())
	return nil
}

func (h *capturingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *capturingHandler) WithGroup(string) slog.Handler      { return h }

func (h *capturingHandler) at(level slog.Level) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, r := range h.recs {
		if r.Level == level {
			out = append(out, r.Message)
		}
	}
	return out
}

// attr returns an attribute of the first record at level, or "".
func (h *capturingHandler) attr(level slog.Level, key string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.recs {
		if r.Level != level {
			continue
		}
		var out string
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == key {
				out = a.Value.String()
				return false
			}
			return true
		})
		return out
	}
	return ""
}

func (h *capturingHandler) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recs = nil
}

func newCapturingLogger() (*slog.Logger, *capturingHandler) {
	h := &capturingHandler{}
	return slog.New(h), h
}

func TestAPIServerWatchdogReportsAnOutageAndItsRecovery(t *testing.T) {
	var fail atomic.Bool
	probeErr := errors.New("dial tcp 10.96.0.1:443: connect: connection refused")
	log, h := newCapturingLogger()
	w := newAPIServerWatchdog(func(context.Context) error {
		if fail.Load() {
			return probeErr
		}
		return nil
	}, time.Minute, log)

	ctx := context.Background()

	w.probeOnce(ctx)
	if !w.reachable.Load() || w.failures.Load() != 0 {
		t.Fatalf("after a healthy probe: reachable=%v failures=%d", w.reachable.Load(), w.failures.Load())
	}
	if got := len(h.recs); got != 0 {
		t.Fatalf("healthy probe logged %d records, want silence", got)
	}

	fail.Store(true)
	w.probeOnce(ctx)
	if w.reachable.Load() {
		t.Fatal("gauge still reads reachable after a failed probe")
	}
	if got := w.failures.Load(); got != 1 {
		t.Fatalf("failures = %d, want 1", got)
	}
	warns := h.at(slog.LevelWarn)
	if len(warns) != 1 || !strings.Contains(warns[0], "API server unreachable") {
		t.Fatalf("transition warns = %v, want one 'API server unreachable' line", warns)
	}

	// A persisting outage counts every probe but does not warn for each.
	h.reset()
	w.probeOnce(ctx)
	w.probeOnce(ctx)
	if got := w.failures.Load(); got != 3 {
		t.Fatalf("failures = %d, want 3 (every probe counts)", got)
	}
	if warns := h.at(slog.LevelWarn); len(warns) != 0 {
		t.Fatalf("persisting outage re-warned per probe: %v", warns)
	}

	h.reset()
	fail.Store(false)
	w.probeOnce(ctx)
	if !w.reachable.Load() {
		t.Fatal("gauge still reads unreachable after a successful probe")
	}
	infos := h.at(slog.LevelInfo)
	if len(infos) != 1 || !strings.Contains(infos[0], "reachable again") {
		t.Fatalf("recovery infos = %v, want one 'reachable again' line", infos)
	}

	// The throttle applies to a persisting outage, not to a new one.
	h.reset()
	fail.Store(true)
	w.probeOnce(ctx)
	if warns := h.at(slog.LevelWarn); len(warns) != 1 {
		t.Fatalf("second outage warns = %v, want one line", warns)
	}
}

// The lines print the count beside the outage's duration, so it must count this
// outage only and not the process lifetime.
func TestOutageLogLinesCountOnlyTheCurrentOutage(t *testing.T) {
	var fail atomic.Bool
	log, h := newCapturingLogger()
	w := newAPIServerWatchdog(func(context.Context) error {
		if fail.Load() {
			return errors.New("connection refused")
		}
		return nil
	}, time.Minute, log)
	ctx := context.Background()

	fail.Store(true)
	w.probeOnce(ctx)
	w.probeOnce(ctx)
	w.probeOnce(ctx)
	fail.Store(false)
	w.probeOnce(ctx)

	h.reset()
	fail.Store(true)
	w.probeOnce(ctx)
	if got := h.attr(slog.LevelWarn, "failures"); got != "1" {
		t.Errorf("transition warn failures = %q, want 1 (this outage), not the lifetime total", got)
	}
	w.probeOnce(ctx)
	h.reset()
	fail.Store(false)
	w.probeOnce(ctx)
	if got := h.attr(slog.LevelInfo, "failures"); got != "2" {
		t.Errorf("recovery failures = %q, want 2 (this outage), not the lifetime total", got)
	}

	if got := w.failures.Load(); got != 5 {
		t.Errorf("failures = %d, want 5 across both outages", got)
	}
}

// A shutdown cancels the probe's context and is not an outage.
func TestAPIServerWatchdogIgnoresItsOwnCancellation(t *testing.T) {
	log, h := newCapturingLogger()
	w := newAPIServerWatchdog(func(ctx context.Context) error {
		return ctx.Err()
	}, time.Minute, log)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.probeOnce(ctx)

	if !w.reachable.Load() {
		t.Error("a cancelled probe was reported as an outage")
	}
	if got := w.failures.Load(); got != 0 {
		t.Errorf("failures = %d, want 0 for our own cancellation", got)
	}
	if got := len(h.recs); got != 0 {
		t.Errorf("cancelled probe logged %d records, want silence", got)
	}
}

// Probing only after the first interval would leave an outage at startup
// unreported for that long.
func TestAPIServerWatchdogProbesImmediately(t *testing.T) {
	probed := make(chan struct{}, 1)
	log, _ := newCapturingLogger()
	w := newAPIServerWatchdog(func(context.Context) error {
		select {
		case probed <- struct{}{}:
		default:
		}
		return nil
	}, time.Hour, log)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); w.run(ctx) }()

	select {
	case <-probed:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not probe before the first tick")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return when its context was cancelled")
	}
}

// With the probe disabled the metrics must be absent, since either value would be
// an unchecked claim. Compares before and after, because obs.Registry is global
// and `go test -count=2` keeps the first run's registrations.
func TestAPIServerProbeMetricsArePublishedOnlyWhenItRuns(t *testing.T) {
	const (
		gauge    = "kubescrape_apiserver_reachable"
		failures = "kubescrape_apiserver_probe_failures_total"
	)
	names := func() []string {
		var out []string
		for _, s := range obs.Registry.Dump() {
			out = append(out, s.Name)
		}
		slices.Sort(out)
		return out
	}
	registered := func(name string) bool { return slices.Contains(names(), name) }

	before := names()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // nothing must actually run
	if w := startAPIServerWatchdog(ctx, func(context.Context) error { return nil }, 0, slog.Default()); w != nil {
		t.Fatal("startAPIServerWatchdog returned a watchdog for interval 0")
	}
	if after := names(); !slices.Equal(before, after) {
		t.Fatalf("-apiserver-probe-interval=0 registered %v; an absent family is what says nobody is looking",
			added(before, after))
	}

	if w := startAPIServerWatchdog(ctx, func(context.Context) error { return nil }, time.Hour, slog.Default()); w == nil {
		t.Fatal("startAPIServerWatchdog returned nil for a positive interval")
	}
	if !registered(gauge) || !registered(failures) {
		t.Fatal("a running probe did not publish its metrics")
	}
}

// added lists the names in after but not in before.
func added(before, after []string) []string {
	var out []string
	for _, name := range after {
		if !slices.Contains(before, name) {
			out = append(out, name)
		}
	}
	return out
}
