// SPDX-License-Identifier: MIT

package cli

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Both binaries cancel the process context before their shutdown is done, and
// SIGTERM must stay handled for the rest of it, or a second one kills the drain. A
// regression kills this test binary.
func TestSIGTERMStaysHandledAfterStop(t *testing.T) {
	ctx, stop, releaseSignals := ShutdownContext()
	defer releaseSignals()
	stop() // what the binaries do before their shutdown is done
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("stop did not cancel the process context")
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	// Time for an unhandled signal to act.
	time.Sleep(100 * time.Millisecond)
}

// A main with its own signal.NotifyContext would lose SIGTERM handling when it
// calls stop.
func TestMainsTakeTheirLifetimeFromShutdownContext(t *testing.T) {
	mains, err := filepath.Glob("../../cmd/*/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(mains) < 2 {
		t.Fatalf("found %d mains under cmd/, want both binaries'; the check would pass vacuously", len(mains))
	}
	for _, path := range mains {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		src := string(b)
		if strings.Contains(src, "signal.NotifyContext(") {
			t.Errorf("%s calls signal.NotifyContext itself: its stop also calls signal.Stop, so a SIGTERM "+
				"during the shutdown that follows kills the process — use cli.ShutdownContext", path)
		}
		if !strings.Contains(src, "cli.ShutdownContext()") {
			t.Errorf("%s does not take its lifetime from cli.ShutdownContext", path)
		}
	}
}

// The budget is the whole limit before Begin, then at most what is left of the
// deadline, and never negative.
func TestShutdownBudgetClampsToTheSharedDeadline(t *testing.T) {
	const limit = 10 * time.Second
	var buf strings.Builder
	s := NewShutdown(time.Hour, slog.New(slog.NewTextHandler(&buf, nil)))
	if got := s.Budget(limit); got != limit {
		t.Errorf("before Begin: budget = %v, want the whole limit %v", got, limit)
	}
	s.Complete()
	if buf.Len() != 0 {
		t.Errorf("a sequence that never began reported on itself:\n%s", buf.String())
	}

	s.Begin()
	if got := s.Budget(limit); got != limit {
		t.Errorf("distant deadline: budget = %v, want the limit %v", got, limit)
	}
	if got := s.BudgetBefore(time.Hour, 20*time.Minute); got <= 39*time.Minute || got > 40*time.Minute {
		t.Errorf("a step that must leave 20m of an hour got %v", got)
	}
	s.by = time.Now().Add(2 * time.Second)
	if got := s.Budget(limit); got <= 0 || got > 2*time.Second {
		t.Errorf("near deadline: budget = %v, want what is left of it (0, 2s]", got)
	}
	if strings.Contains(buf.String(), "deadline exceeded") {
		t.Errorf("warned about a deadline that still had budget:\n%s", buf.String())
	}
	if got := s.BudgetBefore(limit, 3*time.Second); got != 0 {
		t.Errorf("a step got %v of a reserve that is already being used", got)
	}
	s.blown = false
	buf.Reset()
	s.by = time.Now().Add(-time.Second)
	for range 3 {
		if got := s.Budget(limit); got != 0 {
			t.Errorf("spent deadline: budget = %v, want 0", got)
		}
	}
	s.Complete()
	out := buf.String()
	if n := strings.Count(out, "shutdown deadline exceeded"); n != 1 {
		t.Errorf("the blown deadline was reported %d times over 3 steps, want once:\n%s", n, out)
	}
	if !strings.Contains(out, "deadlineExceeded=true") {
		t.Errorf("the summary does not say the deadline was blown:\n%s", out)
	}
}
