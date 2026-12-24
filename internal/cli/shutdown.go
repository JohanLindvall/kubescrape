// SPDX-License-Identifier: MIT

package cli

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// ShutdownContext returns a process lifetime for a main: ctx is cancelled by
// the first SIGINT/SIGTERM or by stop, and releaseSignals unregisters the
// handler. A main defers releaseSignals first, so it runs last.
//
// stop must not release the signals: a SIGTERM arriving during the shutdown would
// then kill the process and abort its final exports.
func ShutdownContext() (ctx context.Context, stop, releaseSignals context.CancelFunc) {
	sigCtx, sigStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, stop = context.WithCancel(sigCtx)
	return ctx, stop, sigStop
}

// WaitFor waits for wg with a deadline, reporting whether it finished in time.
//
// For use on a main's way out only: on a timeout it abandons the goroutine blocked
// in wg.Wait, which cannot be cancelled.
func WaitFor(wg *sync.WaitGroup, budget time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	t := time.NewTimer(max(budget, WaitForProbe))
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// WaitForProbe is the floor under WaitFor's budget. With a zero budget the timer
// fires before the waiting goroutine is scheduled, and an already-drained group
// would be reported as a timeout.
const WaitForProbe = 10 * time.Millisecond

// Shutdown is the one deadline a main's whole shutdown sequence shares. Per-step
// budgets can sum past the pod's termination grace, and the kubelet then kills the
// steps that have not run.
//
// Until Begin is called nothing is racing that grace, and every step gets its full
// limit. For one goroutine: the main's.
type Shutdown struct {
	total     time.Duration
	log       *slog.Logger
	start, by time.Time
	blown     bool
}

// NewShutdown returns a sequence that may spend total once it begins.
func NewShutdown(total time.Duration, log *slog.Logger) *Shutdown {
	return &Shutdown{total: total, log: log}
}

// Begin anchors the deadline. Call it before the first wait of the sequence, or
// that wait is spent on top of the total.
func (s *Shutdown) Begin() {
	s.log.Info("shutting down")
	s.start = time.Now()
	s.by = s.start.Add(s.total)
}

func (s *Shutdown) Begun() bool { return !s.by.IsZero() }

// Budget is what one step may spend: limit, clamped to what is left of the
// deadline, never below zero.
//
// The first zero is logged, once, because a step without budget returns instantly
// and looks like a clean shutdown. So do not ask for a budget nothing will spend.
func (s *Shutdown) Budget(limit time.Duration) time.Duration { return s.BudgetBefore(limit, 0) }

// BudgetBefore is Budget for a step that must leave reserve of the deadline to the
// steps after it.
func (s *Shutdown) BudgetBefore(limit, reserve time.Duration) time.Duration {
	if !s.Begun() {
		return limit
	}
	budget := max(0, min(limit, time.Until(s.by)-reserve))
	if budget == 0 && !s.blown {
		s.blown = true
		s.log.Warn("shutdown deadline exceeded; the remaining shutdown steps get no budget and their final exports are lost",
			"budget", s.total)
	}
	return budget
}

// Complete logs how the shutdown fit its budget. Nothing may wait after it. Silent
// when the sequence never began.
func (s *Shutdown) Complete() {
	if !s.Begun() {
		return
	}
	s.log.Info("shutdown complete", "elapsed", time.Since(s.start).Round(time.Millisecond),
		"budget", s.total, "deadlineExceeded", s.blown)
}
