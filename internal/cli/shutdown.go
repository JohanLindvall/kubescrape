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
// handler. A main defers releaseSignals FIRST, so it runs LAST — after the
// budgeted shutdown it exists to protect.
//
// Two functions because they are two decisions. stop used to BE
// signal.NotifyContext's stop, and that one also calls signal.Stop: every path
// that cancelled the process context before its shutdown was done — the
// agent's fatal pipeline failure, the metadata service's normal path, which
// cancels ctx to join its exporting goroutines before the final export — put
// SIGTERM back on Go's default action, so a SIGTERM landing during that
// shutdown (a liveness kill, a rollout) killed the process on the spot: final
// exports and drains aborted, exit status 143 instead of the process's own.
// Cancelling is now a plain context cancel; the signal stays handled (a second
// one is absorbed) until the main returns, and the kubelet's SIGKILL at the end
// of the grace period remains the hard bound.
func ShutdownContext() (ctx context.Context, stop, releaseSignals context.CancelFunc) {
	sigCtx, sigStop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, stop = context.WithCancel(sigCtx)
	return ctx, stop, sigStop
}

// WaitFor waits for wg with a deadline, reporting whether it finished in time.
// Both mains join their goroutine groups through it on the way out.
//
// TERMINAL PATHS ONLY. On the timeout arm it ABANDONS the goroutine blocked in
// wg.Wait — there is no way to cancel a WaitGroup — so a caller that reaches
// this while something is genuinely stuck leaks one goroutine until the process
// exits. Every caller is on a main's way out, where that is milliseconds;
// anything else wants a context-scoped wait instead of this.
//
// The TIMER is stopped on return. That is tidiness, not a leak fix: since Go
// 1.23 an unreferenced timer is garbage-collected, so time.After would be
// equally correct here — unlike the goroutine, which nothing can reclaim.
//
// A NON-POSITIVE budget is answered, never assumed (WaitForProbe): a shutdown
// that has spent its shared deadline asks with a budget of 0, and a zero timer
// is ready before the goroutine observing the WaitGroup has been scheduled, so
// an ALREADY-DRAINED group reported a timeout that had not happened — on
// exactly the shutdown whose log is read to find out what went wrong, where a
// "did not stop" warning then accused goroutines that had stopped.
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

// WaitForProbe is the floor under WaitFor's budget. It is a SCHEDULING grace,
// not a wait: it exists only so that a spent budget still gets an honest answer,
// and it cannot delay a shutdown that has budget left.
const WaitForProbe = 10 * time.Millisecond

// Shutdown is the ONE DEADLINE a main's whole shutdown sequence shares, rather
// than a fixed budget per step. Summed literals could exceed the pod's
// termination grace — each step is individually reasonable and the total is
// not — after which the kubelet SIGKILLs mid-drain and the steps that had not
// run yet lose their data anyway. Sharing a deadline means a slow step spends
// the budget the later ones would have had, and nothing overruns.
//
// Until Begin is called nothing is racing a termination grace (an early return,
// a listener that failed), and every step gets its full limit. For one
// goroutine: the main's.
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

// Begin anchors the deadline. Call it before the FIRST wait of the sequence,
// the producers' join included: anchored after, that join is spent on top of the
// total instead of out of it.
func (s *Shutdown) Begin() {
	s.log.Info("shutting down")
	s.start = time.Now()
	s.by = s.start.Add(s.total)
}

// Begun reports whether Begin was called.
func (s *Shutdown) Begun() bool { return !s.by.IsZero() }

// Budget is what one wait or step may spend: limit, clamped to what is left of
// the deadline, and never below zero — a negative budget is not a wait but a
// number in a log line that reads as one.
//
// A step reached with nothing left does not fail loudly: it gets a dead context
// and returns instantly, so a blown deadline is otherwise indistinguishable from
// a fast, clean shutdown while the final exports it cost are gone. Hence the
// line, once: what is lost after the first zero is every step after it, and the
// operator needs the fact, not a copy per step. So do not ask for a budget
// nothing will spend.
func (s *Shutdown) Budget(limit time.Duration) time.Duration {
	if !s.Begun() {
		return limit
	}
	budget := max(0, min(limit, time.Until(s.by)))
	if budget == 0 && !s.blown {
		s.blown = true
		s.log.Warn("shutdown deadline exceeded; the remaining shutdown steps get no budget and their final exports are lost",
			"budget", s.total)
	}
	return budget
}

// Complete logs how the shutdown FIT: an operator sizing
// terminationGracePeriodSeconds, or reading a pod that was SIGKILLed, needs the
// elapsed time against the budget, and Budget's warning fires only once it has
// already been blown. Nothing may wait after it. Silent when the sequence never
// began.
func (s *Shutdown) Complete() {
	if !s.Begun() {
		return
	}
	s.log.Info("shutdown complete", "elapsed", time.Since(s.start).Round(time.Millisecond),
		"budget", s.total, "deadlineExceeded", s.blown)
}
