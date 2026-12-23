// SPDX-License-Identifier: MIT

// Package backoff is the restart/retry backoff the agent's long-running consumers
// share: sleep the current delay, double it up to Cap, and reset it when a run stays
// healthy.
//
// selfmeta.Poll's backoff is deliberately separate: it backs off toward a refresh
// interval and has no healthy-run rule.
package backoff

import (
	"context"
	"time"
)

// Cap bounds the delay. It is also ResetIfHealthy's threshold: a run must outlive the
// worst-case wait before it counts as healthy.
const Cap = 30 * time.Second

// B is a doubling backoff. The zero value is unusable; use New.
type B struct {
	initial time.Duration
	next    time.Duration
}

// New returns a backoff starting at initial, clamped to Cap: the cap bounds EVERY wait,
// the first included.
func New(initial time.Duration) *B {
	initial = min(initial, Cap)
	return &B{initial: initial, next: initial}
}

// Delay is what the NEXT Wait will wait. Read it BEFORE calling Wait, which doubles it.
func (b *B) Delay() time.Duration { return b.next }

// Wait waits out the current delay, doubles it up to Cap, and reports whether the wait
// ran to completion: false means ctx ended first.
func (b *B) Wait(ctx context.Context) bool {
	t := time.NewTimer(b.next)
	defer t.Stop()
	b.next = Double(b.next)
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Sleep is Wait for a caller that checks ctx itself.
func (b *B) Sleep(ctx context.Context) { b.Wait(ctx) }

// Double is the one doubling rule: twice d, never past Cap. The disk-buffer drain,
// whose delay is not a B, uses it too.
func Double(d time.Duration) time.Duration { return min(2*d, Cap) }

// Reset returns the delay to its initial value.
func (b *B) Reset() { b.next = b.initial }

// ResetIfHealthy resets when the run that began at started lasted at least Cap. With a
// shorter threshold a consumer that dies quickly would keep resetting and hammer its
// upstream; without the rule a few hiccups would pin every restart at Cap.
func (b *B) ResetIfHealthy(started time.Time) {
	if time.Since(started) >= Cap {
		b.Reset()
	}
}
