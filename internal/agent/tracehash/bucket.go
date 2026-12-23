// SPDX-License-Identifier: MIT

package tracehash

import (
	"sync"
	"time"
)

// Bucket is the spans/second token bucket behind both samplers' rate caps. The
// admission semantics are separate methods, not a mode flag, so a call site
// cannot silently pick the wrong one. Safe for concurrent use.
type Bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewBucket builds a bucket that starts full. The burst is floored at one token:
// with a fractional rate as the burst, no whole token could ever accrue and
// every span would be dropped.
func NewBucket(rate float64) *Bucket {
	burst := max(1, rate)
	return &Bucket{rate: rate, burst: burst, tokens: burst}
}

// refillLocked banks the tokens accrued since the last operation. last must only
// move forward: concurrent callers read the clock outside the mutex, so now can
// arrive out of order, and rewinding would bill an interval twice.
func (b *Bucket) refillLocked(now time.Time) {
	b.tokens = b.accruedLocked(now)
	if now.After(b.last) {
		b.last = now
	}
}

// accruedLocked is the token count the bucket would hold at now, changing
// nothing. An out-of-order now counts as zero elapsed; billing it would debit
// tokens.
func (b *Bucket) accruedLocked(now time.Time) float64 {
	if b.last.IsZero() {
		return b.tokens
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		return min(b.burst, b.tokens+b.rate*elapsed.Seconds())
	}
	return b.tokens
}

// admitsLocked is the admission test AdmitDebt and Peek must share.
func (b *Bucket) admitsLocked(tokens, n float64) bool {
	return tokens >= min(n, b.burst)
}

// TakeExact takes n tokens if the bucket holds them all, and reports whether it
// did. A partial take would make tracesample's per-span fallback bill the same
// spans twice.
func (b *Bucket) TakeExact(n float64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now)
	if b.tokens < n {
		return false
	}
	b.tokens -= n
	return true
}

// AdmitDebt admits n if min(n, burst) tokens are present, and charges the full n.
// Requiring n would shut out every trace larger than the burst for good; the debt
// is refilled before anything else is admitted, so the long-run rate holds.
func (b *Bucket) AdmitDebt(n float64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now)
	if !b.admitsLocked(b.tokens, n) {
		return false
	}
	b.tokens -= n
	return true
}

// Peek answers AdmitDebt's question without changing any state, not even banking
// the refill, for re-deciding a trace that already paid (tailsample's
// Trace.Charged).
func (b *Bucket) Peek(n float64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.admitsLocked(b.accruedLocked(now), n)
}
