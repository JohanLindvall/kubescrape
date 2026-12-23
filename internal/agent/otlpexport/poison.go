// SPDX-License-Identifier: MIT

package otlpexport

// The drain's poison-payload machinery: how a batch the collector keeps refusing, while
// it accepts OTHER batches, is told apart from an outage.

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/JohanLindvall/haste/xxh3"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
)

type stuckBatch struct {
	cycles        int
	lastDelivered uint64 // s.delivered at this payload's previous failed cycle
}

// progressed reports whether the collector delivered some OTHER batch since this
// payload's previous failed cycle. Shared by stuckTooLong and accountableLap: were they
// to differ, trySend would shorten laps that spend no budget.
func (b stuckBatch) progressed(delivered uint64) bool { return delivered > b.lastDelivered }

// maxDrainCycles bounds how many drain cycles a batch may fail, while the collector
// accepts OTHER batches, before it is dropped. Without it a rejection classified
// transient that is permanent for this payload (such as an over-limit message,
// ResourceExhausted) circles the queue forever.
const maxDrainCycles = 3

// maxStuckTracked bounds the stuck map during a long outage, when every queued batch
// fails.
const maxStuckTracked = 4096

// stuckTooLong records another failed drain cycle for this payload and reports whether
// to give up on it. Only laps in which the collector is proven alive count; in an
// outage a batch is retried indefinitely rather than lost.
//
// The count is not persisted, so a restart re-offers the batch.
//
// The key is 128 bits because a collision destroys good data: two payloads sharing a
// slot pool their failure counts, and no stored payload is compared on a hit.
func (s *sink[T]) stuckTooLong(data []byte) bool {
	h := xxh3.Sum128(data)
	if s.stuck == nil {
		s.stuck = make(map[xxh3.Uint128]stuckBatch)
	}
	st, seen := s.stuck[h]
	if !seen && len(s.stuck) >= maxStuckTracked {
		// Evict the entry with the OLDEST evidence rather than refuse to track: entries
		// leak when a payload leaves the queue another way (an ErrCorrupt skip, a
		// recovery truncation), and a full map that refuses would disarm poison
		// detection. The victim's budget resets, which only delays a drop.
		var evict xxh3.Uint128
		var evictAt uint64
		first := true
		for k, v := range s.stuck {
			if first || v.lastDelivered < evictAt {
				evict, evictAt, first = k, v.lastDelivered, false
			}
		}
		delete(s.stuck, evict)
	}
	// The evidence must be re-established every lap, against the delivery count at this
	// payload's own previous failure. Latching it, or counting deliveries banked before
	// this batch got stuck, would spend the budget during plain back-pressure and drop
	// good data.
	progressed := seen && st.progressed(s.delivered)
	// A lap counts only when the collector also RESPONDED to this send: a transport
	// failure is not a rejection.
	if progressed && s.stuckResponded {
		st.cycles++
	}
	st.lastDelivered = s.delivered
	s.stuck[h] = st
	if st.cycles < maxDrainCycles {
		return false
	}
	delete(s.stuck, h)
	return true
}

// respondedError reports whether err carries a REJECTION from the collector, as opposed
// to a transport failure or a status OTLP defines as retryable: an outage or a throttle
// must never count toward the poison budget.
//
// Known asymmetry: gRPC Internal counts while HTTP 500 does not (5xx is OTLP/HTTP's
// retryable class). Change both arms together.
func respondedError(err error) bool {
	if he, ok := errors.AsType[*HTTPStatusError](err); ok {
		// Retryable per OTLP: back-pressure, not a rejection of this payload.
		switch {
		case he.Code == http.StatusRequestTimeout, // 408
			he.Code == http.StatusTooManyRequests, // 429
			he.Code >= 500:                        // 502/503/504 and friends
			return false
		}
		return true
	}
	if st, ok := status.FromError(err); ok {
		// A BARE ResourceExhausted (grpc-go's over-limit refusal of THIS message) is
		// not retryable, and is the poison this budget exists for.
		return !RetryableStatus(st)
	}
	return false
}

// forget drops a payload's stuck-tracking once it is committed. It runs on EVERY
// committed batch, so it tests emptiness, not nil: the map is never set back to nil,
// and a nil test would hash every later payload.
func (s *sink[T]) forget(data []byte) {
	if len(s.stuck) == 0 {
		return
	}
	delete(s.stuck, xxh3.Sum128(data))
}

type sendResult int

const (
	sendOK sendResult = iota
	sendCancelled
	sendRejected
	sendStuck
)

// stuckAfterAttempts is how many transient failures trySend tolerates before reporting
// the batch stuck.
const stuckAfterAttempts = 5

// accountableLap reports whether a failure of THIS payload now would count toward its
// poison budget. It is the predicate stuckTooLong applies after the send, so only laps
// the drop rule is already spending are cut short, and a first sighting always gets its
// full stuckAfterAttempts.
//
// The evidence must be about the PAYLOAD, not "the collector delivered something":
// respondedError is true for a rotating token's 401 and a rollout's 404, and such a
// gate would cut the retry depth of good data in exactly those events.
//
// Each short lap must be earned by a fresh delivery of something else, so a queue with
// one record left falls back to the backed-off cycle instead of spinning.
func (s *sink[T]) accountableLap(data []byte) bool {
	if len(s.stuck) == 0 {
		return false
	}
	st, seen := s.stuck[xxh3.Sum128(data)]
	return seen && st.progressed(s.delivered)
}

// trySend retries with backoff until the exporter accepts the batch, the error is a
// permanent rejection, the attempt budget is spent, or ctx is cancelled. accountable
// (accountableLap) shortens the cycle to ONE attempt.
//
// Deliberately not Retry: the backoff must persist across queue cycles, and giving up is
// the poison tracker's decision (stuckTooLong), not an attempt count's.
func (s *sink[T]) trySend(ctx context.Context, send func(context.Context) error, accountable bool) sendResult {
	// The backoff persists across cycles (s.cur) so a long outage reaches the cap;
	// success resets it. The floor is clamped too: an -otlp-retry-backoff above the cap
	// would otherwise wait longer than the cap each cycle.
	if floor := min(s.backoff, backoff.Cap); s.cur < floor {
		s.cur = floor
	}
	for attempt := 1; ; attempt++ {
		err := send(ctx)
		if err == nil {
			s.cur = 0
			return sendOK
		}
		if IsPermanent(err) {
			s.cur = 0 // the connection works; don't penalize the next batch
			s.log.Warn("buffered export permanently rejected", "signal", s.kind, "error", err)
			return sendRejected
		}
		responded := respondedError(err)
		// A payload already spending its poison budget gets ONE attempt: nothing behind
		// the queue head drains while it is held, so a full backed-off cycle per lap
		// would let one uncollectable batch stall the whole node's signal for minutes.
		if attempt >= stuckAfterAttempts || (accountable && responded) {
			s.stuckResponded = responded
			// Throttled: an outage produces one of these per cycle. The client's health
			// report (report.go) covers the destination; this line covers the spool.
			if s.allowWarn(drainWarnRequeue) {
				s.log.Warn("a buffered batch has failed a whole drain cycle and is going back to the queue; "+
					"the spool keeps growing until the collector accepts it",
					"signal", s.kind, "error", err, "attempts", attempt)
			}
			return sendStuck
		}
		// Debug, not Warn: this is one ATTEMPT inside a cycle, and the cycle is
		// reported above.
		s.log.Debug("buffered export failed, retrying", "signal", s.kind, "error", err, "backoff", s.cur)
		// Not a backoff.B: this delay persists across cycles and resets to zero on
		// success.
		t := time.NewTimer(s.cur)
		select {
		case <-ctx.Done():
			t.Stop()
			return sendCancelled
		case <-t.C:
		}
		s.cur = backoff.Double(s.cur)
	}
}
