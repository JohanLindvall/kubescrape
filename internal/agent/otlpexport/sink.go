// SPDX-License-Identifier: MIT

package otlpexport

// One signal's spool: enqueue, and the drain loop that reserves, sends and commits.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/JohanLindvall/diskqueue"
	"github.com/JohanLindvall/haste/xxh3"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// sink is one signal's queue plus the marshal and send functions for its pdata type.
type sink[T any] struct {
	buf       *Buffer
	marshal   func(T) ([]byte, error)
	unmarshal func([]byte) (T, error)
	// count reports how many records (log records, data points, spans) a payload
	// carries, for the drop counters.
	count func(T) int
	send  func(context.Context, T) error
	// sendRaw sends the reserved bytes verbatim (see rawsend.go); nil when the inner
	// exporter cannot promise that. A payload over maxSendBytes must be split and so is
	// decoded first (<= 0 = splitting disabled).
	sendRaw      func(context.Context, []byte) error
	maxSendBytes int
	backoff      time.Duration
	cur          time.Duration // current backoff, persisted across trySend cycles of a failing head
	log          *slog.Logger
	kind         string
	// delivered counts batches exported; stuck tracks each stuck payload by content
	// hash. Together they are the poison evidence (see stuckTooLong).
	delivered uint64
	stuck     map[xxh3.Uint128]stuckBatch
	// stuckResponded records whether the latest sendStuck's final error carried a
	// RESPONSE from the collector; set by trySend, read by stuckTooLong.
	stuckResponded bool
	// enqueueWarns throttles this spool's repeating conditions, keyed so that one does
	// not suppress another. Shared by producer goroutines; Table is mutexed.
	enqueueWarns *logdedupe.Table
}

// enqueue durably appends one payload to the spool; a refusal is counted,
// warned about (throttled) and returned to the producer.
func (s *sink[T]) enqueue(v T) error {
	data, err := s.marshal(v)
	if err != nil {
		// A payload that cannot serialize must be permanent, or the tailer rewinds and
		// rebuilds the same batch forever.
		obs.BufferEnqueueErrors.WithLabelValues(s.kind).Inc()
		return fmt.Errorf("%w: %w", errUnmarshalable, err)
	}
	err = s.buf.add(data)
	switch {
	case err == nil:
	case errors.Is(err, diskqueue.ErrFull) || errors.Is(err, diskqueue.ErrRecordTooLarge):
		// Back-pressure for the tailer, which rewinds, but a lost batch for producers
		// that cannot re-offer it, so count it.
		obs.BufferFull.WithLabelValues(s.kind).Inc()
		s.warnEnqueue(enqueueWarnFull, err)
	default:
		// A latched I/O error, a closed queue, or an *os.PathError from ENOSPC. Counted
		// separately, because no other buffer metric moves for these.
		obs.BufferEnqueueErrors.WithLabelValues(s.kind).Inc()
		s.warnEnqueue(enqueueWarnBroken, err)
	}
	return err
}

// Refusal classes: throttle keys and the logged `reason`. Kept apart because the fixes
// differ: FULL means the collector is down for longer than the cap covers, BROKEN that
// the node's disk refuses the write.
const (
	enqueueWarnFull   = "full"
	enqueueWarnBroken = "write_failed"
	// drainWarnRequeue shares the table from the drain side.
	drainWarnRequeue = "requeue"
)

// bufferWarnEvery paces warnings about conditions every producer meets on every flush.
const bufferWarnEvery = time.Minute

// allowWarn is the throttle gate. A sink without a table (tests only) always warns.
func (s *sink[T]) allowWarn(reason string) bool {
	if s.enqueueWarns == nil {
		return true
	}
	allow, _ := s.enqueueWarns.Allow(reason)
	return allow
}

// warnEnqueue logs which spool refused, how full it is, and the underlying error.
func (s *sink[T]) warnEnqueue(reason string, err error) {
	if !s.allowWarn(reason) {
		return
	}
	st := s.buf.stats()
	args := []any{"signal", s.kind, "reason", reason, "dir", s.buf.dir,
		"bytes", st.BacklogBytes, "maxBytes", st.MaxBytes, "error", err}
	if reason == enqueueWarnFull {
		s.log.Warn("the disk buffer is refusing new batches: it is at its cap and the collector is not draining it. "+
			"Producers that can rewind (the tailer) back-pressure; every other producer's batch is lost", args...)
		return
	}
	s.log.Error("the disk buffer cannot be written to, so this signal has no durability and batches are being lost. "+
		"Check the buffer directory's free space, its mount and its permissions", args...)
}

// records is count(v), tolerating a sink built without one (tests only).
func (s *sink[T]) records(v T) int {
	if s.count == nil {
		return 0
	}
	return s.count(v)
}

// countDropped counts one dropped batch and the n records it took with it.
func (s *sink[T]) countDropped(n int) {
	obs.BufferDroppedBatches.WithLabelValues(s.kind).Inc()
	if n > 0 {
		obs.BufferDroppedRecords.WithLabelValues(s.kind).Add(float64(n))
	}
}

// bufOf returns the sink's buffer, nil-safe (a signal can be disabled).
func (s *sink[T]) bufOf() *Buffer {
	if s == nil {
		return nil
	}
	return s.buf
}

func (s *sink[T]) drain(ctx context.Context) {
	sendCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(drainSendGrace, abort) })()
	s.drainLoop(ctx, sendCtx, false)
}

// drainSendGrace is how long a send in flight may go on once Run is cancelled. The
// collector may have accepted a send that is aborted, and FinalDrain sends it again.
const drainSendGrace = time.Second

// drainUntilEmpty is drain that returns when the spool runs dry (see FinalDrain).
func (s *sink[T]) drainUntilEmpty(ctx context.Context) { s.drainLoop(ctx, ctx, true) }

// drainLoop takes batches until ctx ends, and sends them on sendCtx.
func (s *sink[T]) drainLoop(ctx, sendCtx context.Context, untilEmpty bool) {
	if s == nil {
		return
	}
	for {
		q, rd := s.buf.handles()
		var (
			data []byte
			ok   bool
			off  int64
			err  error
		)
		if untilEmpty {
			data, ok, off, err = rd.TryReserve()
		} else {
			data, ok, off, err = rd.Reserve(ctx)
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// ErrCorrupt is REPORTED loss: the queue already advanced past the damage,
			// so count it and go on. Anything else leaves the queue where it was.
			lost := errors.Is(err, diskqueue.ErrCorrupt)
			// A read on a handle this process retired is expected, and counting it
			// would look like a failing disk.
			if errors.Is(err, diskqueue.ErrClosed) && s.buf.retired(q) {
				s.log.Debug("disk buffer handle retired under the drain", "signal", s.kind, "error", err)
			} else {
				obs.BufferReadErrors.WithLabelValues(s.kind, strconv.FormatBool(lost)).Inc()
				s.log.Error("disk buffer read failed", "signal", s.kind, "dataLost", lost, "error", err)
			}
			if queueDead(err) {
				s.buf.recover(q)
			}
			if !lost {
				if untilEmpty {
					return // a dead disk must not spin the bounded shutdown pass
				}
				t := time.NewTimer(time.Second)
				select {
				case <-ctx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			}
			continue
		}
		if !ok {
			if untilEmpty {
				return // queue dry: the shutdown pass is done
			}
			continue // blocking Reserve yields !ok only on ctx/close; re-check both
		}
		// The spooled bytes ARE the wire body (see rawsend.go). Decode only on the cold
		// branches, a payload over the send cap and a drop, because the round trip
		// dominates the drain's allocations.
		var (
			v       T
			decoded bool
		)
		decode := func() bool {
			if decoded {
				return true
			}
			dv, derr := s.unmarshal(data)
			if derr != nil {
				s.log.Warn("buffered batch does not decode", "signal", s.kind, "error", derr)
				return false
			}
			v, decoded = dv, true
			return true
		}
		// records is the drop counters' magnitude; an undecodable batch counts 0.
		records := func() int {
			if !decode() {
				return 0
			}
			return s.records(v)
		}
		sendable := s.sendRaw != nil && (s.maxSendBytes <= 0 || len(data) <= s.maxSendBytes)
		if !sendable && !decode() {
			// The record count is in the bytes that failed to decode, so this drop
			// moves the batch counter alone.
			obs.BufferDroppedBatches.WithLabelValues(s.kind).Inc()
			s.log.Warn("dropping corrupt buffered batch", "signal", s.kind)
			s.commit(q, rd, off)
			continue
		}
		send := func(context.Context) error { return s.send(sendCtx, v) }
		if sendable {
			// Copy per batch: data aliases the reader's buffer, which the next queue
			// operation reuses, while a transport can still reference the body after a
			// FAILED attempt returns (net/http's writeLoop, grpc's loopyWriter).
			payload := append([]byte(nil), data...)
			send = func(context.Context) error { return s.sendRaw(sendCtx, payload) }
		}
		// data still aliases the reader's buffer: hash it before any queue operation.
		switch s.trySend(ctx, send, s.accountableLap(data)) {
		case sendOK:
			s.forget(data) // hash before the next queue op
			s.commit(q, rd, off)
			s.delivered++
		case sendCancelled:
			// Nack the reservation so the batch is queued for the next run or the final
			// drain.
			s.buf.rewindQ(q)
			return
		case sendRejected:
			n := records()
			s.log.Error("dropping buffered batch permanently rejected by the collector",
				"signal", s.kind, "records", n)
			s.countDropped(n)
			s.forget(data) // a batch that got stuck and then turned permanent must not leak its entry
			s.commit(q, rd, off)
		case sendStuck:
			// Commits are a cursor, so nothing behind the head can retire first:
			// rewind, and rotate to the back when anything is queued behind it. Requeue
			// is exempt from the queue's caps, because a full queue must not pin a
			// poison head.
			//
			// stuckTooLong must hash before Requeue, which clobbers the buffer data
			// aliases.
			if s.stuckTooLong(data) {
				n := records()
				s.log.Error("dropping buffered batch the collector never accepted",
					"signal", s.kind, "cycles", maxDrainCycles, "bytes", len(data), "records", n)
				s.countDropped(n)
				s.commit(q, rd, off)
				continue
			}
			s.buf.rewindQ(q)
			if s.buf.stats().Backlog > 1 {
				if requeued, rerr := rd.Requeue(); rerr == nil && requeued {
					obs.BufferRequeued.WithLabelValues(s.kind).Inc()
				} else if rerr != nil && queueDead(rerr) {
					s.buf.recover(q)
				}
			}
		}
	}
}

// commit retires one delivered (or dropped) record; on failure the record redelivers
// after a reopen. It takes the queue handle the CALLER observed: re-reading the current
// one would defeat recover's guard and reopen the queue twice.
func (s *sink[T]) commit(q *diskqueue.Queue[[]byte], rd *diskqueue.Reader[[]byte], off int64) {
	if err := rd.Commit(off); err != nil {
		s.log.Warn("disk buffer commit failed; the batch will redeliver", "signal", s.kind, "error", err)
		if queueDead(err) {
			s.buf.recover(q)
		}
	}
}
