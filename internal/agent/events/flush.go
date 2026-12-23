// SPDX-License-Identifier: MIT

package events

import (
	"context"
	"fmt"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const flushWarnEvery = time.Minute

// flushDue paces the count trigger after a failure: the retained batch stays at flushAt, so
// every arriving event would attempt an export.
func (r *Reader) flushDue() bool {
	return r.flushFailedAt.IsZero() || r.now().Sub(r.flushFailedAt) >= r.cfg.FlushInterval
}

// flushIfFull is the count trigger, shared by the watch and the backlog walk.
func (r *Reader) flushIfFull(ctx context.Context) {
	if len(r.batch) >= r.flushAt() && r.flushDue() {
		r.tryFlush(ctx)
	}
}

// tryFlush exports the batch and reports whether it landed or was permanently rejected.
//
// A transient failure must not end the stream. The retained batch would fail it again for
// every event, the resume point would fall out of the API server's watch window, and a cold
// reader would then discard the gap. retainCap bounds the batch meanwhile.
func (r *Reader) tryFlush(ctx context.Context) bool {
	if err := r.flush(ctx); err != nil {
		now := r.now()
		r.flushFailedAt = now
		if _, loud := r.exportOutage.Fail(now, flushWarnEvery); loud {
			msg := "event export failed; the watch stays open and the batch is retained"
			if r.flushTicker == nil {
				// Still in the backlog walk, which waits at the cap instead of shedding
				// (replayItem).
				msg = "event export failed during the backlog replay; the batch is retained and the walk pauses at the retained-batch cap until an export lands, so nothing is shed"
			}
			r.log.Warn(msg, "error", err, "buffered", len(r.batch), "cap", r.retainCap())
		}
		return false
	}
	if r.flushTicker != nil {
		r.flushTicker.Reset(r.cfg.FlushInterval)
	}
	// After every flush, not only on a tick: under load the reset above keeps the ticker
	// from ever firing. persist limits its own rate.
	r.persist(ctx, false)
	r.flushFailedAt = time.Time{}
	if failures, lasted, ok := r.exportOutage.Recover(r.now()); ok {
		r.log.Info("event export recovered", "buffered", len(r.batch),
			"failures", failures, "outage", lasted)
		r.overflowWarned = false
	}
	return true
}

// flush exports the batch; the position advances only after the collector
// acknowledges it.
func (r *Reader) flush(ctx context.Context) error {
	if len(r.batch) == 0 {
		return nil
	}
	// Rendered once per batch, not per attempt: converting again would count the log
	// metrics again.
	ld := r.pending.Render(r.convert)
	// The maximum over the entries, because a relist delivers them in store order and the
	// last revision may be a lower one. Only over the rendered prefix, because the entries
	// past it are not exported yet.
	covered := min(r.rendered, len(r.batch))
	var high Position
	for _, e := range r.batch[:covered] {
		if newerRV(e.rv, high.ResourceVersion) {
			high.ResourceVersion = e.rv
		}
		if e.ts.After(high.Watermark) {
			high.Watermark = e.ts
		}
	}
	count := ld.LogRecordCount()
	if count > 0 {
		// Reoffer, because a failed export sends this same rendering again
		// (route/reoffer.go).
		if err := r.cfg.Exporter.ExportLogs(route.Reoffer(ctx), ld); err != nil {
			// The exported count: the rules may have dropped some of the batch.
			if !logchain.SettlePermanent(err, r.log, "event batch", count,
				logchain.SettleCounters{Batches: obs.EventsDropped, Records: obs.EventsDroppedRecords},
				"events", len(r.batch)) {
				// Not kubescrape_log_export_failures_total: that counts the tailer's
				// rewound files.
				obs.EventsExportFailures.Inc()
				return fmt.Errorf("exporting events: %w", err)
			}
		} else {
			obs.EventsExported.Add(float64(count))
		}
	}
	r.settle(high, covered)
	return nil
}

// settle advances the position to high, which the payload reached, and drops the first
// covered entries. Entries past them are not exported yet and are kept.
func (r *Reader) settle(high Position, covered int) {
	covered = min(covered, len(r.batch))
	emptied := covered == len(r.batch)
	r.forgetObserved(r.batch[:covered])
	// Clear the vacated slots, so that settled entries are not pinned.
	n := copy(r.batch, r.batch[covered:])
	clear(r.batch[n:])
	r.batch = r.batch[:n]
	r.dropRendering()
	// The memo is per batch; the entries that remain hold their own resources.
	clear(r.resCache)
	r.replayOwed -= min(covered, r.replayOwed)
	r.maybeSecureReplay()
	// An unsecured replay holds the position (replaySecured).
	unsecured := !r.replaySecured
	if !unsecured && high.ResourceVersion != "" && newerRV(high.ResourceVersion, r.committed.ResourceVersion) {
		r.committed.ResourceVersion = high.ResourceVersion
	}
	// A bookmark covers everything the stream delivered before it, so it applies only when
	// this flush emptied the batch: otherwise the position would pass the unexported tail.
	// Applying it secures a replay, so unsecured is computed again.
	if r.pendingRV != "" && emptied {
		r.applyPendingBookmark()
	}
	unsecured = !r.replaySecured
	// Clamp to the wall clock: a reporter with a fast clock would otherwise set a watermark
	// in the future, and a replay would drop everything until real time caught up.
	// secureReplay commits the held one as it is, so clamp that too.
	mark := &r.committed.Watermark
	if unsecured {
		mark = &r.heldWatermark
	}
	if high.Watermark.After(*mark) {
		if now := r.now(); high.Watermark.After(now) {
			high.Watermark = now
		}
		if high.Watermark.After(*mark) {
			*mark = high.Watermark
		}
	}
	if r.committed.ResourceVersion != "" {
		// A restart resumes from this position instead of listing the backlog again.
		r.relist = false
	}
}

// dropRendering discards the rendering together with the count of entries it covers: with
// only one of them gone, settle would retire entries that no payload carried.
func (r *Reader) dropRendering() {
	r.pending.Discard()
	r.rendered = 0
}

// applyPendingBookmark commits the pending bookmark, once the caller knows that everything
// before it is exported.
//
// The position must only move forward: a bookmark seen before the last entries of a flush
// is older than what that flush committed. It is cleared, so that it cannot secure a later
// replay. It also proves the backlog delivered, so it secures the current one.
func (r *Reader) applyPendingBookmark() {
	if newerRV(r.pendingRV, r.committed.ResourceVersion) {
		r.committed.ResourceVersion = r.pendingRV
	}
	r.pendingRV = ""
	r.relist = false
	r.secureReplay()
}

// maxRetained bounds the batch during a collector outage, when nothing settles. At up to ~2
// KB per entry it is ~16 MB of the singleton's 256Mi limit. Loss past it is bounded and
// counted (obs.EventsOverflowDropped); running out of memory would lose the whole batch and
// stop the co-located pipelines.
const maxRetained = 8192

// maxRetainedCeiling keeps the 2*BatchSize floor from lifting the cap without bound,
// because -events-batch-size has no limit of its own.
const maxRetainedCeiling = 2 * maxRetained

// retainCap is maxRetained, floored above BatchSize so that the count trigger stays
// reachable.
func (r *Reader) retainCap() int {
	return min(max(maxRetained, 2*r.cfg.BatchSize), maxRetainedCeiling)
}

// flushAt is the batch length that triggers an export. It is clamped to the retention cap,
// which the batch cannot grow past: an unreachable trigger would leave the watch path
// shedding between ticks, and the backlog walk services no ticker.
func (r *Reader) flushAt() int {
	return min(r.cfg.BatchSize, r.retainCap())
}

// shedChunk is how many entries one shed drops. A shed moves the whole tail, so dropping
// one at a time would cost O(batch) for every event at the cap.
const shedChunk = maxRetained / 64

// shedOldest drops the oldest entries that the pending payload does not cover: dropping
// inside the rendered prefix would make settle retire entries that were never sent. When
// everything is rendered, the rendering is discarded first; the observed set keeps the
// survivors from being counted twice.
func (r *Reader) shedOldest() {
	if r.rendered >= len(r.batch) {
		r.dropRendering()
	}
	i := r.rendered
	n := min(shedChunk, len(r.batch)-i)
	if n <= 0 {
		return
	}
	// Nothing else would ever retire their keys.
	r.forgetObserved(r.batch[i : i+n])
	copy(r.batch[i:], r.batch[i+n:])
	clear(r.batch[len(r.batch)-n:])
	r.batch = r.batch[:len(r.batch)-n]
	// Shed replay entries are no longer owed: no export will carry them, so holding the
	// position for them would hold it forever. The walk itself never sheds (replayItem).
	if r.replayOwed > i {
		r.replayOwed -= min(i+n, r.replayOwed) - i
	}
	obs.EventsOverflowDropped.Add(float64(n))
	if !r.overflowWarned {
		r.overflowWarned = true
		r.log.Warn("event batch at capacity with nothing committing; dropping the oldest unexported events, which the watch will not re-deliver",
			"cap", r.retainCap(), "dropped", n, "perShed", shedChunk)
	}
}
