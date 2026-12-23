// SPDX-License-Identifier: MIT

package tailer

// Vanished files: draining what the unlinked inode still holds, and releasing
// it once its offsets commit or its drain has stalled for good.

import (
	"context"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// goneDrain is one vanished file drained this sweep, with the progress before
// the drain for chargeGoneStall.
type goneDrain struct {
	path            string
	f               *file
	gen             int
	committedBefore int64
}

// settleGone exports what this sweep's gone drains read and releases each file
// that has settled or stalled for good.
//
// One flush for all files, never one per file: during a collector outage each
// flush blocks the only sweep goroutine for a full retry cycle.
func (t *Tailer) settleGone(ctx context.Context) {
	if len(t.goneDrains) == 0 {
		return
	}
	t.flush(ctx)
	for _, g := range t.goneDrains {
		if t.settledGone(g.f) || t.chargeGoneStall(g.f, g.gen, g.committedBefore) {
			t.countNeverOpened(g.f)
			t.release(g.f)
			delete(t.files, g.path)
		}
	}
	clear(t.goneDrains)
	t.goneDrains = t.goneDrains[:0]
}

// countNeverOpened counts a file deleted before its first open as lost, though
// it may have been empty. drainGone has counted unresolved files, and a file
// without an inode is a quarantined non-gzip file.
//
// Called on release, so it counts once and never for a path that came back.
func (t *Tailer) countNeverOpened(f *file) {
	if f.opened || !f.resolved || f.excluded || f.inode == 0 {
		return
	}
	obs.LogPrefixLost.Inc()
	t.log.Warn("log file deleted before it was opened; its content is lost",
		"path", f.path, "inode", f.inode, "committed", f.committed)
}

// drainGone reads what the vanished file still holds into the batch. The fd
// stays open until the offsets commit: it is the only handle to the inode, and
// a failed export must re-read from it.
func (t *Tailer) drainGone(ctx context.Context, f *file) {
	// Per cycle: an error from an earlier drain must not charge this one.
	f.drainErred = false
	// Within goneGrace the path may come back and resurrect the file with its
	// pipeline intact. goneDrained is unset, so nothing settles.
	now := time.Now()
	if f.goneSince.IsZero() {
		f.goneSince = now
	}
	if !t.stopping && now.Sub(f.goneSince) < t.goneGrace {
		return
	}
	if !f.resolved {
		// Nothing was read, and a gone file never resolves: the content is
		// lost. Counted once, although drainGone runs every sweep until
		// release.
		f.goneDrained = true
		if f.unresolvedLost {
			return
		}
		f.unresolvedLost = true
		obs.LogUnresolvedLost.Inc()
		t.log.Warn("file deleted before its metadata resolved; content lost",
			"path", f.path, "id", f.containerID)
		// Restored segments can no longer be attributed, and settledGone would
		// wait for them forever.
		for len(f.segments) > 0 {
			obs.LogPrefixLost.Inc()
			f.retire(f.segments[0])
		}
		return
	}
	if f.excluded {
		// Feeding restored segments would ship the backlog the exclusion
		// refuses. Not counted as a loss: it is the workload's choice.
		t.dropExcludedBacklog(f)
		f.goneDrained = true
		return
	}
	// Segments are older than the inode's remainder, so they go first. readFile
	// no longer runs for this file, and release would close them.
	t.feedSegments(ctx, f)
	if len(f.segments) > 0 && !f.segmentsFed {
		// Draining now would feed newer lines ahead of the segments' remainder.
		// The next sweep retries.
		return
	}
	var drained bool
	if f.compressed {
		drained = t.drainArchive(ctx, f)
	} else {
		drained = t.drainFile(ctx, f)
	}
	if !drained {
		// goneEnd must not be stamped from a boundary short of the inode's end,
		// or the file would settle with its remainder unread
		// (TestGoneFileMidDrainExportFailureDoesNotSettle). pending is not fed
		// either: the rest of its line is still to come. The next sweep
		// continues.
		return
	}
	t.feedRemaining(ctx, f)
	// The fed boundary, not readPos: bytes never fed never commit, and would
	// pin the file forever. max, because a failed export rewinds and must not
	// lower the end.
	f.goneEnd = max(f.goneEnd, f.fedEnd())
	f.goneDrained = true
}

// feedRemaining feeds what is left in pending of content that can no longer
// grow, its unterminated final line included, and drains the pipeline.
func (t *Tailer) feedRemaining(ctx context.Context, f *file) {
	if len(f.pending) > 0 {
		// A rate-limit pause may have left whole lines here.
		t.consume(ctx, f, true)
	}
	// What is left is one unterminated line, now known to be whole. It ends at
	// the real EOF: counting a terminator would put its offset past the file's
	// end, which later reads as a truncation.
	switch {
	case f.discarding:
		// The end of an oversized dropped line is not a record. skipEnd lets
		// the commit frontier cross it.
		f.discarding = false
		f.skipEnd = f.readPos
	case len(f.pending) > 0:
		t.feedLine(ctx, f, string(f.pending), f.lineStart, f.readPos, time.Now())
	}
	f.pending = f.pending[:0]
	f.lineStart = f.readPos
	t.stopPipeline(ctx, f)
}

// chargeGoneStall reports whether to give up on a vanished file whose drain
// keeps failing. If the readable end regresses for good (a failing disk, a
// corrupt archive prefix), commits can never reach goneEnd, and the fd and
// checkpoint entry would be pinned forever.
//
// Only a cycle that ended in a read error without commit progress is charged. A
// rewind resets the clock: there the export failed, not the drain.
func (t *Tailer) chargeGoneStall(f *file, gen int, progressBefore int64) bool {
	stalled, spent := t.stallSpent(&f.goneStalledSince,
		f.rewindGen != gen || !f.drainErred || f.committed > progressBefore || (f.goneDrained && f.committed >= f.goneEnd))
	if !spent {
		return false
	}
	obs.LogPrefixLost.Inc()
	t.log.Error("a vanished file's drain has been erring without progress for too long; giving up on its unread remainder",
		"path", f.path, "committed", f.committed, "goneEnd", f.goneEnd, "stalled", stalled)
	return true
}

// settledGone reports whether everything the vanished file held is committed.
// It compares with goneEnd, not readPos, which a failed export rewinds to
// committed.
func (t *Tailer) settledGone(f *file) bool {
	if !f.goneDrained {
		return false
	}
	if len(f.segments) > 0 {
		// release would close the fds of segments that still owe lines.
		return false
	}
	if _, buffered := f.watermark(); buffered {
		return false
	}
	return f.committed >= f.goneEnd && len(f.pending) == 0
}

// resurrect withdraws a gone verdict for a path that is alive again. The gone
// fields are cleared together: a stale goneEnd would block settling or report a
// false loss at the next deletion, and a stale stall clock would give up at its
// first error.
//
// The bytes are not handled here: rotation detection owns the live path again.
func (f *file) resurrect() {
	f.gone = false
	f.goneEnd = 0
	f.goneDrained = false
	f.goneStalledSince = time.Time{}
	f.goneSince = time.Time{}
}

// release closes the file's handles and watches. The inode is unreachable
// afterwards, so nothing read from it may still be uncommitted unless it was
// given up on.
func (t *Tailer) release(f *file) {
	if f.compressed {
		t.closeArchive(f)
	} else if f.f != nil {
		_ = f.f.Close()
		f.f = nil
	}
	f.closeSegments() // the file is going: its rotated inodes' fds go with it
	t.unwatchTarget(f)
}
