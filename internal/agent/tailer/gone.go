// SPDX-License-Identifier: MIT

package tailer

// Vanished files: draining what the unlinked inode still holds, and releasing
// it once its offsets commit or its drain has stalled for good.

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// goneDrain is one vanished file drained this sweep, with its progress before the
// drain.
type goneDrain struct {
	path            string
	f               *file
	gen             int
	committedBefore int64
}

// settleGone exports what this sweep's gone drains read and releases each file that
// has settled or stalled for good.
//
// One flush for all files: in an outage each flush blocks the sweep goroutine for a
// full retry cycle.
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

// countNeverOpened counts a file deleted before its first open as lost, though it may
// have been empty. drainGone counts unresolved files; a file without an inode is a
// quarantined non-gzip file. Call it on release only, so that it counts once.
func (t *Tailer) countNeverOpened(f *file) {
	if f.opened || !f.resolved || f.excluded || f.inode == 0 {
		return
	}
	obs.LogPrefixLost.Inc()
	t.log.Warn("log file deleted before it was opened; its content is lost",
		"path", f.path, "inode", f.inode, "committed", f.frontier())
}

// countDropped counts what a stored entry still owes when it is dropped because its path
// is gone: nothing reads it afterwards.
//
// The entry does not say how long the live file was. It owed lines if it is found renamed
// and longer than its offset, or if its fingerprint already covers more. Accepted: anything
// else is not counted, or every pod deleted while the agent is down would look like a loss.
func (t *Tailer) countDropped(path string, cp checkpoint) {
	if _, err := os.Lstat(path); err == nil {
		return // no source selects it any more, which is not a loss
	}
	if slices.ContainsFunc(t.sources, func(s *compiledSource) bool { return s.isArchive(path) && s.matches(path) }) {
		return // its offset counts decompressed bytes, so it compares with nothing here
	}
	f := &file{path: path, targetDir: filepath.Dir(path)}
	f.restore(cp.Offset, cp.Pending)
	rotated := len(f.segments)
	f.rotateUnread(cp.Inode, fingerprint{Len: cp.FingerprintLen, Hash: cp.FingerprintHash})
	for i, sg := range f.segments {
		owed := sg.to > sg.committed
		if fh, err := t.findRotated(f, sg); err == nil {
			if st, err := fh.Stat(); err == nil && sg.to < 0 {
				owed = st.Size() > sg.committed
			}
			_ = fh.Close()
		} else if sg.to < 0 {
			owed = i < rotated || sg.fp.Len > sg.committed
		}
		if owed {
			obs.LogPrefixLost.Inc()
			t.log.Warn("log file is gone since the last run; the lines it still owed are lost",
				"path", path, "inode", sg.inode, "committed", sg.committed, "to", sg.to)
		}
	}
}

// drainGone reads what the vanished file still holds into the batch. The fd stays
// open until the offsets commit, for a failed export to re-read.
func (t *Tailer) drainGone(ctx context.Context, f *file) {
	f.drainErred = false
	// The path may come back and resurrect the file with its pipeline intact.
	now := time.Now()
	if f.goneSince.IsZero() {
		f.goneSince = now
	}
	if !t.stopping && now.Sub(f.goneSince) < t.goneGrace {
		return
	}
	if !f.resolved {
		// A gone file never resolves, so its content is lost.
		f.goneDrained = true
		if f.unresolvedLost {
			return
		}
		f.unresolvedLost = true
		obs.LogUnresolvedLost.Inc()
		t.log.Warn("file deleted before its metadata resolved; content lost",
			"path", f.path, "id", f.containerID)
		// Restored segments can no longer be attributed, and settledGone would wait
		// for them forever.
		for len(f.segments) > 0 {
			obs.LogPrefixLost.Inc()
			f.retire(f.segments[0])
		}
		return
	}
	if f.excluded {
		t.dropExcludedBacklog(f)
		f.goneDrained = true
		return
	}
	// Segments are older than the inode's remainder, so they go first.
	t.feedSegments(ctx, f)
	if !f.replayDone() {
		// Draining now would feed newer lines ahead of the segments' remainder.
		return
	}
	var drained bool
	if f.compressed {
		drained = t.drainArchive(ctx, f)
	} else {
		t.restartRewritten(ctx, f)
		drained = t.drainFile(ctx, f)
	}
	if !drained {
		// goneEnd must not be stamped short of the inode's end, or the file would
		// settle with its remainder unread. pending is not fed either: the rest of its
		// line is still to come.
		return
	}
	t.feedRemaining(ctx, f)
	// fedEnd, not readPos: bytes never fed never commit. max, because a failed export
	// rewinds and must not lower the end.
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
	// One unterminated line is left, now known to be whole. It ends at the real EOF:
	// counting a terminator would put its offset past the file's end, which later
	// reads as a truncation.
	switch {
	case f.discarding:
		// The end of an oversized dropped line is not a record.
		f.discarding = false
		f.skip(f.readPos)
	case len(f.pending) > 0:
		t.feedLine(ctx, f, string(f.pending), f.lineStart, f.readPos, time.Now())
	}
	f.pending = f.pending[:0]
	f.lineStart = f.readPos
	t.stopPipeline(ctx, f)
}

// chargeGoneStall reports whether to give up on a vanished file whose drain keeps
// failing: commits could never reach goneEnd, and the fd and checkpoint entry would
// be pinned forever.
//
// Only a cycle that ended in a read error without commit progress is charged. A
// rewind resets the clock: there the export failed, not the drain.
func (t *Tailer) chargeGoneStall(f *file, gen int, progressBefore int64) bool {
	stalled, spent := t.stallSpent(&f.goneStalledSince,
		f.rewindGen != gen || !f.drainErred || f.frontier() > progressBefore || (f.goneDrained && f.frontier() >= f.goneEnd))
	if !spent {
		return false
	}
	obs.LogPrefixLost.Inc()
	t.log.Error("a vanished file's drain has been erring without progress for too long; giving up on its unread remainder",
		"path", f.path, "committed", f.frontier(), "goneEnd", f.goneEnd, "stalled", stalled)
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
	return f.frontier() >= f.goneEnd && len(f.pending) == 0
}

// resurrect withdraws a gone verdict for a path that is alive again. Clear the gone
// fields together: a stale goneEnd would block settling or report a false loss at the
// next deletion, and a stale stall clock would give up at its first error.
func (f *file) resurrect() {
	f.gone = false
	f.goneEnd = 0
	f.goneDrained = false
	f.goneStalledSince = time.Time{}
	f.goneSince = time.Time{}
}

// release closes the file's handles and watches. The inode is unreachable afterwards,
// so everything read from it must be committed or given up on.
func (t *Tailer) release(f *file) {
	if f.compressed {
		t.closeArchive(f)
	} else if f.f != nil {
		_ = f.f.Close()
		f.f = nil
	}
	f.closeSegments()
	t.unwatchTarget(f)
}
