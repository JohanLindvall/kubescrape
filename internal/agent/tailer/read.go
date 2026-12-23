// SPDX-License-Identifier: MIT

package tailer

// The incremental read path for live (non-archive) files: the per-sweep read
// loop, rotation classification, and open and identity verification.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// swept reports whether every sweep runs this file through readFile's own
// os.Stat of the path, which lets claimPath skip its stat and still notice a
// vanished path. It must match readFile's conditions: an open fd implies a
// resolved, non-excluded file, archives may skip the stat, and a gone file
// needs one to be resurrected.
func (f *file) swept() bool { return f.f != nil && !f.compressed && !f.gone }

// readFile ingests up to MaxBytesPerSweep appended bytes and detects rotation.
func (t *Tailer) readFile(ctx context.Context, f *file) error {
	if f.compressed {
		return t.readArchive(ctx, f)
	}
	// Reopening an idle-closed file every sweep would defeat the idle close.
	// Skip only when nothing changed: any difference must reach ensureOpen,
	// which tells an append from a replacement and recovers the old file's
	// remainder.
	if f.f == nil && f.idleClosed {
		st, err := os.Stat(f.path)
		if err != nil {
			return err
		}
		if inodeOf(st) == f.inode && st.Size() == f.readPos && st.ModTime().Equal(f.lastMod) {
			return nil
		}
	}
	if err := t.ensureOpen(f); err != nil {
		return err
	}
	t.feedSegments(ctx, f)
	if len(f.segments) > 0 && !f.segmentsFed {
		// Reading the tail before the replay finishes would feed newer lines
		// first, and the joiner would fuse fragments across the gap. Rotation
		// is still detected, but the tail is not drained, for the same reason.
		st, err := os.Stat(f.path)
		if err != nil {
			return err
		}
		t.handleRotation(ctx, f, st, 0, f.readPos, false)
		f.lastMod = st.ModTime()
		return nil
	}

	// A copytruncate whose new content is longer than readPos yields bytes, so
	// the check after the read cannot see it. Verify the head before consuming
	// anything.
	//
	// An fstat of our fd: only an in-place rewrite matters here, and a path
	// stat through the symlink costs about three times as much per file and
	// sweep.
	if f.readPos > 0 {
		if st, err := f.f.Stat(); err == nil &&
			st.Size() >= f.readPos &&
			!st.ModTime().Equal(f.lastMod) && f.rewrittenInPlace() {
			t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
				"inode", f.inode, "bytes", st.Size(), "readPos", f.readPos)
			t.reopen(ctx, f, false, true)
			f.lastMod = st.ModTime()
			if err := t.ensureOpen(f); err != nil {
				return err
			}
		}
	}

	// A paused file resumes reading only once its pending bytes drain.
	if f.limited {
		if t.consume(ctx, f, false) {
			return nil // a batch flush failed and rewound; retry from committed
		}
	}
	budget := t.cfg.MaxBytesPerSweep
	buf := t.scratch()
	read := 0
	// A mid-read rewind moves f.readPos back; readFrom+read is how far the pass
	// got.
	readFrom := f.readPos
	rewound := false
	for budget > 0 && !f.limited {
		limit := min(len(buf), budget)
		n, err := f.f.Read(buf[:limit])
		if n > 0 {
			budget -= n
			read += n
			if t.ingestChunk(ctx, f, buf[:n], false) {
				// The failed flush rewound the file, so reading on would
				// re-feed the same bytes. Still check for rotation below: a
				// second rotation during the outage would otherwise lose the
				// file in between.
				rewound = true
				break
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				// A file that cannot be read must not hide the one that has
				// replaced it. Without a replacement the read is retried.
				if st, moved := f.replacedAtPath(); moved {
					t.handleRotation(ctx, f, st, read, readFrom+int64(read), true)
					f.lastMod = st.ModTime()
				}
				return err
			}
			break
		}
	}

	if f.f == nil {
		// A failed rewind Seek dropped the fd. handleRotation would clear the
		// stored identity, which the next ensureOpen needs to recognise a
		// replacement and recover the old file's remainder.
		return nil
	}

	// A file opened empty has fp.Len 0, which matches anything, so extend as
	// soon as there is content.
	if read > 0 {
		t.extendFingerprint(f)
	}

	st, err := os.Stat(f.path)
	if err != nil {
		return err
	}
	// Compare with how far this pass read, not f.readPos: after a mid-read
	// rewind, a truncation to a size above committed would go unnoticed.
	t.handleRotation(ctx, f, st, read, readFrom+int64(read), true)
	if !rewound {
		// After a rewind lastMod stays unstamped, so that the next sweep
		// verifies the head before reading. A rewrite during the failed export
		// may show in nothing but the mtime.
		f.lastMod = st.ModTime()
	}
	return nil
}

// replacedAtPath reports whether the path names another file than the open one,
// and that file's stat.
func (f *file) replacedAtPath() (os.FileInfo, bool) {
	st, err := os.Stat(f.path)
	return st, err == nil && inodeOf(st) != f.inode
}

// rewrittenInPlace reports whether the open file's head no longer matches its
// fingerprint. An unreadable head counts as a mismatch only while the path
// still names this file: otherwise it was renamed away or deleted, and taking
// it for a rewrite would drop its unread remainder uncounted.
func (f *file) rewrittenInPlace() bool {
	same, err := f.fp.check(f.f)
	if err != nil {
		st, statErr := os.Stat(f.path)
		return statErr == nil && inodeOf(st) == f.inode
	}
	return !same
}

// handleRotation classifies what happened to the file since the last read
// (rename, truncation, or a same-size copytruncate that only the fingerprint
// shows) and recovers from it.
//
// readTo is the offset the read pass reached, above f.readPos if a flush
// failure rewound the file. drain is false while a segment replay is
// unfinished: the renamed-away tail is then recorded as an open-ended segment
// instead of being drained out of order.
func (t *Tailer) handleRotation(ctx context.Context, f *file, st os.FileInfo, read int, readTo int64, drain bool) {
	// Each case logs its own reason, because the rotation counter cannot tell a
	// rename from a truncation, which loses data. Do not move the logging to a
	// second switch: the last case reads and hashes the file's head.
	switch {
	case inodeOf(st) != f.inode:
		t.log.Debug("log file rotated", "path", f.path, "reason", "rename",
			"inode", f.inode, "newInode", inodeOf(st), "committed", f.committed, "readPos", f.readPos)
		// Even after an unfinished drain the rotation completes, and reopen
		// records the old inode as an open-ended segment. Staying on the old
		// inode would lose the new file if a second rotation came before an
		// export succeeds.
		drained := drain && t.drainFile(ctx, f)
		t.reopen(ctx, f, true, drained)
		// Open the new file now: until then it has no fd or identity, and
		// another rotation would lose it uncounted.
		if err := t.ensureOpen(f); err != nil {
			t.log.Debug("opening rotated-in file", "path", f.path, "error", err)
		}
	case st.Size() < max(f.readPos, readTo):
		t.log.Debug("log file rotated", "path", f.path, "reason", "truncated",
			"inode", f.inode, "bytes", st.Size(), "readPos", max(f.readPos, readTo))
		// The unread tail is gone. Draining would read the new content
		// mid-stream.
		t.reopen(ctx, f, false, true)
		t.reopenTruncated(f)
	case read == 0 && !st.ModTime().Equal(f.lastMod) && !f.fp.matches(f.f):
		t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
			"inode", f.inode, "bytes", st.Size(), "readPos", f.readPos)
		// Rewritten to a size at or beyond our position.
		t.reopen(ctx, f, false, true)
		t.reopenTruncated(f)
	}
}

// reopenTruncated opens the new content at once, for the same reason as the
// rename case of handleRotation.
func (t *Tailer) reopenTruncated(f *file) {
	if err := t.ensureOpen(f); err != nil {
		t.log.Debug("opening truncated file", "path", f.path, "error", err)
	}
}

// openRegular opens path read-only, refusing anything but a regular file. A
// tracked path can be replaced by a FIFO, and without O_NONBLOCK opening that
// would block the only sweep goroutine forever. The flag has no effect on
// regular files.
func openRegular(path string) (*os.File, os.FileInfo, error) {
	fh, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	st, err := fh.Stat()
	if err != nil {
		_ = fh.Close()
		return nil, nil, err
	}
	if !st.Mode().IsRegular() {
		_ = fh.Close()
		return nil, nil, fmt.Errorf("%s: not a regular file", path)
	}
	return fh, st, nil
}

// ensureOpen opens the file at the committed offset if its identity (inode and
// fingerprint) still matches, and otherwise from the top.
func (t *Tailer) ensureOpen(f *file) error {
	if f.f != nil {
		return nil
	}
	fh, st, err := openRegular(f.path)
	if err != nil {
		return err
	}
	inode := inodeOf(st)
	start := f.committed
	replaced := f.identityChanged(inode, fh)
	oldInode, oldFp, oldCommitted := f.inode, f.fp, f.committed
	// The same inode with another head was rewritten in place. No rotated copy
	// exists, so recording a segment would only report a false loss.
	inPlace := replaced && oldInode == inode
	if replaced {
		start = 0
	}
	// Truncated in place below committed while no fd was held. This is a new
	// incarnation, like the truncation case of handleRotation.
	truncated := !replaced && start > st.Size()
	if truncated {
		start = 0
	}
	// The file may have been idle-closed inside an oversized line, with
	// committed at the line's start. Resume the discard at readPos: re-reading
	// the dropped prefix would count the line twice, or export the rest of it
	// as a record.
	resumeDiscard := f.idleClosed && !replaced && !truncated && f.discarding &&
		len(f.pending) == 0 && f.readPos <= st.Size()
	seekTo := start
	if resumeDiscard {
		seekTo = f.readPos
	}
	if _, err := fh.Seek(seekTo, 0); err != nil {
		_ = fh.Close()
		return err
	}
	fp, err := computeFingerprint(fh, min(int64(t.cfg.FingerprintBytes), st.Size()))
	if err != nil {
		_ = fh.Close()
		return err
	}
	wasIdleClosed := f.idleClosed
	f.f = fh
	f.opened = true
	f.inode = inode
	f.fp = fp
	f.idleClosed = false // open again: the idle-close stat gate no longer applies
	hop := false
	switch {
	case inPlace && !f.compressed:
		// Like the copytruncate case of handleRotation: a rotation without a
		// segment.
		obs.LogRotations.Inc()
		t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
			"inode", inode, "bytes", st.Size(), "committed", oldCommitted)
		if !wasIdleClosed {
			// After a restart or a failed Seek, this is also what a rename
			// followed by inode reuse looks like, so count the remainder as
			// lost. An idle-closed file was caught up and owes nothing.
			obs.LogPrefixLost.Inc()
			t.log.Warn("log file was rewritten in place while no descriptor was held; "+
				"whatever it held past the committed offset is lost",
				"path", f.path, "inode", inode, "committed", oldCommitted)
		}
	case replaced && !f.compressed:
		// The old file rotated away while no fd was held, and [committed, EOF)
		// was never read. Record it as an open-ended segment, which
		// feedSegments recovers or counts as lost. Not for archives:
		// openArchive decides that.
		//
		// reopen has not counted this rotation: it clears f.inode, which
		// identityChanged needs.
		obs.LogRotations.Inc()
		t.log.Debug("log file was replaced while no descriptor was held; recording its unread remainder for replay",
			"path", f.path, "inode", oldInode, "newInode", inode, "committed", oldCommitted)
		f.segments = append(f.segments, &segment{
			id: f.tail, inode: oldInode, fp: oldFp, committed: oldCommitted, to: -1, fed: false,
		})
		hop = true
	}
	if truncated {
		// No loss is counted: the discarded prefix was already exported.
		obs.LogRotations.Inc()
		t.log.Debug("log file rotated", "path", f.path, "reason", "truncated",
			"inode", inode, "bytes", st.Size(), "committed", oldCommitted)
	}
	switch {
	case replaced || truncated:
		// A new tail id, and no withheld highs: a stale high would advance
		// committed past bytes this file never read.
		f.exportedHighs = nil
		f.beginIncarnation(start)
		t.newPipeline(f) // fresh stages; its purge re-arms the segment replay
	case !resumeDiscard:
		f.restartAt(start)
		f.committed = start
	}
	if hop {
		// Only after the reset: noteHop may save at once, and the new inode
		// with the old committed offset would make a restart skip the new
		// file's prefix.
		t.noteHop(f)
	}
	t.watchTarget(f)
	return nil
}
