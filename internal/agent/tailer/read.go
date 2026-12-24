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
	// An idle-closed file stays closed only while nothing changed: any difference
	// must reach ensureOpen, which tells an append from a replacement and recovers
	// the old file's remainder.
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
	if !f.replayDone() {
		// Reading the tail before the replay finishes would feed newer lines first,
		// and the joiner would fuse fragments across the gap. Rotation is still
		// detected, without draining the tail.
		st, err := os.Stat(f.path)
		if err != nil {
			return err
		}
		t.handleRotation(ctx, f, st, 0, f.readPos)
		f.lastMod = st.ModTime()
		return nil
	}

	// A copytruncate whose new content is longer than readPos yields bytes, so the
	// check after the read cannot see it. Verify the head before consuming.
	//
	// An fstat of our fd suffices for an in-place rewrite, and is about three
	// times cheaper than a path stat through the symlink.
	if f.fp.Len > 0 {
		if st, err := f.f.Stat(); err == nil &&
			st.Size() >= f.readPos &&
			!st.ModTime().Equal(f.lastMod) && f.rewrittenInPlace() {
			if f.atPath() {
				t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
					"inode", f.inode, "bytes", st.Size(), "readPos", f.readPos)
				t.reopen(ctx, f, false, true)
				if err := t.ensureOpen(f); err != nil {
					return err
				}
			} else {
				t.restartRewritten(ctx, f)
			}
			f.lastMod = st.ModTime()
		}
	}

	// A rewind moves f.readPos back; readFrom+read does not follow.
	readFrom := f.readPos
	// After a rewind, reading would only yield the same bytes. Still check for rotation
	// below, or a second one during the outage loses the file in between.
	rewound := false
	// A paused file resumes reading only once its pending bytes drain.
	if f.limited {
		rewound = t.consume(ctx, f, false)
	}
	budget := t.cfg.MaxBytesPerSweep
	buf := t.scratch()
	read := 0
	for budget > 0 && !f.limited && !rewound {
		limit := min(len(buf), budget)
		n, err := f.f.Read(buf[:limit])
		if n > 0 {
			budget -= n
			read += n
			if t.ingestChunk(ctx, f, buf[:n], false) {
				rewound = true
				break
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				// A file that cannot be read must not hide its replacement.
				if st, moved := f.replacedAtPath(); moved {
					t.handleRotation(ctx, f, st, read, readFrom+int64(read))
					f.lastMod = st.ModTime()
				}
				return err
			}
			break
		}
	}

	if f.f == nil {
		// A failed rewind Seek dropped the fd. handleRotation would clear the
		// identity, which ensureOpen needs to recognise a replacement.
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
	t.handleRotation(ctx, f, st, read, readFrom+int64(read))
	if !rewound {
		// After a rewind lastMod stays unstamped, so the next sweep verifies the
		// head: a rewrite meanwhile may show in nothing but the mtime.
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
		return f.atPath()
	}
	return !same
}

// atPath reports whether the path still names the open file.
func (f *file) atPath() bool {
	st, err := os.Stat(f.path)
	return err == nil && inodeOf(st) == f.inode
}

// restartRewritten starts a new incarnation on the open descriptor if its content was
// rewritten in place. Call it before draining or recording a file that the path no longer
// names: reopen would close the only handle to the new content, and reading on would
// start in the middle of it.
func (t *Tailer) restartRewritten(ctx context.Context, f *file) {
	st, err := f.f.Stat()
	if err != nil || st.Size() >= f.readPos && !f.rewrittenInPlace() {
		return
	}
	if _, err := f.f.Seek(0, io.SeekStart); err != nil {
		return // the drain fails too, and counts it
	}
	obs.LogRotations.Inc()
	t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
		"inode", f.inode, "bytes", st.Size(), "readPos", f.readPos)
	// As reopen does for a truncation.
	if len(f.pending) > 0 {
		t.consume(ctx, f, true)
	}
	t.stopPipeline(ctx, f)
	t.rebuildPipeline(f)
	f.beginIncarnation(0)
	f.fp = fingerprint{}
	t.extendFingerprint(f)
}

// handleRotation classifies what happened to the file since the last read
// (rename, truncation, or a same-size copytruncate that only the fingerprint
// shows) and recovers from it.
//
// readTo is the offset the read pass reached, above f.readPos if a flush
// failure rewound the file.
func (t *Tailer) handleRotation(ctx context.Context, f *file, st os.FileInfo, read int, readTo int64) {
	// Each case logs its reason, because the counter cannot tell a rename from a
	// truncation, which loses data. Do not repeat the switch for logging: the last
	// case reads and hashes the file's head.
	switch {
	case inodeOf(st) != f.inode:
		t.log.Debug("log file rotated", "path", f.path, "reason", "rename",
			"inode", f.inode, "newInode", inodeOf(st), "committed", f.frontier(), "readPos", f.readPos)
		// Complete the rotation even after an unfinished drain: staying on the old
		// inode would lose the new file if a second rotation came first. reopen
		// records the remainder as an open-ended segment.
		t.restartRewritten(ctx, f)
		// While a replay is unfinished, draining would deliver the tail ahead of the
		// segments. A flush that failed in this same pass re-arms one.
		drained := f.replayDone() && t.drainFile(ctx, f)
		t.reopen(ctx, f, true, drained)
		// Now, because without an fd or identity another rotation would lose the
		// new file uncounted.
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

// reopenTruncated opens the new content at once, as handleRotation's rename does.
func (t *Tailer) reopenTruncated(f *file) {
	if err := t.ensureOpen(f); err != nil {
		t.log.Debug("opening truncated file", "path", f.path, "error", err)
	}
}

// openRegular opens path read-only, refusing anything but a regular file. Without
// O_NONBLOCK, opening a FIFO that replaced it would block the only sweep goroutine
// forever.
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
	start := f.frontier()
	replaced := f.identityChanged(inode, fh)
	oldInode, oldFp, oldCommitted := f.inode, f.fp, f.frontier()
	// The same inode with another head was rewritten in place. No rotated copy
	// exists, so recording a segment would only report a false loss.
	inPlace := replaced && oldInode == inode
	if replaced {
		start = 0
	}
	// Truncated below committed while no fd was held: a new incarnation.
	truncated := !replaced && start > st.Size()
	if truncated {
		start = 0
	}
	// The file may have been idle-closed inside an oversized line, with committed
	// at the line's start. Resume the discard at readPos, or the line counts twice
	// or its rest is exported as a record.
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
	f.idleClosed = false
	hop := false
	switch {
	case inPlace:
		// A rotation without a segment, as handleRotation's copytruncate.
		obs.LogRotations.Inc()
		t.log.Debug("log file rotated", "path", f.path, "reason", "copytruncate",
			"inode", inode, "bytes", st.Size(), "committed", oldCommitted)
		if !wasIdleClosed {
			// This is also what a rename followed by inode reuse looks like, so
			// count the remainder as lost. An idle-closed file owes nothing.
			obs.LogPrefixLost.Inc()
			t.log.Warn("log file was rewritten in place while no descriptor was held; "+
				"whatever it held past the committed offset is lost",
				"path", f.path, "inode", inode, "committed", oldCommitted)
		}
	case replaced:
		// Rotated away while no fd was held, and [committed, EOF) was never read:
		// record an open-ended segment, which feedSegments recovers or counts lost.
		//
		// The rotation is counted here because reopen, which clears f.inode, has not
		// run.
		obs.LogRotations.Inc()
		t.log.Debug("log file was replaced while no descriptor was held; recording its unread remainder for replay",
			"path", f.path, "inode", oldInode, "newInode", inode, "committed", oldCommitted)
		f.segments = append(f.segments, &segment{
			id: f.tail, inode: oldInode, fp: oldFp, committed: oldCommitted, to: -1, fed: false,
		})
		hop = true
	}
	if truncated {
		// The discarded prefix was already exported, so no loss is counted.
		obs.LogRotations.Inc()
		t.log.Debug("log file rotated", "path", f.path, "reason", "truncated",
			"inode", inode, "bytes", st.Size(), "committed", oldCommitted)
	}
	switch {
	case replaced || truncated:
		// A stale high would advance committed past bytes never read.
		f.exportedHighs = nil
		f.beginIncarnation(start)
		t.newPipeline(f) // fresh stages; its purge re-arms the segment replay
	case !resumeDiscard:
		f.restartAt(start)
		f.committed = start
	}
	switch {
	case hop:
		// After the reset, because noteHop may save at once: the new inode with the
		// old committed offset would make a restart skip the new file's prefix.
		t.noteHop(f)
	case oldInode == 0:
		// After a rotation. Not noteHop, which would save at once if reopen has just
		// recorded a segment, and again at the end of the sweep.
		t.markHopUnsaved(f)
	}
	t.watchTarget(f)
	return nil
}
