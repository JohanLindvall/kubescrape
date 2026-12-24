// SPDX-License-Identifier: MIT

package tailer

// Rotation and rewind: draining a rotated-away inode, closing the tail into a
// segment, saving the hop, and rewinding to the committed offset after a failed
// export.

import (
	"context"
	"errors"
	"io"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// drainFile reads the rotated-away or removed file; false means its end was not
// reached.
func (t *Tailer) drainFile(ctx context.Context, f *file) bool {
	if f.f == nil {
		return true
	}
	return t.drainReader(ctx, f, f.f, "file") != nil
}

// drainReader reads r to its end into f. What is left when the fd closes is lost, so
// there is no byte budget; drainCap only stops an endless source.
//
// It returns the error that ended the source: io.EOF, io.ErrUnexpectedEOF for an
// incomplete archive, or a read error, already counted as a loss. nil means the end
// was not reached (a flush failed and rewound the file, or the cap fired), and the
// caller must keep the remainder reachable.
//
// Accepted: a writer that outruns the replay forever keeps the new file unread. It is
// still writing to the rotated file, so that is where the current data is.
func (t *Tailer) drainReader(ctx context.Context, f *file, r io.Reader, what string) error {
	drainCap := t.drainCap
	if drainCap <= 0 {
		drainCap = defaultDrainCap
	}
	buf := t.scratch()
	if len(f.pending) > 0 {
		// A paused file may hold unconsumed lines.
		t.consume(ctx, f, true)
	}
	var drained int64
	for drained < drainCap {
		n, err := r.Read(buf)
		if n > 0 {
			drained += int64(n)
			// Drain mode leaves flushing to this loop, which must stop on a rewind.
			t.ingestChunk(ctx, f, buf[:n], true)
			if t.maybeFlush(ctx, f) {
				return nil
			}
		}
		if err != nil {
			// A retry would fail the same way, so give up on the remainder.
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				obs.LogDrainErrors.WithLabelValues(what).Inc()
				f.drainErred = true
				t.log.Error("reading failed mid-drain; the unread remainder of this file is unrecoverable",
					"path", f.path, "source", what, "drained", drained, "error", err)
			}
			return err
		}
	}
	// Not counted as a loss: the remainder is still owed.
	t.log.Warn("source still yielding after draining the per-drain cap; the remainder is replayed as a segment",
		"path", f.path, "source", what, "drained", drained)
	return nil
}

// reopen closes the current incarnation, so that the next ensureOpen reads the file
// now at the path from offset 0. drained reports whether the old inode was drained to
// its end.
//
// On a rename, an uncommitted range is recorded as a segment. A multi-line group that
// straddles the boundary keeps the pipeline, so that it joins across the files;
// otherwise the pipeline is flushed and rebuilt.
func (t *Tailer) reopen(ctx context.Context, f *file, renamed, drained bool) {
	obs.LogRotations.Inc()
	// Complete lines left by a rate-limit pause are still deliverable.
	if len(f.pending) > 0 {
		t.consume(ctx, f, true)
		if n := len(f.pending); n > 0 && renamed && drained && !f.discarding {
			// The rest of this line can never arrive. After an unfinished drain the
			// replay reads it again, and while discarding it is already counted.
			obs.LogTornFinalLines.Inc()
			t.log.Warn("unterminated final line lost at rotation", "path", f.path, "bytes", n)
		}
	}
	// The fd goes to the segment that records the inode, or is closed.
	old := f.f
	f.f = nil
	defer func() {
		if old != nil {
			_ = old.Close()
		}
	}()
	var recorded *segment
	if renamed {
		recorded = f.rotate(f.inode, f.fp, drained)
	} else {
		f.newIncarnation()
	}
	// Capped, or an outage spanning many rotations would exhaust the fds and pin
	// disk space. The oldest segments keep theirs, because the runtime deletes the
	// oldest files first.
	if recorded != nil && f.retainedFds() < maxCarriedFds {
		recorded.fd, old = old, nil
	}
	// Only when all older segments are fed: otherwise the buffered fragments would
	// precede older lines still to be replayed.
	_, buffered := f.watermark()
	carry := renamed && buffered && f.replayDone()
	if !carry {
		// stopPipeline emits the buffered lines, so they stay live. newPipeline's
		// rewind would make the replay deliver them twice.
		t.stopPipeline(ctx, f)
		t.rebuildPipeline(f)
	}
	f.beginIncarnation()
	f.inode, f.fp = 0, fingerprint{}
	// The old watch stays until ensureOpen has the new one, or a second rotation in
	// between goes unseen.
	f.dirty = true
	if recorded != nil {
		t.noteHop(f)
	}
}

// noteHop records that f gained a segment that is not yet persisted, and saves first
// if f's previous change of file is not either: after a crash initFile can reconstruct
// one missing hop, but nothing on disk names the inode between two. The sweep's closing
// save covers the first, because each save fsyncs the whole positions file.
//
// Call it only when f is consistent (new identity, committed reset, segment
// appended), because the save writes what it sees.
func (t *Tailer) noteHop(f *file) {
	if !t.checkpointing() {
		return
	}
	if f.hopUnsaved || f.identityUnsaved && t.identitySaveDue() {
		t.saveCheckpoints()
	}
	f.hopUnsaved, t.hopsUnsaved = true, true
}

// noteIdentity has the sweep's closing save persist the identity of a file rotated in
// after one that owed nothing.
func (t *Tailer) noteIdentity(f *file) {
	if t.checkpointing() {
		f.identityUnsaved, t.identitiesUnsaved = true, true
	}
}

// identitySaveDue reports whether an identity is to be saved now. While the store is
// failing it waits for the periodic save, as a discovery does (discoverySaveDue): clean
// rotations are frequent, and each would cost every sweep a failing save.
func (t *Tailer) identitySaveDue() bool {
	return t.identitiesUnsaved && !t.positionsOutage.Failing()
}

// rewind returns a file to its committed offset, discarding the pipeline: its lines
// will be re-fed.
func (t *Tailer) rewind(f *file) {
	f.rewindGen++
	if f.compressed {
		// gzip cannot seek back, so openArchive decompresses again. Keep the fd: the
		// archive may be unlinked.
		f.gz = nil
		f.archiveEOF = false
		f.restart()
		t.newPipeline(f)
		return
	}
	// Even without an fd the pipeline must be reset: that re-arms the replay of
	// segments whose lines were just discarded.
	if f.f != nil {
		if _, err := f.f.Seek(f.frontier(), 0); err != nil {
			_ = f.f.Close()
			f.f = nil // the next ensureOpen reopens and re-verifies identity
		}
	}
	f.restart()
	t.newPipeline(f)
}
