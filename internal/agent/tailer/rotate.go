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
	// Capped, or an outage spanning many rotations would exhaust the fds and pin
	// disk space. The oldest segments keep theirs, because the runtime deletes the
	// oldest files first.
	keep := func(sg *segment) *segment {
		if f.retainedFds() >= maxCarriedFds {
			return sg // over budget: leave old to the deferred Close
		}
		sg.fd, old = old, nil
		return sg
	}
	// Not readPos: bytes never fed never commit, and the segment could then never
	// retire.
	fedEnd := f.fedEnd()
	// An unfinished drain leaves the old inode's remainder unfed, so the replay must
	// run.
	aborted := renamed && !drained
	// prevFed is the state before this rotation, for the first nPrev segments.
	prevFed, nPrev := f.segmentsFed || len(f.segments) == 0, len(f.segments)
	wasFed := prevFed && !aborted
	hopAdded := false
	if aborted {
		// The end is unknown; the replay pins it at EOF. fedTo keeps the replay from
		// delivering twice what a drain stopped by the cap has fed. After a flush
		// failure fedEnd is back at committed.
		f.segments = append(f.segments, keep(&segment{
			id: f.tail, inode: f.inode, fp: f.fp, committed: f.committed,
			fedTo: fedEnd, to: -1, fed: false,
		}))
		hopAdded = true
	} else if renamed && fedEnd > f.committed {
		// The rotated file is the only copy of [committed, fedEnd) if the export fails.
		f.segments = append(f.segments, keep(&segment{
			id: f.tail, inode: f.inode, fp: f.fp, committed: f.committed, to: fedEnd, fed: true,
		}))
		hopAdded = true
	}
	// Only when all older segments are fed: otherwise the buffered fragments would
	// precede older lines still to be replayed.
	_, buffered := f.watermark()
	carry := renamed && buffered && wasFed
	if !carry {
		// stopPipeline emits the buffered lines, so they stay live. newPipeline's
		// purge would make the replay deliver them twice.
		t.stopPipeline(ctx, f)
		t.rebuildPipeline(f)
	}
	// Not simply true: after a failed export the older segments' lines are no longer
	// live, and claiming otherwise would strand them.
	f.segmentsFed = wasFed
	for _, sg := range f.segments {
		sg.fed = wasFed
	}
	if prevFed && aborted {
		// After a drain stopped by the cap, the older segments' lines are still live.
		// segmentsFed is false, so they are visited again; fedTo = to makes that a
		// no-op instead of a second delivery.
		for _, sg := range f.segments[:nPrev] {
			sg.fed = true
			if sg.to >= 0 {
				sg.fedTo = max(sg.fedTo, sg.to)
			}
		}
	}
	// exportedHighs is kept: it belongs to the segment recorded above.
	f.beginIncarnation(0)
	f.inode, f.fp = 0, fingerprint{}
	// The old watch stays until ensureOpen has the new one, or a second rotation in
	// between goes unseen.
	f.dirty = true
	if hopAdded {
		t.noteHop(f)
	}
}

// noteHop records that f gained a segment that is not yet persisted, and saves first
// if it already had one: after a crash initFile can reconstruct one missing hop, but
// nothing on disk names the inode between two. The sweep's closing save covers the
// first, because each save fsyncs the whole positions file.
//
// Call it only when f is consistent (new identity, committed reset, segment
// appended), because the save writes what it sees.
func (t *Tailer) noteHop(f *file) {
	if !t.checkpointing() {
		return
	}
	if f.hopUnsaved {
		t.saveCheckpoints()
	}
	f.hopUnsaved, t.hopsUnsaved = true, true
}

// rewind returns a file to its committed offset, discarding the pipeline: its lines
// will be re-fed.
func (t *Tailer) rewind(f *file) {
	f.rewindGen++
	// The re-read proposes these again. The tail id stays the same, so if the content
	// were replaced in place now, a stale high would commit unexported bytes.
	f.exportedHighs = nil
	if f.compressed {
		// gzip cannot seek back, so openArchive decompresses again. Keep the fd: the
		// archive may be unlinked.
		f.gz = nil
		f.archiveEOF = false
		f.restartAt(f.committed)
		t.newPipeline(f)
		return
	}
	// Even without an fd the pipeline must be reset: that re-arms the replay of
	// segments whose lines were just discarded.
	if f.f != nil {
		if _, err := f.f.Seek(f.committed, 0); err != nil {
			_ = f.f.Close()
			f.f = nil // the next ensureOpen reopens and re-verifies identity
		}
	}
	f.restartAt(f.committed)
	t.newPipeline(f)
}
