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

// drainFile reads the rotated-away or removed file to its end, and reports
// whether it got there.
func (t *Tailer) drainFile(ctx context.Context, f *file) bool {
	if f.f == nil {
		return true
	}
	return t.drainReader(ctx, f, f.f, "file") != nil
}

// drainReader reads r to its end into f. What is left when the fd closes is
// lost, so there is no byte budget; drainCap only keeps an endless source from
// holding the sweep goroutine.
//
// It returns the error that ended the source: io.EOF, io.ErrUnexpectedEOF for
// an incomplete archive, or a read error, already counted as a loss. nil means
// the end was not reached, because a flush failed and rewound the file or the
// cap fired. The caller must then keep the remainder reachable: a rename
// records it as an open-ended segment, and a gone file stays held for the next
// sweep.
//
// Accepted: a writer that outruns the replay forever keeps the new file unread.
// Such a writer is still writing to the rotated file, so that is where the
// current data is.
func (t *Tailer) drainReader(ctx context.Context, f *file, r io.Reader, what string) error {
	drainCap := t.drainCap
	if drainCap <= 0 {
		// A cap of zero would drain nothing.
		drainCap = defaultDrainCap
	}
	buf := t.scratch()
	if len(f.pending) > 0 {
		// A paused file may hold unconsumed lines, which are lost when the fd
		// drops.
		t.consume(ctx, f, true)
	}
	var drained int64
	for drained < drainCap {
		n, err := r.Read(buf)
		if n > 0 {
			drained += int64(n)
			// Drain mode bypasses the rate limit, because pausing would lose
			// the remainder, and leaves flushing to this loop, which must stop
			// on a rewind.
			t.ingestChunk(ctx, f, buf[:n], true)
			if t.maybeFlush(ctx, f) {
				return nil // flush failed and rewound the drained fd
			}
		}
		if err != nil {
			// Bytes that exist but cannot be read. A retry would fail the same
			// way, so give up on the remainder and count it.
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				obs.LogDrainErrors.WithLabelValues(what).Inc()
				f.drainErred = true
				t.log.Error("reading failed mid-drain; the unread remainder of this file is unrecoverable",
					"path", f.path, "source", what, "drained", drained, "error", err)
			}
			return err
		}
	}
	// Not counted as a loss: the remainder is still owed (see above).
	t.log.Warn("source still yielding after draining the per-drain cap; the remainder is replayed as a segment",
		"path", f.path, "source", what, "drained", drained)
	return nil
}

// reopen closes the current incarnation and resets the state, so that the next
// ensureOpen reads the file now at the path from offset 0.
//
// On a rename, an uncommitted range is recorded as a segment, with the fd if
// the budget allows, so that a rewind or restart can re-read it. A multi-line
// group that straddles the boundary keeps the pipeline, so that it joins across
// the files. In all other cases the pipeline is flushed and rebuilt.
//
// drained reports whether the old inode was drained to its end.
func (t *Tailer) reopen(ctx context.Context, f *file, renamed, drained bool) {
	obs.LogRotations.Inc()
	// Complete lines left by a rate-limit pause are still deliverable. Feed
	// them before the reset below clears them.
	if len(f.pending) > 0 {
		t.consume(ctx, f, true)
		if n := len(f.pending); n > 0 && renamed && drained && !f.discarding {
			// The rest of this line can never arrive. Not counted after an
			// unfinished drain, because the segment's replay reads the fragment
			// again, nor while discarding, because the oversized line is
			// already counted.
			obs.LogTornFinalLines.Inc()
			t.log.Warn("unterminated final line lost at rotation", "path", f.path, "bytes", n)
		}
	}
	// The fd goes to the segment that records the inode, or is closed: it is
	// the only handle that survives the deletion of the rotated file.
	old := f.f
	f.f = nil
	defer func() {
		if old != nil {
			_ = old.Close()
		}
	}()
	// Capped, or an outage spanning many rotations would exhaust the fds and
	// pin the rotated files' disk space. The oldest segments keep theirs,
	// because the runtime deletes the oldest files first; the others are found
	// by name (findRotated).
	keep := func(sg *segment) *segment {
		if f.retainedFds() >= maxCarriedFds {
			return sg // over budget: leave old to the deferred Close
		}
		sg.fd, old = old, nil
		return sg
	}
	// The owed range ends at the last fed line, not at readPos: bytes never fed
	// never commit, and the segment could then never retire.
	fedEnd := f.fedEnd()
	// Whether the owed lines of all segments are live (in the pipeline or
	// batch). An unfinished drain leaves the old inode's remainder unfed, so
	// the replay must run.
	aborted := renamed && !drained
	// prevFed is the state before this rotation, for the first nPrev segments.
	prevFed, nPrev := f.segmentsFed || len(f.segments) == 0, len(f.segments)
	wasFed := prevFed && !aborted
	hopAdded := false
	if aborted {
		// The end is unknown, so record an open-ended segment (to = -1); the
		// replay pins the end at EOF. fedTo keeps the replay from delivering
		// twice what the drain has already fed when it stopped at the cap.
		// After a flush failure fedEnd is back at committed, and everything is
		// re-read.
		f.segments = append(f.segments, keep(&segment{
			id: f.tail, inode: f.inode, fp: f.fp, committed: f.committed,
			fedTo: fedEnd, to: -1, fed: false,
		}))
		hopAdded = true
	} else if renamed && fedEnd > f.committed {
		// The rotated file is the only copy of [committed, fedEnd) if the
		// export fails. advanceBatch retires the segment once the range commits.
		f.segments = append(f.segments, keep(&segment{
			id: f.tail, inode: f.inode, fp: f.fp, committed: f.committed, to: fedEnd, fed: true,
		}))
		hopAdded = true
	}
	// Carry the pipeline only when all older segments are fed: otherwise the
	// buffered fragments would precede the older lines still to be replayed.
	_, buffered := f.watermark()
	carry := renamed && buffered && wasFed
	if !carry {
		// stopPipeline emits the buffered lines, so they stay live. Rebuild
		// without newPipeline's purge, which would make the replay deliver the
		// fed lines twice.
		//
		// The segments stay: their lines are still uncommitted.
		t.stopPipeline(ctx, f)
		t.rebuildPipeline(f)
	}
	// Not simply true: after a failed export the older segments' lines are no
	// longer live, and claiming otherwise would strand them. proposeCandidates
	// also reads the per-segment flags.
	f.segmentsFed = wasFed
	for _, sg := range f.segments {
		sg.fed = wasFed
	}
	if prevFed && aborted {
		// When the drain stopped at the cap nothing was purged, and the older
		// segments' lines are still live. segmentsFed is false, so they are
		// visited again; fedTo = to makes that a no-op instead of a second
		// delivery.
		for _, sg := range f.segments[:nPrev] {
			sg.fed = true
			if sg.to >= 0 {
				sg.fedTo = max(sg.fedTo, sg.to)
			}
		}
	}
	// The withheld highs are kept: they belong to the segment recorded above.
	f.beginIncarnation(0)
	f.inode, f.fp = 0, fingerprint{}
	// The old watch stays until ensureOpen has switched to the new one: a gap
	// would miss a second rotation.
	f.dirty = true
	if hopAdded {
		t.noteHop(f)
	}
}

// noteHop records that f gained a segment that is not yet persisted, and saves
// first if it already had one.
//
// After a crash, initFile can reconstruct one missing hop from the stored
// identity, but nothing on disk would name the inode between two. So a file
// never carries two unsaved hops, and the sweep's closing save covers the
// first. Not one save per hop: each writes and fsyncs the whole positions file
// on the sweep goroutine.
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

// rewind returns a file to its committed offset so that unexported data is read
// again. The pipeline is discarded without emitting, because its lines will be
// re-fed.
func (t *Tailer) rewind(f *file) {
	// Lets a loop that flushed mid-pass see that its state was purged.
	f.rewindGen++
	// The withheld highs lie above committed and will be proposed again by the
	// re-read. The tail id stays the same, so if the content were replaced in
	// place now, a stale high would commit bytes of the new content that were
	// never exported.
	f.exportedHighs = nil
	if f.compressed {
		// gzip cannot seek back, so openArchive decompresses again. The fd is
		// kept, because the archive may be unlinked, and archiveEOF is cleared,
		// because the range is owed again.
		f.gz = nil
		f.archiveEOF = false
		f.restartAt(f.committed)
		t.newPipeline(f)
		return
	}
	// Without an fd the pipeline must still be reset: that is what re-arms the
	// replay of segments whose lines were just discarded.
	if f.f != nil {
		if _, err := f.f.Seek(f.committed, 0); err != nil {
			_ = f.f.Close()
			f.f = nil // the next ensureOpen reopens and re-verifies identity
		}
	}
	f.restartAt(f.committed)
	t.newPipeline(f)
}
