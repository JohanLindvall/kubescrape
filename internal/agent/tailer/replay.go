// SPDX-License-Identifier: MIT

package tailer

// Segment replay: re-reading the owed ranges of rotated-away incarnations after
// a rewind or restart, and the stall budget that keeps an unreadable one from
// blocking the live tail forever.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// feedSegments feeds the unfinished segments' owed ranges into the pipeline,
// oldest first, before anything newer is read. Lines are fed under their
// segment's id, so that their commits reach that segment.
func (t *Tailer) feedSegments(ctx context.Context, f *file) {
	if len(f.segments) == 0 || f.segmentsFed {
		return
	}
	// Over a clone: retire compacts f.segments in place, and ranging over the
	// live slice would yield a nil segment.
	allDone := true
	for _, sg := range slices.Clone(f.segments) {
		f.feeding = sg.id
		gen, progressBefore := f.rewindGen, max(sg.fedTo, sg.skipTo)
		if t.replaySegment(ctx, f, sg) {
			sg.stalledSince = time.Time{}
			continue
		}
		allDone = false
		t.chargeStall(f, sg, gen, progressBefore)
		// Stop at the first unfinished segment: a later one's lines must not
		// precede its remainder.
		break
	}
	f.feeding = 0
	// Only when every segment has finished: a segment marked fed is not
	// replayed again, so a transient failure would strand it.
	f.segmentsFed = allDone
}

// chargeStall gives up on a segment whose source stays unreadable. The live
// tail is not read while a replay is unfinished, so an error that never clears
// (EACCES, EMFILE, EIO) would stop the file's collection.
//
// Feeding, discarding part of an oversized line, and a rewind all count as
// progress.
func (t *Tailer) chargeStall(f *file, sg *segment, gen int, progressBefore int64) {
	stalled, spent := t.stallSpent(&sg.stalledSince,
		f.rewindGen != gen || max(sg.fedTo, sg.skipTo) > progressBefore)
	if !spent {
		return
	}
	obs.LogPrefixLost.Inc()
	t.log.Error("a rotated segment's source has been unreadable for too long; giving up on its lines so the file resumes collecting",
		"path", f.path, "inode", sg.inode, "stalled", stalled,
		"committed", sg.committed, "to", sg.to)
	f.retire(sg)
}

// stallSpent advances a stall clock by one pass and reports whether stallLimit
// is spent. reset means this pass is not charged and zeroes the clock; the
// first charged pass starts it.
func (t *Tailer) stallSpent(since *time.Time, reset bool) (stalled time.Duration, spent bool) {
	if reset {
		*since = time.Time{}
		return 0, false
	}
	now := time.Now()
	if since.IsZero() {
		*since = now
		return 0, false
	}
	stalled = now.Sub(*since)
	return stalled, stalled >= t.stallLimit
}

// openSegmentSource returns a readable handle for a segment: the retained fd,
// which outlives the file's deletion, or else the rotated file found by name.
//
// A source that no longer exists is counted and the segment retired, since it
// could never commit its range. retired is false for a transient failure, which
// keeps the segment for another sweep.
func (t *Tailer) openSegmentSource(f *file, p *segment) (fh *os.File, path string, closeFh func(), ok, retired bool) {
	if p.fd != nil {
		return p.fd, f.path, func() {}, true, false
	}
	opened, err := t.findRotated(f, p)
	if errors.Is(err, os.ErrNotExist) {
		obs.LogPrefixLost.Inc()
		// The range is logged because the counter only counts segments. to is
		// -1 when the end is unknown.
		t.log.Warn("rotated segment source not found; its lines are lost",
			"path", f.path, "inode", p.inode, "committed", p.committed, "to", p.to)
		f.retire(p)
		return nil, "", nil, false, true // retired: nothing to open, nothing owed
	}
	if err != nil {
		// The file may still be there, so the caller must report the pass
		// unfinished.
		t.log.Warn("looking for a rotated segment's source failed; retrying", "path", f.path, "inode", p.inode, "error", err)
		return nil, "", nil, false, false
	}
	return opened, opened.Name(), func() { _ = opened.Close() }, true, false
}

// replaySegment feeds one segment's owed [committed, to) range and reports
// whether it is finished; if not, it must be revisited.
func (t *Tailer) replaySegment(ctx context.Context, f *file, p *segment) bool {
	fh, path, closeFh, ok, retired := t.openSegmentSource(f, p)
	if !ok {
		return retired
	}
	defer closeFh()
	// Resume after what earlier passes fed, which is still in the pipeline, and
	// after what they discarded, or an oversized line could be re-read forever.
	from := max(p.committed, p.fedTo, p.skipTo)
	if _, err := fh.Seek(from, 0); err != nil {
		t.log.Warn("seeking rotated segment", "path", path, "error", err)
		return false // transient: retry next sweep
	}

	remaining := p.to - from
	if p.to < 0 {
		// Open-ended: read to EOF and pin the end there.
		remaining = 1 << 62
	}
	// carryBase is the backing array of carry, reused so that reads do not
	// allocate (see file.pendingBase).
	var carry, carryBase []byte
	cur := from
	// fed is the end of the last fed line, the only offset commits can reach.
	// Not from, which may lie inside a discarded line: a segment ending there
	// could never retire.
	fed := max(p.committed, p.fedTo)
	var lastErr error
	// Resumed from the segment, or the rest of an oversized line would be fed
	// as a record.
	discarding := p.discarding
	buf := t.scratch()
	// Bounded per sweep: an open-ended segment may be large, and it would hold
	// the sweep goroutine and build one enormous batch.
	budget := int64(t.cfg.MaxBytesPerSweep)
	// A line longer than the budget would never progress if every pass stopped
	// at the budget. So a pass that spends it mid-line reads on until that line
	// is fed or a part of it is discarded. overrunFrom is the frontier at that
	// moment; once it is passed the overrun ends, rather than reading the whole
	// range.
	overrun := false
	var overrunFrom int64
	// One clock read per chunk is precise enough for f.lastFed.
	var fedAt time.Time
	for remaining > 0 && (budget > 0 || overrun) {
		want := remaining
		if !overrun {
			want = min(want, budget)
		}
		n, rerr := fh.Read(buf[:min(int64(len(buf)), want)])
		if n > 0 {
			fedAt = time.Now()
			remaining -= int64(n)
			budget -= int64(n)
			carry = appendCompact(carryBase, carry, buf[:n])
			carryBase = carry[:0:cap(carry)]
			for {
				i := bytes.IndexByte(carry, '\n')
				if i < 0 {
					// Bound the incomplete line as consume does, instead of
					// loading an oversized one into memory.
					if t.overCap(len(carry)) {
						cur += int64(len(carry))
						carry = carry[:0]
						// Counted once per line, not per discarded part or
						// pass.
						if !discarding {
							f.noteOversized()
						}
						discarding = true
						// Before the flush below: a failed one zeroes the
						// frontier, which must not be restored afterwards.
						p.skipTo, p.discarding = cur, true
					}
					break
				}
				line := carry[:i]
				start := cur
				cur += int64(i + 1)
				carry = carry[i+1:]
				if discarding {
					discarding = false // the newline ends the dropped line
					p.skipTo, p.discarding = cur, false
					continue
				}
				if len(line) > 0 {
					t.feedLine(ctx, f, string(line), start, cur, fedAt)
					fed = cur
				}
			}
			// Before the flush below, like skipTo.
			p.fedTo = fed
		}
		if rerr != nil {
			lastErr = rerr
			break
		}
		switch {
		case overrun:
			if max(fed, p.skipTo) > overrunFrom {
				overrun = false
			}
		case budget <= 0 && len(carry) > 0:
			overrun, overrunFrom = true, max(fed, p.skipTo)
		}
		// Export as we go, not a whole rotated file in one payload.
		if t.maybeFlush(ctx, f) {
			// The failed flush purged what this pass fed. Reading on would let
			// later lines commit past that prefix, which would then never be
			// exported.
			return false
		}
	}
	if budget <= 0 && remaining > 0 {
		// p.committed only advances when entries export, so a failed export
		// still re-reads them.
		return false
	}
	if lastErr != nil && !errors.Is(lastErr, io.EOF) {
		// Before the open-ended completion below, which would take the error
		// for EOF and lose the remainder uncounted.
		t.log.Warn("reading rotated segment", "path", path, "error", lastErr)
		return false
	}
	if p.to < 0 {
		// Pin the end at the last fed line: nothing past it can commit.
		if len(carry) > 0 && !discarding {
			// Nothing reads past the pinned end again, so the fragment is lost.
			// While discarding, it belongs to an oversized line that is already
			// counted.
			obs.LogTornFinalLines.Inc()
			t.log.Warn("unterminated final line lost at rotation", "path", path, "bytes", len(carry))
		}
		if fed > p.committed {
			p.to = fed
			p.fed = true // the whole pinned range is now live
		} else {
			f.retire(p) // nothing recoverable was fed
		}
		return true
	}
	if remaining > 0 && errors.Is(lastErr, io.EOF) {
		// The source is shorter than the owed range, so the missing tail is
		// lost. End the segment at the last fed line, or it could never retire.
		obs.LogPrefixLost.Inc()
		t.log.Warn("rotated segment shorter than its checkpointed range; missing tail lost",
			"path", path, "committed", p.committed, "to", p.to, "fed", fed)
		if fed > p.committed {
			p.to = fed
		} else {
			f.retire(p) // nothing recoverable at all
		}
	}
	// The owed lines are live, so an entry that spans this segment may claim
	// its end (see segment.fed).
	p.fed = true
	return true
}

// findRotated opens the rotated-away file with p's identity in the log's target
// directory. An error matching os.ErrNotExist means the file is absent; any
// other says nothing about it.
func (t *Tailer) findRotated(f *file, p *segment) (*os.File, error) {
	if p.fp.Len == 0 && f.inodeReused(p) {
		return nil, os.ErrNotExist
	}
	dir := f.targetDir
	if dir == "" {
		target, err := filepath.EvalSymlinks(f.path)
		if err != nil {
			return nil, err
		}
		dir = filepath.Dir(target)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var failed error
	for _, de := range entries {
		fh, err := p.openIfMatch(filepath.Join(dir, de.Name()))
		if fh != nil {
			return fh, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			failed = err
		}
	}
	if failed != nil {
		return nil, failed
	}
	return nil, os.ErrNotExist
}

// inodeReused reports whether a later incarnation of the file has p's inode, so
// that p's own file must be gone. An unrelated file that took the inode is not
// noticed: without a fingerprint it is replayed as p.
func (f *file) inodeReused(p *segment) bool {
	return p.inode == f.inode || slices.ContainsFunc(f.segments, func(sg *segment) bool {
		return sg.id > p.id && sg.inode == p.inode
	})
}

// openIfMatch opens path if it holds the segment's incarnation; nil without an
// error means it holds another one.
func (p *segment) openIfMatch(path string) (*os.File, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || inodeOf(st) != p.inode {
		return nil, nil
	}
	fh, st, err := openRegular(path)
	if err != nil {
		return nil, err
	}
	// The name may have been taken by another file since the stat.
	if inodeOf(st) == p.inode {
		var same bool
		if same, err = p.fp.check(fh); same {
			return fh, nil
		}
	}
	_ = fh.Close()
	return nil, err
}
