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

// feedSegments feeds the unfinished segments' owed ranges into the pipeline, oldest
// first, before anything newer. Lines are fed under their segment's id, so that
// their commits reach that segment.
func (t *Tailer) feedSegments(ctx context.Context, f *file) {
	if f.replayDone() {
		return
	}
	// A clone, because retire compacts f.segments in place.
	allDone := true
	for _, sg := range slices.Clone(f.segments) {
		if sg.fed {
			continue // its lines are live: reading them again would deliver them twice
		}
		f.feeding = sg.id
		gen, progressBefore := f.rewindGen, max(sg.fedTo, sg.skipTo)
		if t.replaySegment(ctx, f, sg) {
			sg.stalledSince = time.Time{}
			continue
		}
		allDone = false
		t.chargeStall(f, sg, gen, progressBefore)
		// A later segment's lines must not precede this one's remainder.
		break
	}
	f.feeding = 0
	// A segment marked fed is not replayed again, so one failure keeps the flag off.
	f.segmentsFed = allDone
}

// chargeStall gives up on a segment whose source stays unreadable: the live tail is
// gated behind the replay, so a permanent error would stop the file's collection.
// Feeding, discarding part of an oversized line, and a rewind count as progress.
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

// openSegmentSource returns a readable handle for a segment: the retained fd, or the
// rotated file found by name.
//
// A source that no longer exists is counted and the segment retired, since it could
// never commit. retired is false for a transient failure, which keeps the segment
// for another sweep.
func (t *Tailer) openSegmentSource(f *file, p *segment) (fh *os.File, path string, closeFh func(), ok, retired bool) {
	if p.fd != nil {
		return p.fd, f.path, func() {}, true, false
	}
	opened, err := t.findRotated(f, p)
	if errors.Is(err, os.ErrNotExist) {
		obs.LogPrefixLost.Inc()
		// The counter only counts segments. to is -1 when the end is unknown.
		t.log.Warn("rotated segment source not found; its lines are lost",
			"path", f.path, "inode", p.inode, "committed", p.committed, "to", p.to)
		f.retire(p)
		return nil, "", nil, false, true
	}
	if err != nil {
		// The file may still be there.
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
	// carryBase is the reused backing array of carry (see file.pendingBase).
	var carry, carryBase []byte
	cur := from
	// fed is the end of the last fed line, the only offset commits can reach. Not
	// from, which may lie inside a discarded line.
	fed := max(p.committed, p.fedTo)
	var lastErr error
	// Or the rest of an oversized line would be fed as a record.
	discarding := p.discarding
	buf := t.scratch()
	// Bounded per sweep: an open-ended segment may be large.
	budget := int64(t.cfg.MaxBytesPerSweep)
	// A pass that spends the budget mid-line reads on until that line is fed or a
	// part of it discarded, or a line longer than the budget would never progress.
	// overrunFrom is the frontier at that moment; passing it ends the overrun.
	overrun := false
	var overrunFrom int64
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
					// Bound the incomplete line as consume does.
					if t.overCap(len(carry)) {
						cur += int64(len(carry))
						carry = carry[:0]
						// Once per line, not per discarded part or pass.
						if !discarding {
							f.noteOversized()
						}
						discarding = true
						// Before the flush below, whose failure zeroes the frontier.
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
		// Not a whole rotated file in one payload.
		if t.maybeFlush(ctx, f) {
			// The failed flush purged what this pass fed. Reading on would let later
			// lines commit past that prefix.
			return false
		}
	}
	if lastErr == nil && remaining > 0 {
		return false // the budget is spent, short of the end
	}
	if lastErr != nil && !errors.Is(lastErr, io.EOF) {
		// Or the completion below would take the error for EOF and lose the
		// remainder uncounted.
		t.log.Warn("reading rotated segment", "path", path, "error", lastErr)
		return false
	}
	if p.to < 0 {
		// Pin the end at the last fed line: nothing past it can commit.
		if len(carry) > 0 && !discarding {
			// Nothing reads past the pinned end again. While discarding, the
			// fragment belongs to an oversized line that is already counted.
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
		// The missing tail is lost. End the segment at the last fed line, or it could
		// never retire.
		obs.LogPrefixLost.Inc()
		t.log.Warn("rotated segment shorter than its checkpointed range; missing tail lost",
			"path", path, "committed", p.committed, "to", p.to, "fed", fed)
		if fed > p.committed {
			p.to = fed
		} else {
			f.retire(p) // nothing recoverable at all
		}
	}
	// See segment.fed.
	p.fed = true
	return true
}

// findRotated opens the rotated-away file with p's identity in the log's target
// directory. Only os.ErrNotExist means the file is absent.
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

// inodeReused reports whether a later incarnation of the file has p's inode, so that
// p's own file must be gone. Accepted: an unrelated file that took the inode is not
// noticed, and without a fingerprint is replayed as p.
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
