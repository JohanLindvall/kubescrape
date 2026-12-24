// SPDX-License-Identifier: MIT

package tailer

// Line ingestion: physical-line splitting, the per-file rate limiter and the
// two-stage multiline pipeline (CRI rejoin, then trace joining).

import (
	"bytes"
	"context"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/multiline"
	"github.com/JohanLindvall/multiline/cri"
)

// maxGroupLines is the trace stage's retained-lines cap; further continuation
// lines are consumed but dropped.
const maxGroupLines = 512

// maxGroupBuffered bounds a never-completing group: endless continuation lines
// refresh its staleness stamp, so FlushBefore never fires and committed stays
// pinned at its start. Above maxGroupLines, so that a long but finite group is cut
// by the library as one entry instead of being split.
const maxGroupBuffered = 2 * maxGroupLines

// boundGroup force-flushes a stream's trace group at maxGroupBuffered. It must
// follow every trace-stage feed.
func (t *Tailer) boundGroup(ctx context.Context, f *file, st *streamState, key string) error {
	if len(st.live()) < maxGroupBuffered {
		return nil
	}
	return f.traces.Flush(ctx, key)
}

// newPipeline (re)creates the file's aggregation stages, discarding what the old
// ones buffered; the purge makes feedSegments re-read incomplete segments.
func (t *Tailer) newPipeline(f *file) {
	f.purgeSegmentFeeds()
	t.rebuildPipeline(f)
}

// rebuildPipeline is newPipeline without the segment purge. Only after the old
// stages were drained into the batch (stopPipeline): otherwise the segments would
// claim lines nothing re-feeds.
func (t *Tailer) rebuildPipeline(f *file) {
	if f.tail == 0 {
		// initFile issues a higher tail for a file restored with segments.
		f.newTail()
	}
	f.resetStreams()
	f.keyStdout = f.containerID + "/stdout"
	f.keyStderr = f.containerID + "/stderr"
	if f.source.containerd {
		f.stStdout = f.state(f.keyStdout)
		f.stStderr = f.state(f.keyStderr)
		f.stPlain = f.state(f.containerID) // non-CRI passthrough lines
	} else {
		f.stStdout, f.stStderr = nil, nil
		f.stPlain = f.state(plainKey)
	}

	ml := f.source.multiline
	if f.multiline != nil {
		ml = *f.multiline // pod annotation override
	}
	if ml {
		f.traces = multiline.New(t.traceEmitFunc(f),
			multiline.WithMaxBytes(t.cfg.MaxEntryBytes), multiline.WithMaxLines(maxGroupLines))
	} else {
		f.traces = nil
	}

	// Emission is synchronous inside Add/Flush*, so lastEnd is exactly the
	// emitted line's end.
	if f.source.containerd {
		f.criStage = cri.NewWithEmitter(t.criEmitFunc(f), multiline.WithMaxBytes(t.cfg.MaxEntryBytes))
	} else {
		f.criStage = nil
	}
}

const unmappedWarnEvery = 5 * time.Minute

// traceEmitFunc builds the trace stage's emission callback, mapping an entry back
// to its byte range through the stream's fifo. Entry.Lines counts cap-dropped
// lines too, so the pop covers every pushed item.
func (t *Tailer) traceEmitFunc(f *file) func(context.Context, multiline.Entry[time.Time]) error {
	return func(_ context.Context, e multiline.Entry[time.Time]) error {
		st := f.stateFor(e.Key)
		items := st.live()
		n := min(e.Lines, len(items)) // Lines > len(items) must not happen; defensive
		if n == 0 {
			// Unreachable while that contract holds. The body is lost and committed
			// will move past it, so count and log it.
			obs.LogEntriesUnmapped.Inc()
			if t.unmappedWarn.Allow(unmappedWarnEvery) {
				t.log.Warn("assembled log entry discarded: no buffered byte range to map it onto",
					"path", f.path, "key", e.Key, "lines", e.Lines,
					"note", "the multiline stage's line accounting disagrees with the tailer's; "+
						"records are being dropped un-exported. Further reports are suppressed for "+unmappedWarnEvery.String())
			}
			return nil
		}
		start, end := items[0].start, items[n-1].end
		truncated := e.Truncated
		for _, item := range items[:n] {
			truncated = truncated || item.cut
		}
		st.pop(n)
		t.emit(f, entry{
			time: e.Data, stream: st.stream, body: e.Text,
			truncated: truncated, match: e.Match, start: start, end: end,
		})
		return nil
	}
}

// criEmitFunc builds the CRI stage's emission callback. Every emission happens
// within the fed line's own AddParsed or a Flush* of an unclosed run, so
// runStart/lastEnd still describe the emitted run.
func (t *Tailer) criEmitFunc(f *file) cri.Emitter[pos] {
	return func(ctx context.Context, e cri.Entry[pos]) error {
		st := f.stateFor(e.Key)
		var start pos
		if st.hasRun {
			start = st.runStart
		} else {
			// An unclosed P-run flushes its lines one by one and the first spends
			// hasRun. The rest use their own feed-time position, not the current
			// tail: after a carried rotation the old segment would retire with lines
			// still buffered.
			start = e.Data
		}
		st.hasRun = false
		end := st.lastEnd
		if f.traces == nil {
			t.emit(f, entry{
				time: e.When, stream: st.stream, body: e.Line,
				truncated: e.Truncated, start: start, end: end,
			})
			return nil
		}
		st.push(logItem{start: start, end: end, cut: e.Truncated})
		if err := f.traces.AddAt(ctx, e.Key, e.Line, e.When, e.When); err != nil {
			return err
		}
		return t.boundGroup(ctx, f, st, e.Key)
	}
}

func (t *Tailer) emit(f *file, e entry) {
	e.file = f
	t.batch = append(t.batch, e)
}

// streamOf extracts the stream from a pipeline key; "" for passthrough lines.
func streamOf(key string) string {
	_, stream, _ := strings.CutLast(key, "/")
	return stream
}

// plainKey keys a plain file's single stream. It has no '/', so streamOf yields
// "".
const plainKey = "line"

// feedLine pushes one raw physical line spanning [start, end) into the pipeline.
// fedAt is the chunk's clock reading, for f.lastFed only: a plain line reads its
// own clock, which becomes the record's timestamp.
func (t *Tailer) feedLine(ctx context.Context, f *file, raw string, start, end int64, fedAt time.Time) {
	if !f.source.containerd {
		t.feedPlainLine(ctx, f, raw, start, end)
		return
	}
	st := f.stPlain // non-CRI passthrough
	l, ok := cri.Parse(raw)
	if ok {
		switch l.Stream {
		case "stdout":
			st = f.stStdout
		case "stderr":
			st = f.stStderr
		default:
			st = f.state(f.containerID + "/" + l.Stream)
		}
		// Both clocks, for the multi-line age-out in sweep. Stamped at feed time
		// because a buffered P fragment reaches no emission callback.
		f.lastLineTime, f.lastFed = l.Time, fedAt
	}
	seg := f.curSeg()
	startPos, endPos := pos{seg, start}, pos{seg, end}
	st.lastEnd = endPos
	if !st.hasRun {
		st.runStart, st.hasRun = startPos, true
		st.runBytes = 0
	}
	st.runBytes += end - start
	// Bound a never-completing run (P fragments, no F): it refreshes the age-out
	// stamps and pins the watermark. Flipping the tag to F makes the stage close it
	// inside this AddParsed; raw too, because with a run pending the stage
	// classifies by re-splitting raw.
	if ok && l.Partial && st.runBytes >= 2*int64(t.cfg.MaxEntryBytes) {
		raw = forceFinal(raw)
		l.Partial = false
	}
	// startPos, because the stage may emit this line under a newer tail id.
	if err := f.criStage.AddParsed(ctx, f.containerID, raw, l, ok, startPos); err != nil {
		t.log.Warn("log pipeline", "path", f.path, "error", err)
	}
}

// forceFinal rewrites a CRI "P" fragment as the "F" line that closes its run. A
// malformed line is returned unchanged rather than corrupted.
func forceFinal(raw string) string {
	i := strings.IndexByte(raw, ' ')
	if i < 0 {
		return raw
	}
	j := strings.IndexByte(raw[i+1:], ' ')
	if j < 0 {
		return raw
	}
	k := i + 1 + j + 1
	if k >= len(raw) || raw[k] != 'P' {
		return raw
	}
	b := []byte(raw)
	b[k] = 'F'
	return string(b)
}

// feedPlainLine feeds one line of a non-containerd file, stamped with the ingest
// time. Without a stage-1 buffer the fifo alone holds the watermark: push before
// feeding.
func (t *Tailer) feedPlainLine(ctx context.Context, f *file, raw string, start, end int64) {
	when := time.Now()
	seg := f.curSeg()
	endPos := pos{seg, end}
	// fedEnd() reads this to decide whether a rename records a segment; without
	// it, uncommitted plain lines are lost when their export fails.
	f.stPlain.lastEnd = endPos
	if f.traces == nil {
		t.emit(f, entry{time: when, body: raw, start: pos{seg, start}, end: endPos})
		return
	}
	f.stPlain.push(logItem{start: pos{seg, start}, end: endPos})
	// Here the two age-out clocks coincide.
	f.lastLineTime, f.lastFed = when, when
	if err := f.traces.AddAt(ctx, plainKey, raw, when, when); err != nil {
		t.log.Warn("log pipeline", "path", f.path, "error", err)
	}
	if err := t.boundGroup(ctx, f, f.stPlain, plainKey); err != nil {
		t.log.Warn("log pipeline", "path", f.path, "error", err)
	}
}

// stopPipeline drains both stages into the batch.
func (t *Tailer) stopPipeline(ctx context.Context, f *file) {
	if f.criStage != nil {
		_ = f.criStage.Stop(ctx)
	}
	if f.traces != nil {
		_ = f.traces.Stop(ctx)
	}
}

// oversizeSlack is the grace past MaxEntryBytes before an unterminated line's
// accumulated prefix is discarded.
const oversizeSlack = 4096

// overCap reports whether an unterminated line of n carried bytes must be
// discarded. consume and replaySegment must share this bound, or a replay feeds
// as a record what the live path discarded.
func (t *Tailer) overCap(n int) bool { return n > t.cfg.MaxEntryBytes+oversizeSlack }

// noteOversized counts one discarded oversized line. Call it on the first over-cap
// slab of a line only.
func (f *file) noteOversized() {
	obs.LogOversizedDropped.Inc()
	f.oversized++
}

// maxIdlePendingBytes caps the carry buffer a file keeps between reads, so one
// oversized line does not pin its memory. Two read chunks, the working set.
const maxIdlePendingBytes = 128 * 1024

// appendCompact appends one read chunk to a carry buffer consumed by re-slicing
// (rem is the unconsumed tail of base's array). It moves rem to the front first,
// since appending to rem would allocate per read. The caller keeps
// buf[:0:cap(buf)] as the next base.
func appendCompact(base, rem, chunk []byte) []byte {
	buf := append(base[:0], rem...) // in-place when it aliases
	return append(buf, chunk...)
}

func (f *file) appendPending(chunk []byte) {
	buf := appendCompact(f.pendingBase, f.pending, chunk)
	f.pendingBase = buf[:0:cap(buf)]
	f.pending = buf
}

// ingestChunk consumes one read chunk, returning consume's rewound verdict.
func (t *Tailer) ingestChunk(ctx context.Context, f *file, chunk []byte, draining bool) bool {
	obs.LogBytes.Add(float64(len(chunk)))
	f.appendPending(chunk)
	f.readPos += int64(len(chunk))
	if t.consume(ctx, f, draining) {
		return true
	}
	if len(f.pending) == 0 && cap(f.pendingBase) > maxIdlePendingBytes {
		f.pending, f.pendingBase = nil, nil
	}
	return false
}

// consume splits pending bytes into physical lines and feeds the pipeline. It
// reports whether a flush failed and rewound the file; the caller must then stop
// this pass, because the fd was seeked back.
//
// draining marks passes that read a doomed source to its end. They bypass the rate
// limit, since pausing would lose the remainder with the fd, and never flush here:
// a rewind would purge state the caller's rotation sequence still needs.
func (t *Tailer) consume(ctx context.Context, f *file, draining bool) bool {
	// In pure-drop mode only this call can move the frontier.
	defer f.absorbSkipped()
	// One clock read per chunk: time.Now() is measurable per line.
	fedAt := time.Now()
	for {
		i := bytes.IndexByte(f.pending, '\n')
		if i < 0 {
			if t.overCap(len(f.pending)) {
				f.lineStart += int64(len(f.pending))
				f.pending = f.pending[:0]
				// The rest of the line, up to its newline, belongs to it: it
				// is neither a record nor counted again.
				if !f.discarding {
					f.noteOversized()
				}
				f.discarding = true
			}
			return false
		}
		if f.discarding {
			// Before the rate limiter: this is not a line, and drop mode would
			// leave f.discarding set and swallow the next good one.
			f.pending = f.pending[i+1:]
			f.lineStart += int64(i + 1)
			f.discarding = false
			// A checkpoint may name this offset, never a mid-line one.
			f.skipEnd = f.lineStart
			continue
		}
		if i == 0 {
			// A blank line produces no record. Before the rate limiter: it must
			// not spend a token or pause the file. Clearing f.limited is
			// defensive: a pause leaves a non-blank line first.
			f.limited = false
			f.pending = f.pending[1:]
			f.lineStart++
			f.skipEnd = f.lineStart
			continue
		}
		if !draining && !t.allowLine(f, fedAt) {
			if !t.cfg.RateDrop {
				if !f.limited {
					f.limited = true
					t.rateLimitedCounter().Inc()
				}
				return false
			}
			f.pending = f.pending[i+1:]
			f.lineStart += int64(i + 1)
			f.skipEnd = f.lineStart
			t.rateLimitedCounter().Inc()
			continue
		}
		f.limited = false
		line := f.pending[:i]
		start := f.lineStart
		f.pending = f.pending[i+1:]
		f.lineStart += int64(i + 1)
		t.feedLine(ctx, f, string(line), start, f.lineStart, fedAt)
		// Per line, or a backlog overshoots BatchSize many times over.
		batched := len(t.batch)
		if !draining && t.maybeFlush(ctx, f) {
			return true
		}
		if len(t.batch) < batched {
			// A flush ran and may have blocked. Re-stamp, or sweep would read
			// the file as idle and tear its buffered groups.
			fedAt = time.Now()
		}
	}
}

// allowLine takes one token from the file's rate-limit bucket, refilling it first.
// Always true when rate limiting is off.
func (t *Tailer) allowLine(f *file, now time.Time) bool {
	if t.cfg.RateLimit <= 0 {
		return true
	}
	if f.lastRefill.IsZero() {
		f.tokens = t.cfg.RateBurst
	} else {
		f.tokens = min(t.cfg.RateBurst, f.tokens+now.Sub(f.lastRefill).Seconds()*t.cfg.RateLimit)
	}
	f.lastRefill = now
	if f.tokens < 1 {
		return false
	}
	f.tokens--
	return true
}
