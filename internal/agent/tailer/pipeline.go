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

// maxGroupBuffered bounds a never-completing group. Endless continuation lines
// keep refreshing the group's staleness stamp, so FlushBefore never fires, the
// offset FIFO grows and `committed` stays pinned at the group's start. feedLine
// bounds the stage-1 equivalent by bytes. Above maxGroupLines, so that a long but
// finite group is cut by the library as one entry instead of being split.
const maxGroupBuffered = 2 * maxGroupLines

// boundGroup force-flushes a stream's trace group at maxGroupBuffered. It must
// follow every trace-stage feed.
func (t *Tailer) boundGroup(ctx context.Context, f *file, st *streamState, key string) error {
	if len(st.live()) < maxGroupBuffered {
		return nil
	}
	return f.traces.Flush(ctx, key)
}

// newPipeline (re)creates the file's aggregation stages, discarding whatever
// the old ones buffered; the purge makes feedSegments re-read incomplete
// segments before the current inode.
func (t *Tailer) newPipeline(f *file) {
	f.purgeSegmentFeeds()
	t.rebuildPipeline(f)
}

// rebuildPipeline is newPipeline without the segment purge. Only correct after
// the old stages were drained into the batch (stopPipeline); if they were
// discarded, the segments would claim lines nothing re-feeds.
func (t *Tailer) rebuildPipeline(f *file) {
	if f.tail == 0 {
		// First pipeline for this file. initFile issues a higher tail
		// for a file restored from a checkpoint, above its loaded
		// segments' ids.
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
	// end offset of the emitted line's last fragment.
	if f.source.containerd {
		f.criStage = cri.NewWithEmitter(t.criEmitFunc(f), multiline.WithMaxBytes(t.cfg.MaxEntryBytes))
	} else {
		f.criStage = nil
	}
}

// unmappedWarnEvery throttles Tailer.unmappedWarn.
const unmappedWarnEvery = 5 * time.Minute

// traceEmitFunc builds the trace stage's emission callback: it maps an emitted
// entry back to its byte range through the stream's offset FIFO. Entry.Lines
// counts cap-dropped lines too (a multiline contract), so the pop covers every
// pushed item exactly.
func (t *Tailer) traceEmitFunc(f *file) func(context.Context, multiline.Entry[time.Time]) error {
	return func(_ context.Context, e multiline.Entry[time.Time]) error {
		st := f.stateFor(e.Key)
		items := st.live()
		n := min(e.Lines, len(items)) // Lines > len(items) must not happen; defensive
		if n == 0 {
			// Unreachable while that contract holds. The body is
			// lost and `committed` will move past its bytes, so it
			// must be counted and logged.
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

// criEmitFunc builds the CRI stage's emission callback: it resolves the line's
// byte range and emits it or hands it to the trace stage. Every emission
// happens within the fed line's own AddParsed or a Flush* of an unclosed run,
// so runStart/lastEnd still describe the emitted run.
func (t *Tailer) criEmitFunc(f *file) cri.Emitter[pos] {
	return func(ctx context.Context, e cri.Entry[pos]) error {
		st := f.stateFor(e.Key)
		var start pos
		if st.hasRun {
			start = st.runStart
		} else {
			// An unclosed P-run flushes its retained lines one by
			// one and the first spends hasRun; the rest use their
			// own feed-time position. Do not stamp the current
			// tail: after a carried rotation it is newer than the
			// bytes, and the old segment would retire with lines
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

// emit appends one completed entry to the batch.
func (t *Tailer) emit(f *file, e entry) {
	e.file = f
	t.batch = append(t.batch, e)
}

// streamOf extracts the stream from a pipeline key ("<id>/<stream>"); "" for
// non-CRI passthrough lines.
func streamOf(key string) string {
	_, stream, _ := strings.CutLast(key, "/")
	return stream
}

// plainKey keys a plain file's single stream. It has no '/', so streamOf yields
// "".
const plainKey = "line"

// feedLine pushes one raw physical line spanning [start, end) into the
// pipeline. fedAt is the whole chunk's clock reading and only becomes
// f.lastFed; the plain path reads its own clock because there it is the
// record's timestamp.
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
		// The multi-line age-out needs both clocks: sweep uses the
		// newest log timestamp while lines arrive and the wall clock
		// once they stop. A wall-clock cutoff alone tears buffered runs
		// during a backlog catch-up. Stamped at feed time because a
		// buffered P fragment reaches no emission callback.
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
	// Bound a never-completing run (P fragments, no F): it refreshes the
	// age-out stamps, never reaches boundGroup, and pins the watermark at
	// runStart. Flipping the tag to F makes the stage close the run itself,
	// inside this AddParsed. The raw line must be rewritten too: with a run
	// pending the stage classifies by re-splitting raw.
	if ok && l.Partial && st.runBytes >= 2*int64(t.cfg.MaxEntryBytes) {
		raw = forceFinal(raw)
		l.Partial = false
	}
	// The payload is the segment-qualified start: the stage may emit this
	// line after a carried rotation, under a newer tail id.
	if err := f.criStage.AddParsed(ctx, f.containerID, raw, l, ok, startPos); err != nil {
		t.log.Warn("log pipeline", "path", f.path, "error", err)
	}
}

// forceFinal rewrites a CRI "P" fragment as the "F" line that closes its run. A
// malformed line is returned unchanged: the wedge is preferable to corrupting a
// record.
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

// feedPlainLine feeds one line of a non-containerd file. The record timestamp
// is the ingest time. There is no stage-1 buffer, so the fifo alone holds the
// watermark: push before feeding.
func (t *Tailer) feedPlainLine(ctx context.Context, f *file, raw string, start, end int64) {
	when := time.Now()
	seg := f.curSeg()
	endPos := pos{seg, end}
	// A rename rotation reads this through fedEnd() to decide whether to
	// record a segment; without it fed but uncommitted plain lines are lost
	// when their export fails.
	f.stPlain.lastEnd = endPos
	if f.traces == nil {
		t.emit(f, entry{time: when, body: raw, start: pos{seg, start}, end: endPos})
		return
	}
	f.stPlain.push(logItem{start: pos{seg, start}, end: endPos})
	// A plain line's time is its feed time, so the two age-out clocks
	// coincide.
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

// noteOversized counts one discarded oversized line, in total and for this
// file. Call it on the first over-cap slab of a line only, from the live path
// and the segment replay alike.
func (f *file) noteOversized() {
	obs.LogOversizedDropped.Inc()
	f.oversized++
}

// maxIdlePendingBytes caps the carry buffer a file keeps between reads, so that
// one oversized line does not pin its memory for the file's life. Two read
// chunks, the steady-state working set.
const maxIdlePendingBytes = 128 * 1024

// appendCompact appends one read chunk to a carry buffer consumed by re-slicing
// (rem is the unconsumed tail of base's array). It moves rem to the front
// first; appending to rem directly would allocate per read. The caller keeps
// buf[:0:cap(buf)] as the next base.
func appendCompact(base, rem, chunk []byte) []byte {
	buf := append(base[:0], rem...) // in-place when it aliases
	return append(buf, chunk...)
}

// appendPending appends one read chunk to the file's carry buffer.
func (f *file) appendPending(chunk []byte) {
	buf := appendCompact(f.pendingBase, f.pending, chunk)
	f.pendingBase = buf[:0:cap(buf)]
	f.pending = buf
}

// ingestChunk accounts one read chunk and consumes it, returning consume's
// rewound verdict.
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
// reports whether a mid-loop flush failed and rewound the file; the caller must
// then stop this pass, because the fd was seeked back.
//
// draining marks passes that read a doomed source to its end. They bypass the
// rate limit, since pausing would lose the remainder with the fd, and never
// flush here: a rewind would purge state the caller's rotation or restart
// sequence still needs.
func (t *Tailer) consume(ctx context.Context, f *file, draining bool) bool {
	// In pure-drop mode nothing is fed, so no flush runs for this file and
	// only this call can move the frontier.
	defer f.absorbSkipped()
	// One clock read per chunk, not per line: time.Now() is measurable on
	// this path, and sweep's idle test needs no finer resolution.
	fedAt := time.Now()
	for {
		i := bytes.IndexByte(f.pending, '\n')
		if i < 0 {
			if t.overCap(len(f.pending)) {
				f.lineStart += int64(len(f.pending))
				f.pending = f.pending[:0]
				// The rest of the line, up to its newline,
				// belongs to it: without this flag it would be
				// exported as a garbage record, and the line
				// counted once per slab.
				if !f.discarding {
					f.noteOversized()
				}
				f.discarding = true
			}
			return false
		}
		if f.discarding {
			// The newline ends the discard window. Before the rate
			// limiter: this is not a line, so it must not spend a
			// token, and drop mode would leave f.discarding set and
			// swallow the next good line.
			f.pending = f.pending[i+1:]
			f.lineStart += int64(i + 1)
			f.discarding = false
			// The first offset past the oversized line that a
			// checkpoint may name; a mid-line offset never is.
			f.skipEnd = f.lineStart
			continue
		}
		if i == 0 {
			// A blank line produces no record, so no entry commits
			// its byte. Before the rate limiter: it must not spend
			// a token, pause the file or count as a dropped line.
			// Clearing f.limited is defensive: a pause leaves a
			// non-blank line at pending[0] (pinned by
			// FuzzIngestChunk).
			f.limited = false
			f.pending = f.pending[1:]
			f.lineStart++
			f.skipEnd = f.lineStart
			continue
		}
		if !draining && !t.allowLine(f, fedAt) {
			if !t.cfg.RateDrop {
				// Pause: keep pending, stop reading until tokens
				// refill.
				if !f.limited {
					f.limited = true
					t.rateLimitedCounter().Inc()
				}
				return false
			}
			// Drop: discard the line, keep consuming.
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
		// Checked per line, not per sweep, or a backlog overshoots
		// BatchSize many times over.
		batched := len(t.batch)
		if !draining && t.maybeFlush(ctx, f) {
			return true
		}
		if len(t.batch) < batched {
			// A flush ran and may have blocked for its retries.
			// Re-stamp, or sweep would read the file as idle and
			// tear its buffered groups
			// (TestLastFedIsRestampedAfterAMidChunkFlush).
			fedAt = time.Now()
		}
	}
}

// allowLine takes one token from the file's rate-limit bucket, refilling it
// first. Always true when rate limiting is off. now is consume's per-chunk
// reading, to avoid a clock read per line.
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
