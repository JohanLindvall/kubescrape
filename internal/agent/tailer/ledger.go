// SPDX-License-Identifier: MIT

package tailer

// The byte-offset durability accounting, which decides how far the checkpoint
// may safely advance.

import (
	"os"
	"slices"
	"time"
)

// pos is a byte position qualified by the segment (file incarnation) it lives
// in, so offsets stay unambiguous across rotations. Segment ids are monotonic
// per file; the live file is the tail segment.
type pos struct {
	seg int
	off int64
}

// less orders positions in stream order.
func (p pos) less(q pos) bool { return p.seg < q.seg || (p.seg == q.seg && p.off < q.off) }

// logItem is one buffered logical line's offset range; cut marks a line the CRI
// stage truncated at MaxEntryBytes.
type logItem struct {
	start, end pos
	cut        bool
}

// ledger is one file's offset accounting across its two pipeline stages; it is
// embedded in file.
//
// The checkpoint must never advance past watermark(), the lowest position still
// buffered, or a crash skips un-exported lines. The multiline package hands the
// emitter only the first line's payload, so a group's end offset comes from
// popping Entry.Lines items off the stream's fifo.
//
// A group straddling a rename rotation is carried into the new inode; its old
// lines commit to their own segment, never to the new tail. segments (oldest
// first, checkpointed) are the rotated-away incarnations still owed. While
// segmentsFed is false their ranges are re-read before the new inode.
type ledger struct {
	streams []*streamState

	// segSeq issues segment ids; tail is the live file's. A
	// truncation-style restart starts a new tail without recording the old
	// segment, and batch entries naming the dead id commit nothing.
	segSeq      int
	tail        int
	segments    []*segment
	segmentsFed bool
	// feeding is the segment id a replay is feeding under; 0 means the
	// tail.
	feeding int
}

// curSeg is the segment id for bytes being fed right now.
func (l *ledger) curSeg() int {
	if l.feeding != 0 {
		return l.feeding
	}
	return l.tail
}

// fedEnd returns the last fed line boundary of the tail, floored at committed.
// Skipped bytes past it (a torn fragment, blank, rate-dropped or oversized
// lines) never commit through an entry, so completion conditions (segment `to`,
// goneEnd) must compare against this, never readPos.
func (f *file) fedEnd() int64 {
	end := f.committed
	for _, st := range f.streams {
		if st.lastEnd.seg == f.tail && st.lastEnd.off > end {
			end = st.lastEnd.off
		}
	}
	return end
}

// absorbSkipped advances `committed` across bytes that were read but never fed
// (file.skipEnd), which no entry can commit. fedEnd() == committed proves no
// tail line is still buffered or in the unflushed batch: either would keep a
// lastEnd above committed.
func (f *file) absorbSkipped() {
	if f.skipEnd > f.committed && f.fedEnd() == f.committed {
		f.committed = f.skipEnd
	}
}

// streamState is the offset accounting for one pipeline key
// ("<containerID>/<stream>"). lastEnd is the end of the newest line fed;
// runStart is the start of the pending stage-1 run, valid while hasRun.
type streamState struct {
	key      string
	stream   string
	lastEnd  pos
	runStart pos
	hasRun   bool
	// runBytes counts the bytes of the current stage-1 run, which feedLine
	// bounds. A count, because offsets cannot be subtracted across a
	// carried rotation.
	runBytes int64

	// fifo holds the logical lines buffered in stage 2; the live ones are
	// fifo[fifoHead:]. Popping advances fifoHead rather than re-slicing,
	// which would lose the array's front and allocate per line.
	fifo     []logItem
	fifoHead int
}

// live are the buffered items still awaiting emission.
func (st *streamState) live() []logItem { return st.fifo[st.fifoHead:] }

func (st *streamState) push(it logItem) { st.fifo = append(st.fifo, it) }

// pop discards the first n live items. A drained fifo resets to the base of its
// array, so the steady state never allocates.
func (st *streamState) pop(n int) {
	st.fifoHead += n
	if st.fifoHead >= len(st.fifo) {
		st.fifo = st.fifo[:0]
		st.fifoHead = 0
	}
}

// state returns the key's stream state, creating it on first use. Per-line code
// should use the pointers cached on the file.
func (l *ledger) state(key string) *streamState {
	for _, st := range l.streams {
		if st.key == key {
			return st
		}
	}
	st := &streamState{key: key, stream: streamOf(key)}
	l.streams = append(l.streams, st)
	return st
}

// resetStreams clears the per-stream states. Callers must re-derive any cached
// state pointers (rebuildPipeline does).
func (l *ledger) resetStreams() { l.streams = nil }

// purgeSegmentFeeds records that the pipeline's lines were discarded unemitted,
// so incomplete segments are re-read from committed before the new inode. Not
// for a drained pipeline, whose lines are still live.
func (l *ledger) purgeSegmentFeeds() {
	l.segmentsFed = false
	// skipTo/discarding must reset with fedTo: resuming at skipTo would
	// lose the purged lines below it.
	for _, sg := range l.segments {
		sg.fed = false
		sg.fedTo = 0
		sg.skipTo, sg.discarding = 0, false
	}
}

// newTail starts a fresh tail segment.
func (l *ledger) newTail() {
	l.segSeq++
	l.tail = l.segSeq
}

// segmentByID resolves a recorded segment; nil for the tail and for dead ids
// (retired or truncated away).
func (l *ledger) segmentByID(id int) *segment {
	for _, s := range l.segments {
		if s.id == id {
			return s
		}
	}
	return nil
}

// committedIn resolves the commit frontier of segment id seg; ok=false for a
// dead id, which has nothing left to commit.
func (f *file) committedIn(seg int) (int64, bool) {
	if seg == f.tail {
		return f.committed, true
	}
	if s := f.segmentByID(seg); s != nil {
		return s.committed, true
	}
	return 0, false
}

// segment is a rotated-away file incarnation whose byte range is not yet fully
// committed.
type segment struct {
	id    int
	inode uint64
	fp    fingerprint
	// fed reports whether the owed range is live (in the pipeline or the
	// unflushed batch), so an entry traversing the segment covers it
	// through `to`. Per segment, because the file-level segmentsFed stays
	// false until the whole replay pass finishes (see proposeCandidates). A
	// segment restored from a checkpoint, or recorded with its end unread,
	// is unfed until replayed.
	fed bool
	// [committed, to) is the range still owed; the segment retires once
	// committed reaches to. A negative to is open-ended: the end was never
	// read, and replaySegment pins it at EOF.
	committed, to int64
	// fedTo is the replay's feed progress. A resumed pass starts at
	// max(committed, fedTo, skipTo): re-feeding a P fragment the pipeline
	// still buffers would duplicate it inside one record. It describes
	// pipeline state, so it is not checkpointed and a purge zeroes it.
	fedTo int64
	// skipTo is the replay's discard progress: the end of an oversized
	// line's already-discarded prefix, so a resumed pass does not re-read
	// it forever. Separate from fedTo because `to` may be pinned from
	// fedTo, and no entry can commit a mid-line offset. discarding says
	// skipTo sits mid-line: the rest, up to the newline, is not a record.
	//
	// Neither is checkpointed. Reset both together: skipTo alone would feed
	// the line's tail as a record, discarding alone would swallow the next
	// good line.
	skipTo     int64
	discarding bool
	// stalledSince is when the replay last stopped making progress (see
	// chargeStall); zero while advancing. It bounds how long the live tail
	// stays gated behind a source that will not open.
	stalledSince time.Time
	// fd is the rotated inode's still-open handle, kept because the runtime
	// may unlink the file, after which findRotated cannot resolve it by
	// name. nil after a restart or over maxCarriedFds.
	fd *os.File
}

// maxCarriedFds bounds the rotated-inode fds one file holds across an outage
// (see reopen).
const maxCarriedFds = 4

func (f *file) retainedFds() int {
	n := 0
	for _, s := range f.segments {
		if s.fd != nil {
			n++
		}
	}
	return n
}

// retire closes a segment's fd and drops it from the list. Only for a segment
// that is fully committed or given up on: the fd may be the last handle to an
// unlinked inode.
func (f *file) retire(s *segment) {
	if s.fd != nil {
		_ = s.fd.Close()
		s.fd = nil
	}
	f.segments = slices.DeleteFunc(f.segments, func(x *segment) bool { return x == s })
}

// closeSegments releases every segment unconditionally.
func (f *file) closeSegments() {
	for _, s := range f.segments {
		if s.fd != nil {
			_ = s.fd.Close()
			s.fd = nil
		}
	}
	f.segments = nil
}

// watermark returns the lowest position still buffered in the pipeline;
// committed offsets must not advance past it.
func (l *ledger) watermark() (pos, bool) {
	var wm pos
	found := false
	lower := func(v pos) {
		if !found || v.less(wm) {
			wm, found = v, true
		}
	}
	for _, st := range l.streams {
		if st.hasRun {
			lower(st.runStart)
		}
		if live := st.live(); len(live) > 0 {
			lower(live[0].start)
		}
	}
	return wm, found
}
