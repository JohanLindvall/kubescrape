// SPDX-License-Identifier: MIT

package tailer

// The byte-offset durability accounting, which decides how far the checkpoint
// may safely advance.

import (
	"os"
	"slices"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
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
// embedded in file. It owns the commit frontiers of the live file and of the segments:
//
//   - restore resumes at a stored position;
//   - lines are fed (streamState) or skipped, and absorbSkipped passes the frontier over
//     the skipped ones;
//   - claim and settle commit an export;
//   - newIncarnation, rotate and rotateUnread say that the path has other content;
//   - discardLive and rewindTail say that what is not committed is read again.
//
// It does no I/O.
//
// The checkpoint must never advance past watermark(), the lowest position still
// buffered, or a crash skips un-exported lines. The multiline package hands the
// emitter only the first line's payload, so a group's end offset comes from
// popping Entry.Lines items off the stream's fifo.
//
// A group straddling a rename rotation is carried into the new inode; its old
// lines commit to their own segment, never to the new tail. segments (oldest
// first, checkpointed) are the rotated-away incarnations still owed. While
// segmentsFed is false, the ranges of those not fed are re-read before the new inode.
type ledger struct {
	streams []*streamState

	// committed is the tail's commit frontier.
	committed int64
	// skipEnd is the end of the newest skipped line. absorbSkipped moves committed
	// past a trailing run of them; otherwise a restart would re-deliver dropped lines.
	skipEnd int64
	// exportedHighs are the ends of exported entries whose commit was withheld by
	// a group still buffered on another stream; the next settle offers them again.
	// Keyed by segment id: a single maximum would lose an older segment's high,
	// and that segment could then never retire.
	exportedHighs map[int]int64

	// segSeq issues segment ids; tail is the live file's. A truncation starts a
	// new tail without recording the old segment, and batch entries naming the
	// dead id commit nothing.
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

// frontier returns the tail's commit frontier.
func (l *ledger) frontier() int64 { return l.committed }

// fedEnd returns the last fed line boundary of the tail, floored at committed.
// Skipped bytes past it (a torn fragment, blank, rate-dropped or oversized
// lines) never commit through an entry, so completion conditions (segment `to`,
// goneEnd) must compare against this, never readPos.
func (l *ledger) fedEnd() int64 {
	end := l.committed
	for _, st := range l.streams {
		if st.lastEnd.seg == l.tail && st.lastEnd.off > end {
			end = st.lastEnd.off
		}
	}
	return end
}

// rewindTail forgets the lines skipped past the tail's frontier and returns the frontier,
// from where the tail is to be read again. A stale skipEnd would let absorbSkipped move
// committed over lines that are about to be fed.
func (l *ledger) rewindTail() int64 {
	l.skipEnd = 0
	return l.committed
}

// skip records the end of a line that was read but is not fed: rate-dropped, blank or
// oversized. end must be a line boundary, never a position inside an unfinished
// oversized line, or a restart could resume mid-line.
func (l *ledger) skip(end int64) { l.skipEnd = end }

// absorbSkipped advances committed across skipped lines, which no entry can commit.
// fedEnd() == committed proves that no tail line is still buffered or unflushed.
func (l *ledger) absorbSkipped() {
	if l.skipEnd > l.committed && l.fedEnd() == l.committed {
		l.committed = l.skipEnd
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
	// runBytes counts the bytes of the current stage-1 run, which feedLine bounds;
	// offsets cannot be subtracted across a carried rotation.
	runBytes int64

	// fifo holds the logical lines buffered in stage 2; the live ones are
	// fifo[fifoHead:]. Popping advances fifoHead rather than re-slicing,
	// which would lose the array's front and allocate per line.
	fifo     []logItem
	fifoHead int
}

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

// resetStreams clears the per-stream states. Callers must re-derive cached state
// pointers.
func (l *ledger) resetStreams() { l.streams = nil }

// discardLive records that the pipeline's lines were discarded unemitted, so that
// everything past the frontiers is read again, the segments before the tail. Not for
// a drained pipeline, whose lines are still live.
func (l *ledger) discardLive() {
	l.resetStreams()
	// The re-read claims these again. The tail id stays the same, so if the content
	// were replaced in place now, a stale high would commit unexported bytes.
	l.exportedHighs = nil
	l.skipEnd = 0
	l.segmentsFed = false
	// skipTo/discarding must reset with fedTo: resuming at skipTo would
	// lose the purged lines below it.
	for _, sg := range l.segments {
		sg.fed = false
		sg.fedTo = 0
		sg.skipTo, sg.discarding = 0, false
	}
}

// replayDone reports whether no segment is left to replay, so that the tail may be fed.
func (l *ledger) replayDone() bool { return len(l.segments) == 0 || l.segmentsFed }

// restore resumes at a stored position: the offset in the live file, and the ranges
// still owed of rotated-away ones, oldest first.
func (l *ledger) restore(off int64, pending []positions.Prefix) {
	for _, p := range pending {
		l.segSeq++
		l.segments = append(l.segments, &segment{
			id:        l.segSeq,
			inode:     p.Inode,
			fp:        fingerprint{Len: p.FingerprintLen, Hash: p.FingerprintHash},
			committed: p.From,
			to:        p.To,
		})
	}
	l.newIncarnation()
	l.committed = off
}

// newIncarnation starts a new tail at offset 0, for a path whose content was replaced.
// The old tail is gone with its content, so entries naming it commit nothing. The
// pipeline's lines stay live.
func (l *ledger) newIncarnation() {
	l.segSeq++
	l.tail = l.segSeq
	l.committed = 0
	l.skipEnd = 0
}

// rotate is newIncarnation for a file that was renamed away. If the old tail still owes
// lines, it is recorded as a segment and returned, for the caller to attach the file.
// drained reports whether the file was read to its end.
//
// Withheld commits are kept, because the old tail's belong to that segment.
func (l *ledger) rotate(inode uint64, fp fingerprint, drained bool) *segment {
	// Not the read position: bytes never fed never commit, and the segment could then
	// never retire.
	end := l.fedEnd()
	var sg *segment
	if !drained {
		// The replay pins the end at EOF. fedTo keeps it from delivering twice what
		// was fed. After a flush failure fedEnd is back at committed.
		sg = l.record(&segment{inode: inode, fp: fp, fedTo: end, to: -1})
	} else if end > l.committed {
		// The rotated file is the only copy of [committed, end) if the export fails.
		sg = l.record(&segment{inode: inode, fp: fp, to: end, fed: true})
	}
	l.newIncarnation()
	return sg
}

// rotateUnread is rotate for a file of which nothing past the frontier was read.
func (l *ledger) rotateUnread(inode uint64, fp fingerprint) {
	l.record(&segment{inode: inode, fp: fp, to: -1})
	l.newIncarnation()
}

// record makes sg the tail's segment. Older segments keep their feed state: what was
// live still is, and after a failed export their lines are not.
func (l *ledger) record(sg *segment) *segment {
	l.segmentsFed = l.replayDone() && sg.fed
	sg.id, sg.committed = l.tail, l.committed
	l.segments = append(l.segments, sg)
	return sg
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

// committedIn resolves the commit frontier of segment id seg; ok=false for a dead
// id.
func (l *ledger) committedIn(seg int) (int64, bool) {
	if seg == l.tail {
		return l.committed, true
	}
	if s := l.segmentByID(seg); s != nil {
		return s.committed, true
	}
	return 0, false
}

// claims are the positions one export covers in one file, by segment id. A position in
// a dead segment commits nothing.
type claims map[int]int64

// claim adds one entry to c. Segments the entry traversed are claimed through their
// recorded end, but only when fed: a budget-cut replay leaves part of one unread, and
// committing it would lose those lines. Test segment.fed, not segmentsFed, which is
// false during every mid-replay flush: the claim is never offered again, so the segment
// could not retire.
func (l *ledger) claim(c claims, start, end pos) {
	if end.off > c[end.seg] {
		c[end.seg] = end.off
	}
	if start.seg != end.seg {
		for _, sg := range l.segments {
			if sg.id >= start.seg && sg.id < end.seg && sg.fed && sg.to > c[sg.id] {
				c[sg.id] = sg.to
			}
		}
	}
}

// settle commits what a delivered or permanently rejected export claimed, as far as
// nothing before it is still buffered. It returns the segments this completes, whose
// files the caller must close. It adds the withheld positions of earlier exports to c.
func (l *ledger) settle(c claims) (retired []*segment) {
	for seg, off := range l.exportedHighs {
		if off > c[seg] {
			c[seg] = off
		}
	}
	l.exportedHighs = nil
	wm, buffered := l.watermark()
	for seg, off := range c {
		// Older segments than the watermark's are unconstrained.
		to := off
		if buffered && wm.seg < seg {
			to = 0
		} else if buffered && wm.seg == seg {
			to = min(off, wm.off)
		}
		if sg := l.commit(seg, to); sg != nil {
			retired = append(retired, sg)
		}
		// Not for a dead id, which would be offered again forever.
		if committed, ok := l.committedIn(seg); ok && off > committed {
			if l.exportedHighs == nil {
				l.exportedHighs = make(map[int]int64, 1)
			}
			l.exportedHighs[seg] = off
		}
	}
	// This may have covered the last fed line ahead of skipped bytes. On a quiet file
	// nothing else would move committed past them.
	l.absorbSkipped()
	return retired
}

// commit moves a segment's frontier up to off. It drops and returns a segment whose whole
// range is then committed.
func (l *ledger) commit(seg int, off int64) *segment {
	if seg == l.tail {
		l.committed = max(l.committed, off)
		return nil
	}
	s := l.segmentByID(seg)
	if s == nil || off <= s.committed {
		return nil
	}
	s.committed = off
	// to < 0 is open-ended. Without this check the first commit would retire the
	// segment and lose the rest of its range.
	if s.to < 0 || s.committed < s.to {
		return nil
	}
	l.drop(s)
	return s
}

// segment is a rotated-away file incarnation whose byte range is not yet fully
// committed.
type segment struct {
	id    int
	inode uint64
	fp    fingerprint
	// fed reports whether the owed range is live (in the pipeline or the unflushed
	// batch), so an entry traversing the segment covers it through to. Per
	// segment, because segmentsFed stays false until the whole replay pass
	// finishes (see claim).
	fed bool
	// [committed, to) is the range still owed; the segment retires once
	// committed reaches to. A negative to is open-ended: the end was never
	// read, and replaySegment pins it at EOF.
	committed, to int64
	// fedTo is the replay's feed progress: re-feeding a P fragment the pipeline
	// still buffers would duplicate it inside one record. It describes pipeline
	// state, so it is not checkpointed and a purge zeroes it.
	fedTo int64
	// skipTo is the replay's discard progress in an oversized line, so a resumed
	// pass does not re-read it forever. Separate from fedTo because to may be
	// pinned from fedTo, and no entry can commit a mid-line offset. discarding
	// says skipTo sits mid-line: the rest is not a record.
	//
	// Not checkpointed either. Reset both together: skipTo alone would feed the
	// line's tail as a record, discarding alone would swallow the next good line.
	skipTo     int64
	discarding bool
	// stalledSince is when the replay last stopped progressing; zero while
	// advancing (see chargeStall).
	stalledSince time.Time
	// fd is the rotated inode's still-open handle, kept because the runtime may
	// unlink the file. nil after a restart or over maxCarriedFds.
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

func (l *ledger) drop(s *segment) {
	l.segments = slices.DeleteFunc(l.segments, func(x *segment) bool { return x == s })
}

// closeFd is only for a segment that is fully committed or given up on: the fd may
// be the last handle to an unlinked inode.
func (s *segment) closeFd() {
	if s.fd != nil {
		_ = s.fd.Close()
		s.fd = nil
	}
}

// retire gives up on a segment.
func (f *file) retire(s *segment) {
	f.drop(s)
	s.closeFd()
}

func (f *file) closeSegments() {
	for _, s := range f.segments {
		s.closeFd()
	}
	f.segments = nil
}

// watermark returns the lowest position still buffered in the pipeline;
// commit frontiers must not advance past it.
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
