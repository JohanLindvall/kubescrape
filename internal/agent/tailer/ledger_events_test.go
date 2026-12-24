// SPDX-License-Identifier: MIT

package tailer

import (
	"slices"
	"testing"
)

// eventLedger drives a ledger by events, as the pipeline and the batch do.
type eventLedger struct {
	t *testing.T
	ledger
}

func newEventLedger(t *testing.T) *eventLedger {
	l := &eventLedger{t: t}
	l.newIncarnation()
	return l
}

// withheld is the delivered position in seg whose commit still waits.
func (l *ledger) withheld(seg int) int64 { return l.exportedHighs[seg] }

func (l *ledger) withholds() bool { return len(l.exportedHighs) > 0 }

// skipped is the end of the newest line that was read but never fed.
func (l *ledger) skipped() int64 { return l.skipEnd }

// feed buffers the line [start, end) of a stream.
func (l *eventLedger) feed(stream string, start, end int64) {
	st, seg := l.state(stream), l.curSeg()
	st.lastEnd = pos{seg, end}
	st.push(logItem{start: pos{seg, start}, end: st.lastEnd})
}

// deliver exports a stream's n oldest buffered lines as one entry.
func (l *eventLedger) deliver(stream string, n int) (retired []*segment) {
	l.t.Helper()
	st := l.state(stream)
	lines := st.live()
	c := claims{}
	l.claim(c, lines[0].start, lines[n-1].end)
	st.pop(n)
	return l.settle(c)
}

func (l *eventLedger) wantFrontier(want int64) {
	l.t.Helper()
	if got := l.frontier(); got != want {
		l.t.Fatalf("frontier = %d, want %d", got, want)
	}
}

func TestLedgerDeliveryAdvancesTheFrontier(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.feed("out", 10, 20)
	l.deliver("out", 1)
	l.wantFrontier(10)
	l.deliver("out", 1)
	l.wantFrontier(20)
}

func TestLedgerWithholdsACommitUntilEarlierLinesAreDelivered(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.feed("err", 10, 20)
	l.feed("out", 20, 30)
	l.deliver("err", 1)
	l.wantFrontier(0)
	l.deliver("out", 1)
	l.wantFrontier(20)
	l.deliver("out", 1)
	l.wantFrontier(30)
}

func TestLedgerPassesSkippedBytesOnceTheLinesBeforeThemAreDelivered(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.skip(15)
	l.absorbSkipped()
	l.wantFrontier(0)
	l.deliver("out", 1)
	l.wantFrontier(15)
	l.skip(20)
	l.absorbSkipped()
	l.wantFrontier(20)
}

func (l *eventLedger) wantRetired(retired []*segment, want ...*segment) {
	l.t.Helper()
	if !slices.Equal(retired, want) {
		l.t.Fatalf("retired %v, want %v", retired, want)
	}
	for _, sg := range want {
		if l.segmentByID(sg.id) != nil {
			l.t.Fatalf("segment %d is retired but still recorded", sg.id)
		}
	}
}

func TestLedgerRotationWithNothingOwedRecordsNoSegment(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.deliver("out", 1)
	if sg := l.rotate(7, fingerprint{}, true); sg != nil {
		t.Fatalf("recorded %+v", sg)
	}
	l.wantFrontier(0)
}

func TestLedgerOldLinesCommitToTheirOwnSegment(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.feed("out", 10, 20)
	sg := l.rotate(7, fingerprint{}, true)
	if sg == nil || sg.inode != 7 || sg.committed != 0 || sg.to != 20 {
		t.Fatalf("recorded %+v, want [0, 20) of inode 7", sg)
	}
	l.feed("out", 0, 5)
	l.wantRetired(l.deliver("out", 1))
	l.wantFrontier(0)
	l.wantRetired(l.deliver("out", 1), sg)
	l.wantFrontier(0)
	l.deliver("out", 1)
	l.wantFrontier(5)
}

func TestLedgerEntryAcrossARotationCompletesTheOldSegment(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	sg := l.rotate(7, fingerprint{}, true)
	l.feed("out", 0, 5)
	l.wantRetired(l.deliver("out", 2), sg)
	l.wantFrontier(5)
}

func TestLedgerRotationKeepsWithheldCommits(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.feed("err", 10, 20)
	l.deliver("err", 1)
	sg := l.rotate(7, fingerprint{}, true)
	l.wantRetired(l.deliver("out", 1), sg)
}

func TestLedgerNeverRetiresAnOpenEndedSegment(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	sg := l.rotate(7, fingerprint{}, false)
	if l.replayDone() {
		t.Fatal("the unread rest of the old file needs no replay")
	}
	l.wantRetired(l.deliver("out", 1))
	if sg.committed != 10 || sg.fedTo != 10 {
		t.Fatalf("committed %d and replayed from %d, want 10 and 10", sg.committed, sg.fedTo)
	}
}

func TestLedgerATruncatedAwayTailCommitsNothing(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	l.newIncarnation()
	l.wantRetired(l.deliver("out", 1))
	l.wantFrontier(0)
	if l.withholds() {
		t.Fatal("a dead position is offered again forever")
	}
}

func TestLedgerRewindForgetsWhatIsReadAgain(t *testing.T) {
	l := newEventLedger(t)
	l.feed("out", 0, 10)
	sg := l.rotate(7, fingerprint{}, true)
	l.feed("out", 0, 10)
	l.feed("err", 10, 20)
	l.deliver("err", 1)
	l.skip(25)
	l.discardLive()
	if l.withholds() || l.skipped() != 0 || l.replayDone() || sg.fed {
		t.Fatalf("withholds %v, skipped %d, replay done %v, segment fed %v",
			l.withholds(), l.skipped(), l.replayDone(), sg.fed)
	}
	if _, buffered := l.watermark(); buffered {
		t.Fatal("a discarded line still holds the watermark")
	}
	l.wantFrontier(0)
	l.feed("err", 0, 10)
	l.deliver("err", 1)
	l.wantFrontier(10)
}
