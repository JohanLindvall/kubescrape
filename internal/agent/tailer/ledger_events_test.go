// SPDX-License-Identifier: MIT

package tailer

import "testing"

// eventLedger drives a ledger by events, as the pipeline and the batch do.
type eventLedger struct {
	t *testing.T
	ledger
}

func newEventLedger(t *testing.T) *eventLedger {
	l := &eventLedger{t: t}
	l.newTail()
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
