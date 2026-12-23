// SPDX-License-Identifier: MIT

package tailbuffer

import "time"

// earlyReason is the bound that forced an early decision. The per-reason tables are
// arrays indexed by it. A NEW reason left out of a table still compiles;
// TestEveryEarlyReasonHasALabelAndACounter and TestEveryEarlyReasonIsReportedOnTheLine
// catch it.
type earlyReason uint8

const (
	// reasonNone is a decision made because the window elapsed.
	reasonNone earlyReason = iota
	reasonSpansPerTrace
	reasonMaxTraces
	reasonMaxSpans
	reasonShutdown
	numEarlyReasons
)

// earlyReasonLabel is each reason as the metric label reports it. reasonNone has no
// series.
var earlyReasonLabel = [numEarlyReasons]string{
	reasonNone:          "",
	reasonSpansPerTrace: "spans_per_trace",
	reasonMaxTraces:     "max_traces",
	reasonMaxSpans:      "max_spans",
	reasonShutdown:      "shutdown",
}

func (r earlyReason) String() string { return earlyReasonLabel[r] }

// earlyReport is one window's early decisions, taken out of the buffer so the line can
// be written with the mutex released.
type earlyReport struct {
	// by is the window's early decisions per reason.
	by [numEarlyReasons]int
	// slowestExport is the longest decision-loop export in the window. A value
	// comparable to decisionWait says the collector was slow, not that a bound is too
	// small.
	slowestExport time.Duration
}

func (e earlyReport) any() bool {
	// shutdown alone is not worth a line: a graceful stop decides every buffered trace
	// early BY DESIGN.
	for r := reasonNone + 1; r < numEarlyReasons; r++ {
		if r != reasonShutdown && e.by[r] > 0 {
			return true
		}
	}
	return false
}

// takeEarlyLocked decides whether this drain may emit the aggregate line and, ONLY IF
// IT MAY, drains the pending tallies, so the counts describe the window the line
// covers. Called with the mutex held.
//
// Allow is asked only when there is something to say, or a quiet minute would spend the
// slot.
//
// A quiet drain resets slowestExport, or a long-past stall would be blamed for a later
// bind. The stall that causes a bind is still seen: this runs BEFORE the drain's own
// send, so that export is recorded after the reset and read by the next drain.
func (b *Buffer) takeEarlyLocked() (earlyReport, bool) {
	r := earlyReport{by: b.earlyPending}
	if !r.any() {
		b.slowestExport.Store(0)
		return earlyReport{}, false
	}
	if !b.earlyWarn.Allow(b.earlyEvery) {
		return earlyReport{}, false
	}
	b.earlyPending = [numEarlyReasons]int{}
	r.slowestExport = time.Duration(b.slowestExport.Swap(0))
	return r, true
}

// reportEarly is the aggregate line for early decisions, throttled by takeEarlyLocked.
// They are not loss, but a sustained rate means a bound is sized below the shard's span
// rate, or the decision loop is stalled behind its own export.
func (b *Buffer) reportEarly(r earlyReport) {
	st := b.Stats() // re-takes the mutex: the caller must have released it
	b.log.Warn("traces are being decided before their decisionWait elapsed because a tail-sampling bound bound; the verdicts are made on the spans present, so slow traces can be missed. If slowestDecisionExport is comparable to decisionWait, the cause is export latency (the decision loop decides nothing while it sends), not a bound sized below this shard's span rate",
		// by* is how many this window; the bare config name is the bound. The two must
		// not share a key.
		"bySpansPerTrace", r.by[reasonSpansPerTrace], "byMaxTraces", r.by[reasonMaxTraces],
		"byMaxSpans", r.by[reasonMaxSpans], "byShutdown", r.by[reasonShutdown],
		"maxTraces", b.set.maxTraces, "maxSpans", b.set.maxSpans,
		"maxSpansPerTrace", b.set.maxSpansPerTrace,
		"bufferedTraces", st.Traces, "bufferedSpans", st.Spans,
		"slowestDecisionExport", r.slowestExport, "decisionWait", b.set.wait)
}

const earlyWarnEvery = time.Minute
