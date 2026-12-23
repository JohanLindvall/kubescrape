// SPDX-License-Identifier: MIT

package tailbuffer

// An early decision is judged on the spans present, so a sustained rate means
// the configured sampling is not what the operator gets. The decision path runs
// under the mutex on an allocation budget, so it only counts; the sweep writes
// the line.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func capturedLog() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

func newLoggingBuffer(t *testing.T, cfg Config) (*Buffer, *clock, func() string) {
	t.Helper()
	log, dump := capturedLog()
	b, err := New(cfg, discard{}, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c := newClock()
	b.now = c.now
	return b, c, dump
}

func TestEarlyDecisionsAreReportedBySweep(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1})
	ctx := context.Background()

	for i := 1; i <= 4; i++ {
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: uint64(i), span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
	}
	// The sweep reports, so before one runs there is only the counter.
	if out := dump(); strings.Contains(out, "decided before their decisionWait") {
		t.Errorf("the early-decision line was emitted from the receive path:\n%s", out)
	}
	b.Sweep(ctx)

	out := dump()
	if n := strings.Count(out, "decided before their decisionWait"); n != 1 {
		t.Errorf("want one aggregate line, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "byMaxTraces=3") {
		t.Errorf("the line does not say how many were forced, or by which bound:\n%s", out)
	}
	if !strings.Contains(out, "maxTraces=1") {
		t.Errorf("the line does not name the configured bound:\n%s", out)
	}

	b.Sweep(ctx)
	if n := strings.Count(dump(), "decided before their decisionWait"); n != 1 {
		t.Errorf("the line repeated with nothing new to say:\n%s", dump())
	}
}

// A graceful stop decides every buffered trace early by design, so Flush must
// not warn in every rolling update.
func TestShutdownFlushDoesNotWarnAboutEarlyDecisions(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m"})
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	b.Flush(ctx)
	if out := dump(); strings.Contains(out, "decided before their decisionWait") {
		t.Errorf("a graceful flush warned about its own early decisions:\n%s", out)
	}
}

func TestOrdinaryDecisionsAreSilent(t *testing.T) {
	b, clk, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "10ms"})
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	base := len(dump()) // New itself reports the buffer sizing; ignore that
	clk.advance(time.Second)
	b.Sweep(ctx)
	if out := dump()[base:]; out != "" {
		t.Errorf("a healthy sweep logged:\n%s", out)
	}
}

// The line is throttled to one a minute while sweeps run every second or
// faster. A suppressed sweep must leave the tallies standing, or the line
// claims a minute and carries the counts of one tick.
func TestSuppressedSweepsStillCountTowardsTheReportedWindow(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1})
	ctx := context.Background()

	push := func(ids ...uint64) {
		t.Helper()
		for _, id := range ids {
			if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: id, span: 1, end: 5})); err != nil {
				t.Fatal(err)
			}
		}
	}

	// maxTraces forces out three and the fourth stays buffered. The throttle's
	// zero value lets the first line through.
	push(1, 2, 3, 4)
	b.Sweep(ctx)
	if n := strings.Count(dump(), "byMaxTraces=3"); n != 1 {
		t.Fatalf("the first window was not reported as 3:\n%s", dump())
	}

	// Inside the throttle window: these sweeps stay silent and must not spend
	// the counts.
	b.earlyEvery = time.Hour
	push(5, 6, 7)
	b.Sweep(ctx)
	push(8, 9)
	b.Sweep(ctx)
	if n := strings.Count(dump(), "decided before their decisionWait"); n != 1 {
		t.Fatalf("a throttled drain emitted a line:\n%s", dump())
	}

	// The next line must carry all five.
	b.earlyEvery = 0
	b.Sweep(ctx)
	out := dump()
	if n := strings.Count(out, "decided before their decisionWait"); n != 2 {
		t.Fatalf("want a second aggregate line, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "byMaxTraces=5") {
		t.Errorf("the line describes one sweep, not the window it names (want byMaxTraces=5):\n%s", out)
	}
}

// A quiet window must not spend the throttle slot, or the first bind after it
// goes unreported for a minute.
func TestQuietSweepsDoNotSpendTheThrottleSlot(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1})
	ctx := context.Background()

	for range 5 {
		b.Sweep(ctx) // nothing buffered, nothing forced
	}
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 2, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	b.Sweep(ctx)
	if !strings.Contains(dump(), "byMaxTraces=1") {
		t.Errorf("the first binding drain was suppressed by an earlier quiet one:\n%s", dump())
	}
}

// A stop's early decisions do not cause the line on their own, but they must
// appear on it when a real bound also bound.
func TestEarlyReportNamesShutdownDecisions(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1})
	ctx := context.Background()

	for i := uint64(1); i <= 2; i++ {
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: i, span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
	}
	b.Flush(ctx)

	out := dump()
	if n := strings.Count(out, "decided before their decisionWait"); n != 1 {
		t.Fatalf("want one aggregate line, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "byMaxTraces=1") {
		t.Errorf("the bound that forced the line is not on it:\n%s", out)
	}
	if !strings.Contains(out, "byShutdown=1") {
		t.Errorf("the shutdown tally is collected and then never rendered; the line cannot separate the stop from the bound:\n%s", out)
	}
}

// reportEarly names its reasons one by one, so a reason added to the const
// block but not to the line would be counted and never shown. Each reason gets
// a distinct value, so none can stand in for another.
func TestEveryEarlyReasonIsReportedOnTheLine(t *testing.T) {
	b, _, dump := newLoggingBuffer(t, Config{Config: alwaysCfg()})
	tally := func(r earlyReason) int { return 1000 + int(r) }

	b.mu.Lock()
	for r := reasonNone + 1; r < numEarlyReasons; r++ {
		b.earlyPending[r] = tally(r)
	}
	early, ok := b.takeEarlyLocked()
	b.mu.Unlock()
	if !ok {
		t.Fatal("no line to write with every early reason pending")
	}
	b.reportEarly(early)

	out := dump()
	for r := reasonNone + 1; r < numEarlyReasons; r++ {
		if !regexp.MustCompile(fmt.Sprintf(`\bby[A-Za-z]+=%d\b`, tally(r))).MatchString(out) {
			t.Errorf("early reason %q is counted but its tally (%d) is not on the line:\n%s", r, tally(r), out)
		}
	}
}

// The two failed-export lines need separate throttles. Only the drain's reports
// loss; the NACK line, whose senders retransmit, is far more frequent and would
// take a shared slot every time.
func TestLossReportIsNotStarvedByTheNackReport(t *testing.T) {
	cap := &capture{}
	log, dump := capturedLog()
	b, err := New(Config{Config: alwaysCfg(), DecisionWait: "1s"}, cap, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	clk := newClock()
	b.now = clk.now
	ctx := context.Background()

	// Decide trace 1 while the collector is healthy, so later spans for it are
	// late and leave on the receive path.
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	// Permanent, so sendRetry does not wait and the drain fails at once.
	cap.fail(&otlpexport.HTTPStatusError{Code: 400, Body: "bad batch"})

	// Three NACKed pushes. Nothing is lost, and the one line they log holds the
	// throttle window.
	for i := uint64(2); i <= 4; i++ {
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: i, end: 5})); err == nil {
			t.Fatal("a failing collector must fail the push")
		}
	}
	if n := strings.Count(dump(), "the push is NACKed"); n != 1 {
		t.Fatalf("the NACK line is not throttled (%d lines):\n%s", n, dump())
	}

	// Now spans that really are lost: acked, decided by the sweep, and refused.
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 2, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	if !strings.Contains(dump(), "their senders were acked at buffering time") {
		t.Errorf("the data-loss line was starved by the harmless NACK line — an operator reads a log saying the senders have it covered while buffered spans are destroyed:\n%s", dump())
	}
}

// The receive path has both events too. A failed push of late spans loses
// nothing, but one that also carries keeps forced out by a bound destroys them.
// The loss must have its own gate, and the NACK line must not claim one.
func TestReceivePathLossIsNotStarvedByTheNackReport(t *testing.T) {
	cap := &capture{}
	log, dump := capturedLog()
	b, err := New(Config{Config: alwaysCfg(), DecisionWait: "1s", MaxTraces: 1}, cap, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	clk := newClock()
	b.now = clk.now
	ctx := context.Background()

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	// Permanent, so every send fails on its first attempt.
	cap.fail(&otlpexport.HTTPStatusError{Code: 400, Body: "bad batch"})

	// The harmless one first: it takes its own gate's slot and must not claim a
	// loss.
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 2, end: 5})); err == nil {
		t.Fatal("a failing collector must fail the push")
	}
	if out := dump(); strings.Count(out, "the push is NACKed") != 1 {
		t.Fatalf("want exactly one NACK line:\n%s", out)
	} else if strings.Contains(out, "counted lost") {
		t.Errorf("a push that carried only its sender's spans claimed a loss:\n%s", out)
	}

	// Now a real loss: trace 2 is buffered and acked, and trace 3's push forces
	// it out.
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 2, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	lost0 := counter(obs.TailSampleSpans.WithLabelValues("lost"))
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 3, span: 1, end: 5})); err == nil {
		t.Fatal("the failed forward of an early-decided keep must still NACK the push")
	}
	if lost := counter(obs.TailSampleSpans.WithLabelValues("lost")) - lost0; lost != 1 {
		t.Fatalf("lost spans counted %v, want 1", lost)
	}
	out := dump()
	if !strings.Contains(out, "their senders were acked at buffering time") || !strings.Contains(out, "buffered=1") {
		t.Errorf("the receive-path loss was not reported — the NACK line starved it:\n%s", out)
	}
}

// slowExport's every export takes d on the buffer's clock.
type slowExport struct {
	capture
	clk *clock
	d   time.Duration
}

func (s *slowExport) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	s.clk.advance(s.d)
	return s.capture.ExportTraces(ctx, td)
}

// Nothing is decided while the decision loop's own send is in flight, so a slow
// collector can make a bound bind. The line carries the window's slowest
// export, or it reads as a bound that is too small.
func TestEarlyReportNamesTheSlowestDecisionExport(t *testing.T) {
	log, dump := capturedLog()
	next := &slowExport{d: 3 * time.Second}
	b, err := New(Config{Config: alwaysCfg(), DecisionWait: "1s", MaxTraces: 1}, next, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	clk := newClock()
	b.now = clk.now
	next.clk = clk
	ctx := context.Background()

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	for i := uint64(2); i <= 3; i++ {
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: i, span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
	}
	b.Sweep(ctx)

	out := dump()
	if !strings.Contains(out, "byMaxTraces=1") {
		t.Fatalf("the bound did not bind as the fixture intends:\n%s", out)
	}
	if !strings.Contains(out, "slowestDecisionExport=3s") {
		t.Errorf("the early-decision line does not name the slow export that stalled the decision loop:\n%s", out)
	}
}

// Only an export from the reported window counts: a stall that ended long
// before must not be blamed for a bound that is simply too small.
func TestEarlyReportForgetsASlowExportFromBeforeTheBind(t *testing.T) {
	log, dump := capturedLog()
	next := &slowExport{d: 30 * time.Second}
	b, err := New(Config{Config: alwaysCfg(), DecisionWait: "1s", MaxTraces: 1}, next, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	clk := newClock()
	b.now = clk.now
	next.clk = clk
	ctx := context.Background()

	push := func(id uint64) {
		t.Helper()
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: id, span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
	}
	decideOnTime := func(id uint64) {
		t.Helper()
		push(id)
		clk.advance(2 * time.Second)
		b.Sweep(ctx)
	}

	decideOnTime(1)
	next.d = 10 * time.Millisecond
	for id := uint64(2); id <= 4; id++ {
		decideOnTime(id)
	}

	push(5)
	push(6)
	b.Sweep(ctx)

	out := dump()
	if !strings.Contains(out, "byMaxTraces=1") {
		t.Fatalf("the bound did not bind as the fixture intends:\n%s", out)
	}
	if strings.Contains(out, "slowestDecisionExport=30s") {
		t.Errorf("the line blames a stall that ended three healthy sweeps before the bind:\n%s", out)
	}
	if !strings.Contains(out, "slowestDecisionExport=10ms") {
		t.Errorf("the line does not carry the slowest export of its own window (10ms):\n%s", out)
	}
}
