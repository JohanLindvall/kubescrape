// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// ctxCapture honours its context, which the shared capture does not.
type ctxCapture struct {
	mu    sync.Mutex
	spans int
	owned bool
}

func (c *ctxCapture) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.owned = otlpexport.Owned(ctx)
	c.spans += td.SpanCount()
	return nil
}

func (c *ctxCapture) got() (spans int, owned bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.spans, c.owned
}

// By the time the send runs the traces have left the buffer, so the shutdown
// Flush cannot decide them again: a send cancelled with its caller would lose
// them.
func TestDecidedKeepsSurviveTheCallersCancellation(t *testing.T) {
	next := &ctxCapture{}
	b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1s"}, next)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 401, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	lost0 := counter(obs.TailSampleSpans.WithLabelValues("lost"))

	cancel() // SIGTERM, landing while this sweep is exporting
	b.Sweep(ctx)

	spans, owned := next.got()
	if spans != 1 {
		t.Fatalf("the decided keep was not delivered (%d spans exported): it had already left the buffer, so nothing downstream of here can recover it", spans)
	}
	if !owned {
		t.Fatal("the ownership marker did not survive the detach; a disk buffer would pass the payload through instead of spooling it")
	}
	if lost := counter(obs.TailSampleSpans.WithLabelValues("lost")) - lost0; lost != 0 {
		t.Fatalf("lost spans counted %v, want 0", lost)
	}
}

// Keeps that a bound forces out inside a push come from the buffer too, with
// their senders already acked, so a cancelled sender context must not destroy
// them.
func TestEarlyDecidedKeepsSurviveTheSendersCancellation(t *testing.T) {
	next := &ctxCapture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1}, next)
	if err := b.ExportTraces(context.Background(), payload("checkout", spanSpec{trace: 403, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	lost0 := counter(obs.TailSampleSpans.WithLabelValues("lost"))

	// The second push makes maxTraces bind, so trace 403 leaves inside a push
	// whose sender has already cancelled.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 404, span: 1, end: 5})); err != nil {
		t.Fatalf("the push failed (%v): the early-decided keep's send ran on the sender's cancellation", err)
	}
	spans, owned := next.got()
	if spans != 1 {
		t.Fatalf("the early-decided keep was not delivered (%d spans exported); nobody else holds it", spans)
	}
	if !owned {
		t.Fatal("the ownership marker did not survive the detach")
	}
	if lost := counter(obs.TailSampleSpans.WithLabelValues("lost")) - lost0; lost != 0 {
		t.Fatalf("lost spans counted %v, want 0", lost)
	}
}

// failFirst refuses its first n exports with a transient error, then delivers.
type failFirst struct {
	mu        sync.Mutex
	n         int
	calls     int
	delivered map[uint64]int // trace id's low 8 bytes -> spans
}

func (f *failFirst) ExportTraces(_ context.Context, td ptrace.Traces) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.n > 0 {
		f.n--
		return errors.New("blip")
	}
	if f.delivered == nil {
		f.delivered = map[uint64]int{}
	}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			sp := sss.At(j).Spans()
			for k := 0; k < sp.Len(); k++ {
				id := sp.At(k).TraceID()
				f.delivered[binary.BigEndian.Uint64(id[8:])]++
			}
		}
	}
	return nil
}

// An early-decided keep is retried like a sweep's: one transient failure must
// not destroy an acked trace, and the sender's retransmission carries only its
// own spans.
func TestEarlyDecidedKeepsSurviveATransientFailure(t *testing.T) {
	next := &failFirst{n: 1}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m", MaxTraces: 1}, next)
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 405, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	lost0 := counter(obs.TailSampleSpans.WithLabelValues("lost"))
	kept0 := counter(obs.TailSampleSpans.WithLabelValues("kept"))

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 406, span: 1, end: 5})); err != nil {
		t.Fatalf("the push failed (%v) on a blip the retry should have absorbed", err)
	}
	next.mu.Lock()
	calls, got := next.calls, next.delivered[405]
	next.mu.Unlock()
	if calls != 2 || got != 1 {
		t.Fatalf("calls=%d delivered(405)=%d, want 2 attempts and the early-decided trace delivered once", calls, got)
	}
	if lost := counter(obs.TailSampleSpans.WithLabelValues("lost")) - lost0; lost != 0 {
		t.Fatalf("lost spans counted %v, want 0", lost)
	}
	if kept := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; kept != 1 {
		t.Fatalf("kept spans counted %v, want 1", kept)
	}
}

// The send is detached from the caller's cancellation but not from its
// deadline, or a dead collector could hold the final pass past the pod's
// termination grace.
func TestDrainKeepsTheCallersDeadline(t *testing.T) {
	next := &ctxCapture{}
	b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1s"}, next)

	if err := b.ExportTraces(context.Background(), payload("checkout", spanSpec{trace: 402, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)

	fctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	start := time.Now()
	b.Flush(fctx)

	if spans, _ := next.got(); spans != 0 {
		t.Fatalf("the send ran on %d spans past a budget that was already gone", spans)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the flush spent %v retrying past an expired budget", d)
	}
}

// blockingCapture holds its first export until released, so a test can park Run
// inside a sweep while the next tick becomes ready.
type blockingCapture struct {
	mu      sync.Mutex
	spans   int
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (c *blockingCapture) ExportTraces(_ context.Context, td ptrace.Traces) error {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spans += td.SpanCount()
	return nil
}

// Once cancelled, Run must leave the remaining traces to Flush, which has its
// own budget. A tick may already be waiting, and a select with two ready cases
// picks at random, so one pass proves nothing.
func TestRunDoesNotSweepOnceItsContextIsCancelled(t *testing.T) {
	for i := range 8 {
		next := &blockingCapture{entered: make(chan struct{}), release: make(chan struct{})}
		b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "100ms"}, next)
		ctx, cancel := context.WithCancel(context.Background())

		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: uint64(500 + i), span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
		clk.advance(time.Second)

		done := make(chan struct{})
		go func() { b.Run(ctx); close(done) }()
		<-next.entered // the loop is inside a sweep now, blocked in the export

		// A second due trace, then long enough for the next tick to become
		// ready while the sweep is blocked.
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: uint64(600 + i), span: 2, end: 5})); err != nil {
			t.Fatal(err)
		}
		clk.advance(time.Second)
		time.Sleep(b.tick + 30*time.Millisecond)
		cancel()
		close(next.release)
		<-done

		if got := b.Stats().Traces; got != 1 {
			t.Fatalf("iteration %d: the cancelled Run loop swept once more and decided a trace that main's Flush owns (the buffer holds %d traces)", i, got)
		}
		cancel()
	}
}

// decide's scratch must be cleared, not resliced, or its tail keeps handles
// into the last decided trace, including the payload a drop releases.
func TestDecideDoesNotRetainTheDecidedTracesSpans(t *testing.T) {
	next := &capture{}
	b, clk := newTestBuffer(t, Config{Config: errorsCfg(), DecisionWait: "1s"}, next)
	ctx := context.Background()

	// Dropped, a tail sampler's usual verdict.
	specs := make([]spanSpec, 0, 8)
	for i := uint64(1); i <= 8; i++ {
		specs = append(specs, spanSpec{trace: 700, span: i, end: 5})
	}
	if err := b.ExportTraces(ctx, payload("checkout", specs...)); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	// A narrower trace overwrites only the front of the scratch, so what the
	// wide one left behind it is what could stay reachable.
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 701, span: 9, end: 5})); err != nil {
		t.Fatal(err)
	}
	clk.advance(2 * time.Second)
	b.Sweep(ctx)

	for i, s := range b.scratch[:cap(b.scratch)] {
		if s != (tailsample.Span{}) {
			t.Fatalf("scratch[%d] of %d still holds a handle into a decided trace", i, cap(b.scratch))
		}
	}
}

// The maxSpansPerTrace floor can raise a derived ceiling back over the whole
// memory limit. That is refused, naming maxSpansPerTrace: lowering maxSpans
// would change nothing.
func TestDerivedCeilingFlooredAboveTheWholeLimitIsRefused(t *testing.T) {
	log, out := testLog(t)
	// A quarter of 128 MiB affords 32768 spans, but one trace may hold 150000.
	s := settings{maxSpans: defaultMaxSpans, maxSpansPerTrace: 150_000}
	err := applyMemoryBudget(&s, false, 128<<20, "test", log)
	if err == nil {
		t.Fatalf("a derived ceiling of %d spans (~%d bytes) was accepted under a 128 MiB limit; log was:\n%s",
			s.maxSpans, int64(s.maxSpans)*spanCostBytes, out())
	}
	if !strings.Contains(err.Error(), "maxSpansPerTrace") {
		t.Fatalf("the refusal must name the field that binds: %v", err)
	}
}

// A floored ceiling that fits the limit but not the budget share only warns.
func TestDerivedCeilingFlooredAboveTheBudgetShareWarns(t *testing.T) {
	log, out := testLog(t)
	// A quarter of 512 MiB affords 131072 spans; the floor holds it at 150000.
	s := settings{maxSpans: defaultMaxSpans, maxSpansPerTrace: 150_000}
	if err := applyMemoryBudget(&s, false, 512<<20, "test", log); err != nil {
		t.Fatal(err)
	}
	if s.maxSpans != 150_000 {
		t.Fatalf("maxSpans %d, want the floor 150000 (a trace must be able to fit whole)", s.maxSpans)
	}
	if !strings.Contains(out(), "above this workload's memory budget") {
		t.Fatalf("an over-budget derived ceiling was accepted silently; log was:\n%s", out())
	}
}
