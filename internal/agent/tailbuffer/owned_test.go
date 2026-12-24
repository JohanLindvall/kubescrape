// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// ownCapture records whether each payload was marked otlpexport.Own, which
// decides whether the disk buffer spools it or passes it through.
type ownCapture struct {
	mu    sync.Mutex
	owned []bool
}

func (c *ownCapture) ExportTraces(ctx context.Context, _ ptrace.Traces) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.owned = append(c.owned, otlpexport.Owned(ctx))
	return nil
}

func (c *ownCapture) marks() []bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]bool(nil), c.owned...)
}

// The sender was acked when the spans were buffered and holds nothing, so the
// payload must be marked for the disk buffer.
func TestDecidedKeepsAreOwned(t *testing.T) {
	cap := &ownCapture{}
	b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "5s"}, cap)
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	if got := cap.marks(); len(got) != 0 {
		t.Fatalf("a purely buffering push exported something: %v", got)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx)
	got := cap.marks()
	if len(got) != 1 {
		t.Fatalf("want one export from the sweep, got %d", len(got))
	}
	if !got[0] {
		t.Fatal("a decided keep was exported UNMARKED: the disk buffer would pass it through, and a failed send is unrecoverable loss")
	}
}

// The shutdown flush is the same case.
func TestFlushedKeepsAreOwned(t *testing.T) {
	cap := &ownCapture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "5s"}, cap)
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	b.Flush(ctx)
	got := cap.marks()
	if len(got) != 1 || !got[0] {
		t.Fatalf("the shutdown flush must mark its payload as owned, got %v", got)
	}
}

// The sender still holds a late span and its retry recovers a failed push.
// Marking it would ack data that has not shipped.
func TestLateSpansAreNotOwned(t *testing.T) {
	cap := &ownCapture{}
	b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "5s"}, cap)
	ctx := context.Background()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx) // decides KEEP and caches the verdict

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 2, end: 10})); err != nil {
		t.Fatal(err)
	}
	got := cap.marks()
	if len(got) != 2 {
		t.Fatalf("want the sweep export plus the late forward, got %d", len(got))
	}
	if got[1] {
		t.Fatal("a late span was marked as owned; its sender still holds it and would be acked for an undelivered payload")
	}
}

// A push that makes a bound bind also carries buffered spans, so its payload is
// marked although it left on the receive path.
func TestEarlyDecidedSpansInAPushAreOwned(t *testing.T) {
	cap := &ownCapture{}
	b, _ := newTestBuffer(t, Config{
		Config: alwaysCfg(), DecisionWait: "5s", MaxSpansPerTrace: 1, MaxSpans: 10,
	}, cap)
	if err := b.ExportTraces(context.Background(), payload("checkout", spanSpec{trace: 1, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	got := cap.marks()
	if len(got) != 1 {
		t.Fatalf("the per-trace bound should have decided and exported in the push, got %d exports", len(got))
	}
	if !got[0] {
		t.Fatal("spans an early decision took out of the buffer were exported unmarked: nobody else holds them")
	}
}

// downstream is a collector for logs, metrics and traces with an outage switch:
// otlpexport.NewBuffered needs an Exporter that also takes traces.
type downstream struct {
	mu    sync.Mutex
	down  bool
	spans int
}

func (d *downstream) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (d *downstream) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

func (d *downstream) ExportTraces(_ context.Context, td ptrace.Traces) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return errors.New("collector is down")
	}
	d.spans += td.SpanCount()
	return nil
}

func (d *downstream) setDown(v bool) { d.mu.Lock(); d.down = v; d.mu.Unlock() }
func (d *downstream) got() int       { d.mu.Lock(); defer d.mu.Unlock(); return d.spans }

// A collector outage during a decision must become a backlog in the disk
// buffer, not spans counted lost.
func TestDecidedKeepsSurviveACollectorOutageThroughTheDiskBuffer(t *testing.T) {
	coll := &downstream{}
	coll.setDown(true)
	tb, err := otlpexport.OpenBuffer(t.TempDir()+"/traces", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tb.Close() }()
	spool := otlpexport.NewBuffered(coll, nil, nil, tb, 10*time.Millisecond, nil)

	b, clk := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "5s"}, spool)
	ctx := context.Background()
	// The registry is process-global, so measure the delta.
	lost0 := obs.TailSampleSpans.WithLabelValues("lost").Value()
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx) // decides KEEP while the collector is dead

	if lost := obs.TailSampleSpans.WithLabelValues("lost").Value() - lost0; lost != 0 {
		t.Fatalf("the decision was counted lost (%v) even though a disk buffer took it", lost)
	}
	if spool.Stats()["traces"].Backlog == 0 {
		t.Fatal("the decided trace did not reach the traces spool")
	}

	rctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the spool Close deferred above; t.Context() alone ends after them
	go spool.Run(rctx)
	coll.setDown(false)
	deadline := time.Now().Add(3 * time.Second)
	for coll.got() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if coll.got() != 1 {
		t.Fatalf("the spooled trace was not delivered once the collector recovered (got %d spans)", coll.got())
	}
}

// The sender still holds id-less spans decided on arrival and retransmits on a
// NACK, so the forward must not be marked for the spool.
func TestIdlessSpansDecidedOnArrivalAreNotOwned(t *testing.T) {
	cap := &ownCapture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "5s"}, cap)
	if err := b.ExportTraces(context.Background(), payload("checkout", spanSpec{trace: 0, span: 1, end: 10})); err != nil {
		t.Fatal(err)
	}
	got := cap.marks()
	if len(got) != 1 || got[0] {
		t.Fatalf("marks = %v, want exactly one UNMARKED export", got)
	}
}
