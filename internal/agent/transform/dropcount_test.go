// SPDX-License-Identifier: MIT

package transform

// What a script drops must be counted. The file is edited by operators and
// hot-reloads, so without a counter a predicate that widened to match
// everything looks like a node with nothing to ship.

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func TestTransformDropsAreCounted(t *testing.T) {
	t.Run("logs", func(t *testing.T) {
		prog, err := compileStarlark("logs", "def transform(batch):\n    for r in batch:\n        if r.body != \"keep\":\n            r.drop()\n")
		if err != nil {
			t.Fatal(err)
		}
		ld := plog.NewLogs()
		sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		for _, body := range []string{"drop", "keep", "drop", "drop"} {
			sl.LogRecords().AppendEmpty().Body().SetStr(body)
		}

		before := obs.TransformDropped.WithLabelValues("logs").Value()
		dropped, err := prog.runLogs(ld, nil)
		if err != nil {
			t.Fatal(err)
		}
		prog.countDropped(dropped)
		if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 3 {
			t.Fatalf("counted %v dropped log records, want 3", got)
		}
		if n := ld.LogRecordCount(); n != 1 {
			t.Fatalf("survivors = %d, want 1", n)
		}
	})

	t.Run("metric data points", func(t *testing.T) {
		// Metrics are counted in points, and a metric dropped whole counts all
		// of its points, so the count does not depend on which drop() the
		// script used.
		prog, err := compileStarlark("metrics", `
def transform(batch):
    for m in batch:
        if m.name == "whole":
            m.drop()
        else:
            for p in m.datapoints:
                if p.attributes["code"] == "500":
                    p.drop()
`)
		if err != nil {
			t.Fatal(err)
		}
		md := pmetric.NewMetrics()
		sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		whole := sm.Metrics().AppendEmpty()
		whole.SetName("whole")
		for range 2 {
			whole.SetEmptySum().DataPoints().AppendEmpty()
		}
		partial := sm.Metrics().AppendEmpty()
		partial.SetName("partial")
		psum := partial.SetEmptySum()
		for _, code := range []string{"200", "500", "500"} {
			p := psum.DataPoints().AppendEmpty()
			p.Attributes().PutStr("code", code)
		}

		before := obs.TransformDropped.WithLabelValues("metrics").Value()
		dropped, err := prog.runMetrics(md, nil)
		if err != nil {
			t.Fatal(err)
		}
		prog.countDropped(dropped)
		// whole: 1 point, since each SetEmptySum replaces the sum; partial: 2.
		wholePoints := 1
		if got := obs.TransformDropped.WithLabelValues("metrics").Value() - before; got != float64(wholePoints+2) {
			t.Fatalf("counted %v dropped data points, want %d", got, wholePoints+2)
		}
	})

	t.Run("spans", func(t *testing.T) {
		prog, err := compileStarlark("traces", "def transform(batch):\n    for s in batch:\n        if s.name != \"keep\":\n            s.drop()\n")
		if err != nil {
			t.Fatal(err)
		}
		td := ptrace.NewTraces()
		ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
		for _, name := range []string{"drop", "keep"} {
			ss.Spans().AppendEmpty().SetName(name)
		}

		before := obs.TransformDropped.WithLabelValues("traces").Value()
		dropped, err := prog.runTraces(td, nil)
		if err != nil {
			t.Fatal(err)
		}
		prog.countDropped(dropped)
		if got := obs.TransformDropped.WithLabelValues("traces").Value() - before; got != 1 {
			t.Fatalf("counted %v dropped spans, want 1", got)
		}
	})
}

// failNTimesExp fails the first n forwards, then delivers.
type failNTimesExp struct {
	capExp
	failsLeft int
}

func (f *failNTimesExp) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if f.failsLeft > 0 {
		f.failsLeft--
		return errTransient
	}
	return f.capExp.ExportLogs(ctx, ld)
}

var errTransient = errors.New("collector unavailable")

// Drops are counted once per delivered batch. A copy-path producer offers the
// same object again and every attempt runs the script again, so counting per
// attempt would follow the length of an outage.
func TestTransformDropsNotDoubleCountedAcrossRetries(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch):\n      for r in batch:\n          if r.body != \"keep\":\n              r.drop()\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &failNTimesExp{failsLeft: 2}
	w := Wrap(next, nil, prog)
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for _, body := range []string{"drop", "keep", "drop"} {
		sl.LogRecords().AppendEmpty().Body().SetStr(body)
	}

	before := obs.TransformDropped.WithLabelValues("logs").Value()
	ctx := context.Background()
	for range 2 { // the producer's transient retries
		if err := w.ExportLogs(ctx, ld); err == nil {
			t.Fatal("want transient failure")
		}
	}
	if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 0 {
		t.Fatalf("counted %v drops across failed attempts; nothing was delivered", got)
	}
	if err := w.ExportLogs(ctx, ld); err != nil {
		t.Fatal(err)
	}
	if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 2 {
		t.Fatalf("counted %v drops after delivery, want 2 (once, not per attempt)", got)
	}
}

func TestTransformNoDropsNoCount(t *testing.T) {
	prog, err := compileStarlark("logs", "def transform(batch):\n    for r in batch:\n        r.attributes[\"seen\"] = \"1\"\n")
	if err != nil {
		t.Fatal(err)
	}
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.LogRecords().AppendEmpty().Body().SetStr("a")

	before := obs.TransformDropped.WithLabelValues("logs").Value()
	dropped, err := prog.runLogs(ld, nil)
	if err != nil {
		t.Fatal(err)
	}
	prog.countDropped(dropped)
	if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 0 {
		t.Fatalf("counter moved by %v with nothing dropped", got)
	}
}

// A failed export counts drops only when the records will not come back. A
// copy-path retry runs the script again, and so does an ingest sender
// retransmitting a handed-off payload. A consumed payload (promscrape,
// cgroupstats) has no source left, so its drops must be counted now.
func TestFailedExportCountsDropsOnlyForProducersThatWillNotRetryTheScript(t *testing.T) {
	prog, err := compileStarlark("logs", "def transform(batch):\n    for r in batch:\n        if r.body != \"keep\":\n            r.drop()\n")
	if err != nil {
		t.Fatal(err)
	}
	program := &Program{logs: prog}
	payload := func() plog.Logs {
		ld := plog.NewLogs()
		sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		for _, body := range []string{"drop", "keep", "drop", "drop"} {
			sl.LogRecords().AppendEmpty().Body().SetStr(body)
		}
		return ld
	}

	t.Run("consumed: counted, because the script never sees them again", func(t *testing.T) {
		next := &failN{fail: 1}
		w := Wrap(next, next, program)
		before := obs.TransformDropped.WithLabelValues("logs").Value()
		if err := w.ExportLogs(Consumed(context.Background()), payload()); err == nil {
			t.Fatal("want the export error")
		}
		if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 3 {
			t.Fatalf("counted %v drops, want 3", got)
		}
	})

	// The ingest shape: the object is handed off, but the sender retransmits
	// the same records and the script drops them again on every attempt.
	t.Run("handed off but re-offered: counted once, on delivery", func(t *testing.T) {
		next := &failN{fail: 1}
		w := Wrap(next, next, program)
		before := obs.TransformDropped.WithLabelValues("logs").Value()
		if err := w.ExportLogs(Handoff(context.Background()), payload()); err == nil {
			t.Fatal("want the export error")
		}
		if err := w.ExportLogs(Handoff(context.Background()), payload()); err != nil {
			t.Fatal(err)
		}
		if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 3 {
			t.Fatalf("counted %v drops for one failed push and its retransmission, want 3", got)
		}
	})

	t.Run("copy path: not counted, because the retry re-runs the script", func(t *testing.T) {
		next := &failN{fail: 1}
		w := Wrap(next, next, program)
		before := obs.TransformDropped.WithLabelValues("logs").Value()
		ld := payload()
		if err := w.ExportLogs(context.Background(), ld); err == nil {
			t.Fatal("want the export error")
		}
		if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 0 {
			t.Fatalf("counted %v drops on the failed attempt, want 0: the retry re-runs the script", got)
		}
		// The retry delivers, and only then do the drops count.
		if err := w.ExportLogs(context.Background(), ld); err != nil {
			t.Fatal(err)
		}
		if got := obs.TransformDropped.WithLabelValues("logs").Value() - before; got != 3 {
			t.Fatalf("counted %v drops over the failure and the retry, want 3", got)
		}
	})
}
