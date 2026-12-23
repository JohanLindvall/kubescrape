// SPDX-License-Identifier: MIT

package transform

// These report the cost per touched record and of the whole seam; they enforce
// no budget.

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// benchLogs is a small batch: n records under one resource.
func benchLogs(n int) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("k8s.namespace.name", "ns1")
	lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
	for range n {
		lr := lrs.AppendEmpty()
		lr.Body().SetStr("GET /api/v1/things 200 12ms client=10.0.0.1")
		lr.Attributes().PutStr("level", "info")
	}
	return ld
}

// BenchmarkTransformLogRecord reports ns/record for a no-op pass (the iteration
// floor) and for passes that touch the body.
func BenchmarkTransformLogRecord(b *testing.B) {
	const n = 256
	run := func(b *testing.B, script string) {
		b.Helper()
		prog, err := Compile([]byte(script))
		if err != nil {
			b.Fatal(err)
		}
		ld := benchLogs(n)
		if _, err := prog.logs.runLogs(ld, nil); err != nil { // warm + sanity
			b.Fatal(err)
		}
		if ld.LogRecordCount() != n {
			b.Fatalf("records = %d, want %d (the benchmark script must not drop)", ld.LogRecordCount(), n)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := prog.logs.runLogs(ld, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/record")
	}
	b.Run("noop", func(b *testing.B) {
		run(b, "logs: |\n  def transform(batch):\n      for r in batch:\n          pass\n")
	})
	b.Run("touch-body", func(b *testing.B) {
		run(b, "logs: |\n  def transform(batch):\n      for r in batch:\n          if \"teapot\" in r.body:\n              pass\n")
	})
	// `+` compiles to a call to the guard in limits.go. This is what that costs
	// on the most common shape.
	b.Run("concat-body", func(b *testing.B) {
		run(b, "logs: |\n  def transform(batch):\n      for r in batch:\n          r.body = \"[t] \" + r.body\n")
	})
	b.Run("slice-body", func(b *testing.B) {
		run(b, "logs: |\n  def transform(batch):\n      for r in batch:\n          b = r.body\n          b[1:]\n")
	})
}

// discardExp forwards nothing, so the wrapper benchmarks measure only the seam.
type discardExp struct{}

func (discardExp) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (discardExp) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }
func (discardExp) ExportTraces(context.Context, ptrace.Traces) error    { return nil }

// BenchmarkWrapperNoopScript is the cost of the whole seam: "copy" is the
// unmarked path (deep copy, invocation, prune), "handoff" the in-place one. The
// prune looks for the drop marker in every element's attributes, so the points
// need attributes for its real cost to show.
func BenchmarkWrapperNoopScript(b *testing.B) {
	noop := "  def transform(batch):\n      return\n"
	prog, err := Compile([]byte("logs: |\n" + noop + "metrics: |\n" + noop))
	if err != nil {
		b.Fatal(err)
	}
	w := Wrap(discardExp{}, nil, prog)
	plain, marked := context.Background(), Handoff(context.Background())

	ld := benchLogs(1024)
	b.Run("logs-1024/copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := w.ExportLogs(plain, ld); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("logs-1024/handoff", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := w.ExportLogs(marked, ld); err != nil {
				b.Fatal(err)
			}
		}
	})

	md := benchMetrics(10_000) // iterate_test.go's promscrape-chunk shape
	b.Run("metrics-10k/copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := w.ExportMetrics(plain, md); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("metrics-10k/handoff", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := w.ExportMetrics(marked, md); err != nil {
				b.Fatal(err)
			}
		}
	})

	wide := benchMetrics(10_000)
	dps := wide.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
	for i := 0; i < dps.Len(); i++ {
		attrs := dps.At(i).Attributes()
		for k := range 8 {
			attrs.PutStr(fmt.Sprintf("label_%d", k), "value")
		}
	}
	b.Run("metrics-10k-8attrs/handoff", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := w.ExportMetrics(marked, wide); err != nil {
				b.Fatal(err)
			}
		}
	})
}
