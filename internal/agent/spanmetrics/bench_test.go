// SPDX-License-Identifier: MIT

package spanmetrics

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/agent/tracehash"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func benchTraces(svc string, attrs map[string]string) ptrace.Traces {
	return traces(svc, spanSpec{
		name: "GET /api/v1/orders", kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk,
		dur: 0.012, traceID: tid1, spanID: sid1, attrs: attrs,
	})
}

func BenchmarkConsume(b *testing.B) {
	g := New(Config{})
	td := benchTraces("checkout", map[string]string{"http.route": "/api/v1/orders", "http.method": "GET"})
	g.Consume(td) // warm the series
	b.ReportAllocs()
	for b.Loop() {
		g.Consume(td)
	}
}

// The staleness clock is read once per Consume, not per span, so only a multi-span
// batch shows the real cost.
func BenchmarkConsumeBatch(b *testing.B) {
	g := New(Config{})
	specs := make([]spanSpec, 100)
	for i := range specs {
		specs[i] = spanSpec{
			name: "GET /api/v1/orders", kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk,
			dur: 0.012, traceID: tid1, spanID: sid1,
		}
	}
	td := traces("checkout", specs...)
	g.Consume(td) // warm the series
	b.ReportAllocs()
	for b.Loop() {
		g.Consume(td)
	}
}

// Consume runs on the receiver goroutines for every span the cluster emits. A fmt
// call, a []string per span, or a series key forced onto the heap would each cost
// an allocation.
func TestConsumeAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	for _, tc := range []struct {
		name string
		cfg  Config
		td   ptrace.Traces
	}{
		{"single-span", Config{}, benchTraces("checkout", map[string]string{
			"http.route": "/api/v1/orders", "http.method": "GET",
		})},
		// Extra dimensions grow the key, which must still be built on the stack.
		{"dimensions", Config{Dimensions: []string{"http.route", "http.method"}}, benchTraces("checkout", map[string]string{
			"http.route": "/api/v1/orders", "http.method": "GET",
		})},
		// Rendering an int to a string first allocates for values outside 0-99,
		// so the key must append the value itself.
		{"int-dimension", Config{Dimensions: []string{"http.response.status_code", "server.port"}}, func() ptrace.Traces {
			td := benchTraces("checkout", nil)
			a := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes()
			a.PutInt("http.response.status_code", 200)
			a.PutInt("server.port", 8080)
			return td
		}()},
		// The exemplar predicate runs once per span.
		{"exemplar-keep", Config{ExemplarKeep: func(sp ptrace.Span) bool {
			return tracehash.Keep(sp.TraceID(), tracehash.Threshold(0.5))
		}}, benchTraces("checkout", nil)},
		// Both built-in strings at the truncation cut are the largest key the
		// built-ins can make (keyScratchBytes). A key that outgrows the stack
		// buffer allocates on every span.
		{"names-at-the-cut", Config{}, traces(strings.Repeat("s", cumagg.MaxLabelBytes), spanSpec{
			name: strings.Repeat("n", cumagg.MaxLabelBytes), kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk,
			dur: 0.012, traceID: tid1, spanID: sid1,
		})},
		{"names-past-the-cut", Config{}, traces(strings.Repeat("s", 4096), spanSpec{
			name: strings.Repeat("n", 4096), kind: ptrace.SpanKindUnspecified, status: ptrace.StatusCodeUnset,
			dur: 0.012, traceID: tid1, spanID: sid1,
		})},
		{"batch-of-names-at-the-cut", Config{}, func() ptrace.Traces {
			specs := make([]spanSpec, 100)
			for i := range specs {
				specs[i] = spanSpec{
					name: strings.Repeat("n", cumagg.MaxLabelBytes), kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk,
					dur: 0.012, traceID: tid1, spanID: sid1,
				}
			}
			return traces("checkout", specs...)
		}()},
		{"batch", Config{}, func() ptrace.Traces {
			specs := make([]spanSpec, 100)
			for i := range specs {
				specs[i] = spanSpec{
					name: "GET /api/v1/orders", kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk,
					dur: 0.012, traceID: tid1, spanID: sid1,
				}
			}
			return traces("checkout", specs...)
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := New(tc.cfg)
			td := tc.td
			g.Consume(td) // admit the series
			if allocs := testing.AllocsPerRun(200, func() { g.Consume(td) }); allocs != 0 {
				t.Fatalf("Consume allocates %v times per batch, want 0", allocs)
			}
		})
	}
}

// The benchmarks above measure one warm series in an otherwise empty map. The
// ones below run at the cardinality cap, and with several goroutines taking the
// series mutex once per span as the tier's receivers do.

// cardinalityTraces builds a batch of `n` spans spread over `card` series.
func cardinalityTraces(card, n int) ptrace.Traces {
	specs := make([]spanSpec, n)
	for i := range specs {
		specs[i] = spanSpec{
			// The stride scatters a batch's spans over the map, so the lookup pays
			// for the map's size.
			name:   "GET /api/v1/orders/" + strconv.Itoa((i*7919)%card),
			kind:   ptrace.SpanKindServer,
			status: ptrace.StatusCodeOk,
			dur:    0.012,
			// Distinct, non-empty ids, so the exemplar path runs.
			traceID: pcommon.TraceID{byte(i), byte(i >> 8), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 1},
			spanID:  pcommon.SpanID{byte(i), 2, 3, 4, 5, 6, 7, 8},
		}
	}
	return traces("checkout", specs...)
}

func warmAtCardinality(card int) *Generator {
	g := New(Config{MaxCardinality: card * 2})
	for i := 0; i < card; i += 500 {
		g.Consume(cardinalityTraces(card, min(500, card-i)))
	}
	// One pass over the whole key space, so every series exists.
	for i := 0; i < card; i += 1000 {
		specs := make([]spanSpec, 0, 1000)
		for j := i; j < min(i+1000, card); j++ {
			specs = append(specs, spanSpec{name: "GET /api/v1/orders/" + strconv.Itoa(j),
				kind: ptrace.SpanKindServer, status: ptrace.StatusCodeOk, dur: 0.012})
		}
		g.Consume(traces("checkout", specs...))
	}
	return g
}

func BenchmarkConsumeAtCardinality(b *testing.B) {
	for _, card := range []int{100, 20000} {
		g := warmAtCardinality(card)
		td := cardinalityTraces(card, 200)
		b.Run(strconv.Itoa(card)+"-series", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				g.Consume(td)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/200, "ns/span")
		})
	}
}

// Several goroutines folding into one series map show the mutex hand-off that a
// serial benchmark cannot.
func BenchmarkConsumeParallel(b *testing.B) {
	g := warmAtCardinality(20000)
	td := cardinalityTraces(20000, 200)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			g.Consume(td)
		}
	})
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/200, "ns/span")
}

// BenchmarkExportAtCardinality is about what a render at the cap allocates: that
// garbage is charged to the tier's heap. It runs once a minute, so its wall clock
// matters little.
func BenchmarkExportAtCardinality(b *testing.B) {
	g := warmAtCardinality(20000)
	exp := &nopMetricsExporter{}
	res := pcommon.NewResource()
	res.Attributes().PutStr("service.name", "kubescrape-agent")
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := g.Export(ctx, exp, res); err != nil {
			b.Fatal(err)
		}
	}
}

type nopMetricsExporter struct{}

func (nopMetricsExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }
