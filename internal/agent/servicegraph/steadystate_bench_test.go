// SPDX-License-Identifier: MIT

package servicegraph

import (
	"encoding/binary"
	"strconv"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// steadyStore fills a processor with `live` unpaired client halves, what a shard
// holds between requests: a large map whose entries are cold in cache. The clock is
// parked so nothing expires under the measurement.
func steadyStore(b *testing.B, live int, dims []string, sink EdgeSink) *Processor {
	b.Helper()
	p := NewProcessor(Config{MaxItems: live * 4, Wait: "10s", Dimensions: dims}, sink, discardLog())
	now := t0
	p.now = func() time.Time { return now }
	const chunk = 500
	for i := 0; i < live; i += chunk {
		p.Consume(unpairableClientSpans(i, min(chunk, live-i)))
	}
	if got := p.Stats().Items; got != live {
		b.Fatalf("setup: store holds %d half-edges, want %d", got, live)
	}
	return p
}

// pairingBatch is `traces` requests, each a client span and its server span, so
// half the spans insert and half complete an edge.
func pairingBatch(base, traces int) ptrace.Traces {
	return pairingBatchAttrs(base, traces, map[string]string{"http.request.method": "GET", "peer.service": "orders"})
}

// realisticSpanAttrs is what otelhttp puts on a span. Every attribute lookup is a
// linear scan of that list, so a two-attribute fixture underprices them.
var realisticSpanAttrs = map[string]string{
	"http.request.method":       "GET",
	"url.full":                  "https://orders.shop.svc.cluster.local/api/v2/orders/8f3a/shipments?expand=carrier",
	"url.path":                  "/api/v2/orders/8f3a/shipments",
	"url.scheme":                "https",
	"server.address":            "orders.shop.svc.cluster.local",
	"server.port":               "8443",
	"http.response.status_code": "200",
	"user_agent.original":       "checkout/2.14.3 (linux; go1.24.2) otelhttp/0.58.0",
	"network.protocol.version":  "1.1",
	"peer.service":              "orders",
	"enduser.id":                "usr_01HQ8ZK3M4N5P6Q7R8S9T0V1W2",
	"shop.tenant":               "acme-nordics",
	"http.request.resend":       "true",
	"http.request.body.size":    "0",
}

func pairingBatchAttrs(base, traces int, attrs map[string]string) ptrace.Traces {
	spans := make([]sgSpan, 0, traces*2)
	for i := base; i < base+traces; i++ {
		var tid pcommon.TraceID
		var sid pcommon.SpanID
		binary.BigEndian.PutUint64(tid[8:], uint64(i+1))
		binary.BigEndian.PutUint64(sid[:], uint64(i+1))
		spans = append(spans,
			sgSpan{name: "GET /orders", kind: ptrace.SpanKindClient, dur: 0.10, traceID: tid, spanID: sid, attrs: attrs},
			sgSpan{name: "GET /orders", kind: ptrace.SpanKindServer, dur: 0.09, traceID: tid, spanID: spanID(0x7f), parentID: sid, attrs: attrs})
	}
	return sgTraces("checkout", spans...)
}

// BenchmarkConsumeSteadyState pairs into a store that already holds a full working
// set of half-edges.
func BenchmarkConsumeSteadyState(b *testing.B) {
	for _, live := range []int{100, 10000} {
		p := steadyStore(b, live, nil, &countSink{})
		td := pairingBatch(live+1, 100) // 200 spans: 100 inserts, 100 completions
		b.Run(strconv.Itoa(live)+"-live", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				p.Consume(td)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/200, "ns/span")
		})
	}
}

func BenchmarkConsumeSteadyStateRealisticAttrs(b *testing.B) {
	p := steadyStore(b, 10000, nil, &countSink{})
	td := pairingBatchAttrs(10001, 100, realisticSpanAttrs)
	b.ReportAllocs()
	for b.Loop() {
		p.Consume(td)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/200, "ns/span")
}

// The metric Registry as the sink, so the completed edge pays for its series key
// and fold as in production.
func BenchmarkConsumeSteadyStateIntoRegistry(b *testing.B) {
	p := steadyStore(b, 10000, []string{"http.request.method", "peer.service"}, NewRegistry(Config{}, nil))
	td := pairingBatch(10001, 100)
	b.ReportAllocs()
	for b.Loop() {
		p.Consume(td)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/200, "ns/span")
}

// A map grown to the cap must not cost an allocation per lookup.
func TestConsumeSteadyStateIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	p := NewProcessor(Config{MaxItems: 40000, Wait: "10s"}, &countSink{}, discardLog())
	now := t0
	p.now = func() time.Time { return now }
	for i := 0; i < 10000; i += 500 {
		p.Consume(unpairableClientSpans(i, 500))
	}
	td := pairingBatch(10001, 100)
	p.Consume(td) // warm the free list and the join scratch
	if n := testing.AllocsPerRun(50, func() { p.Consume(td) }); n != 0 {
		t.Errorf("Consume allocates %v times per 200-span batch against a full store, want 0", n)
	}
}
