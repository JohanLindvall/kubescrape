// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"context"
	"encoding/binary"
	"runtime"
	"strconv"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// The receive path runs once per pushed span under one mutex. A buffered span
// must be copied out of the request, and pdata's CopyTo allocates, as do a new
// trace's entry and groups. Nothing else may: no per-call maps, per-span slices,
// label lookups, or payload for a push that is only buffered.

// discard is a no-op exporter, so the benchmarks measure only this package.
type discard struct{}

func (discard) ExportTraces(context.Context, ptrace.Traces) error { return nil }

// reset empties the buffer without deciding anything, so a long benchmark does
// not measure its own growth.
func (b *Buffer) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	// clear() rather than fresh maps, whose allocation would show in the
	// numbers.
	clear(b.trace)
	b.order = b.order[:0]
	b.head = 0
	b.spans = 0
	clear(b.cache.m)
	b.cache.fifo = b.cache.fifo[:0]
	b.cache.head = 0
}

func benchBuffer(b *testing.B, spansPerTrace int) *Buffer {
	b.Helper()
	buf, err := New(Config{
		Config:           alwaysCfg(),
		DecisionWait:     "1m",
		MaxTraces:        1 << 20,
		MaxSpans:         1 << 22,
		MaxSpansPerTrace: spansPerTrace,
	}, discard{}, nil)
	if err != nil {
		b.Fatal(err)
	}
	return buf
}

// Every span belongs to a trace not seen before, so each pays for its own
// entry: the worst case.
func BenchmarkReceiveNewTraces(b *testing.B) {
	const batches, spans = 64, 20
	payloads := make([]ptrace.Traces, batches)
	for p := range payloads {
		specs := make([]spanSpec, spans)
		for i := range specs {
			id := uint64(p*spans + i)
			specs[i] = spanSpec{trace: id, span: id, end: 10, attrs: map[string]any{
				"http.route": "/api/v1/orders", "http.status_code": 200,
			}}
		}
		payloads[p] = payload("checkout", specs...)
	}
	buf := benchBuffer(b, 1<<20)
	ctx := context.Background()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if i%batches == 0 {
			buf.reset() // amortized over batches*spans spans: below the reporting floor
		}
		if err := buf.ExportTraces(ctx, payloads[i%batches]); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

func BenchmarkReceiveExistingTrace(b *testing.B) {
	const spans = 20
	specs := make([]spanSpec, spans)
	for i := range specs {
		specs[i] = spanSpec{trace: 1, span: uint64(i), end: 10, attrs: map[string]any{
			"http.route": "/api/v1/orders", "http.status_code": 200,
		}}
	}
	td := payload("checkout", specs...)
	buf := benchBuffer(b, 1<<20)
	ctx := context.Background()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if i%512 == 0 {
			buf.reset()
		}
		if err := buf.ExportTraces(ctx, td); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

// decidedDropBuffer returns a buffer that has already decided trace 5 DROP, so
// pushing td again takes the late path.
func decidedDropBuffer(t testing.TB) (*Buffer, ptrace.Traces, context.Context) {
	t.Helper()
	td := payload("checkout", spanSpec{trace: 5, span: 1, end: 10})
	buf, err := New(Config{Config: errorsCfg(), DecisionWait: "1ms"}, discard{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	clk := newClock()
	buf.now = clk.now
	ctx := context.Background()
	if err := buf.ExportTraces(ctx, td); err != nil {
		t.Fatal(err)
	}
	clk.advance(time.Second)
	buf.Sweep(ctx) // decides DROP (no error span) and caches the verdict
	clk.advance(-time.Second)
	return buf, td, ctx
}

// A sampling shard spends most of its time here;
// TestReceiveLateDropAllocationBudget holds it at zero allocations.
func BenchmarkReceiveLateDrop(b *testing.B) {
	buf, td, ctx := decidedDropBuffer(b)
	b.ReportAllocs()
	for b.Loop() {
		if err := buf.ExportTraces(ctx, td); err != nil {
			b.Fatal(err)
		}
	}
}

// Every span of every dropped trace comes through here, so any allocation is a
// per-span cost on the receive path.
func TestReceiveLateDropAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	buf, td, ctx := decidedDropBuffer(t)
	if err := buf.ExportTraces(ctx, td); err != nil { // warm the grouping scratch
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := buf.ExportTraces(ctx, td); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("the decided-drop receive path allocates %v times per push, want 0", allocs)
	}
}

// A span whose trace was decided KEEP: copied into an outgoing payload and
// forwarded on this goroutine.
func BenchmarkReceiveLateKeep(b *testing.B) {
	td := payload("checkout", spanSpec{trace: 5, span: 1, end: 10})
	buf, err := New(Config{Config: alwaysCfg(), DecisionWait: "1ms"}, discard{}, nil)
	if err != nil {
		b.Fatal(err)
	}
	clk := newClock()
	buf.now = clk.now
	ctx := context.Background()
	if err := buf.ExportTraces(ctx, td); err != nil {
		b.Fatal(err)
	}
	clk.advance(time.Second)
	buf.Sweep(ctx)
	clk.advance(-time.Second)

	b.ReportAllocs()
	for b.Loop() {
		if err := buf.ExportTraces(ctx, td); err != nil {
			b.Fatal(err)
		}
	}
}

// The whole cycle: 1000 spans (100 traces of 10) pushed, then decided and
// exported in one pass. The receive path dominates.
func BenchmarkDecide(b *testing.B) {
	const traces, spans = 100, 10
	specs := make([]spanSpec, 0, traces*spans)
	for t := range traces {
		for s := range spans {
			specs = append(specs, spanSpec{trace: uint64(t), span: uint64(t*spans + s), end: 10,
				attrs: map[string]any{"http.route": "/api/v1/orders"}})
		}
	}
	td := payload("checkout", specs...)
	buf := benchBuffer(b, 1<<20)
	clk := newClock()
	buf.now = clk.now
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := buf.ExportTraces(ctx, td); err != nil {
			b.Fatal(err)
		}
		clk.advance(2 * time.Minute)
		buf.Sweep(ctx)
	}
}

// The buffer and the decision cache are maps keyed by 16-byte trace ids, so
// their cost depends on how full they are. A shard in steady state holds
// thousands of traces and a full cache, which the benchmarks above do not show.

// fillBuffer parks `traces` one-span traces in the buffer, with the clock
// stopped so that nothing is decided.
func fillBuffer(b *testing.B, buf *Buffer, traces int) {
	b.Helper()
	ctx := context.Background()
	const chunk = 200
	for base := 0; base < traces; base += chunk {
		specs := make([]spanSpec, 0, chunk)
		for i := base; i < min(base+chunk, traces); i++ {
			specs = append(specs, spanSpec{trace: uint64(i), span: uint64(i), end: 10})
		}
		if err := buf.ExportTraces(ctx, payload("checkout", specs...)); err != nil {
			b.Fatal(err)
		}
	}
	if got := buf.Stats().Traces; got != traces {
		b.Fatalf("setup: %d traces buffered, want %d", got, traces)
	}
}

// BenchmarkReceiveAtOccupancy pushes 20 spans of new traces into a buffer that
// already holds other traces.
func BenchmarkReceiveAtOccupancy(b *testing.B) {
	for _, live := range []int{20, 20000} {
		const batches, spans = 64, 20
		payloads := make([]ptrace.Traces, batches)
		for p := range payloads {
			specs := make([]spanSpec, spans)
			for i := range specs {
				id := uint64(1<<32 + p*spans + i)
				specs[i] = spanSpec{trace: id, span: id, end: 10, attrs: map[string]any{
					"http.route": "/api/v1/orders", "http.status_code": 200,
				}}
			}
			payloads[p] = payload("checkout", specs...)
		}
		buf := benchBuffer(b, 1<<20)
		clk := newClock()
		buf.now = clk.now
		fillBuffer(b, buf, live)
		ctx := context.Background()
		b.Run(strconv.Itoa(live)+"-live", func(b *testing.B) {
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if err := buf.ExportTraces(ctx, payloads[i%batches]); err != nil {
					b.Fatal(err)
				}
				i++
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/spans, "ns/span")
		})
	}
}

// BenchmarkReceiveLateDropAtCacheSize measures the late drop against a decision
// cache at its configured capacity.
func BenchmarkReceiveLateDropAtCacheSize(b *testing.B) {
	for _, cached := range []int{1, 100000} {
		buf, td, ctx := decidedDropBuffer(b)
		for i := range cached {
			var id pcommon.TraceID
			binary.BigEndian.PutUint64(id[8:], uint64(i)+1000)
			buf.cache.put(id, false, 0, buf.now())
		}
		b.Run(strconv.Itoa(cached)+"-cached", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := buf.ExportTraces(ctx, td); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Dropping is a tail sampler's most common verdict and runs once per trace
// under the mutex every receiver shares. Only the amortized growth of reused
// slices may allocate.
func TestDropDecisionAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	per := decisionAllocsPerTrace(t, errorsCfg())
	t.Logf("%.3f allocations per dropped trace", per)
	if per > 0.05 {
		t.Fatalf("a drop decision allocates %.2f times, want ~0 (amortized slice growth only)", per)
	}
}

// A kept trace's ResourceSpans are moved into the outbound payload, not copied,
// so a keep costs only the amortized growth of that slice and a share of the
// one send.
func TestKeepDecisionAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	per := decisionAllocsPerTrace(t, alwaysCfg())
	t.Logf("%.3f allocations per kept trace", per)
	if per > 0.05 {
		t.Fatalf("a keep decision allocates %.2f times, want ~0 (amortized slice growth and one send per drain only)", per)
	}
}

// decisionAllocsPerTrace returns the allocations per trace of one Sweep that
// decides 1000 one-span traces under cfg. Receiving them is not measured.
func decisionAllocsPerTrace(t *testing.T, cfg tailsample.Config) float64 {
	t.Helper()
	const traces = 1000 // under the cache map's 1024-entry size hint, so the map never grows here
	b, clk := newTestBuffer(t, Config{Config: cfg, DecisionWait: "5s"}, discard{})
	ctx := context.Background()
	specs := make([]spanSpec, traces)
	for i := range specs {
		specs[i] = spanSpec{trace: uint64(i) + 1, span: 1, end: 5}
	}
	if err := b.ExportTraces(ctx, payload("checkout", specs...)); err != nil {
		t.Fatal(err)
	}
	clk.advance(10 * time.Second)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b.Sweep(ctx)
	runtime.ReadMemStats(&after)

	if st := b.Stats(); st != (Stats{}) {
		t.Fatalf("the sweep left %+v buffered: the measurement is not of %d decisions", st, traces)
	}
	return float64(after.Mallocs-before.Mallocs) / traces
}
