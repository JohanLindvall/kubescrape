// SPDX-License-Identifier: MIT

package servicegraph

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func capturedLog() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

// A full store loses edges, which in Grafana looks like calls that never
// happened. The counter carries the rate; the line must carry the cap and the
// remedy, once and not per span.
func TestPairingStoreFullIsWarnedOnceWithTheCap(t *testing.T) {
	log, dump := capturedLog()
	cfg := Config{MaxItems: 1}.withDefaults()
	wait, err := cfg.wait()
	if err != nil {
		t.Fatal(err)
	}
	st := newEdgeStore(cfg.MaxItems, wait, func(Edge, time.Time) {}, log)

	now := time.Unix(1000, 0)
	// One entry fills it; every later distinct key is refused.
	for i := range 5 {
		st.upsert(now, makeEdgeKey(traceID(byte(i+1)), spanID(1)), sideClient, halfSpan{service: "a"}, nil)
	}
	if st.stats().Dropped == 0 {
		t.Fatal("the store refused nothing; the test does not exercise the cap")
	}
	out := dump()
	if n := strings.Count(out, "pairing store is full"); n != 1 {
		t.Errorf("want exactly one throttled warning, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "maxItems=1") {
		t.Errorf("the warning does not name the cap that bound:\n%s", out)
	}
}

func TestPairingStoreBelowTheCapIsSilent(t *testing.T) {
	log, dump := capturedLog()
	cfg := Config{MaxItems: 64}.withDefaults()
	wait, _ := cfg.wait()
	st := newEdgeStore(cfg.MaxItems, wait, func(Edge, time.Time) {}, log)
	st.upsert(time.Unix(1000, 0), makeEdgeKey(traceID(1), spanID(1)), sideClient, halfSpan{service: "a"}, nil)
	if out := dump(); out != "" {
		t.Errorf("a healthy store logged:\n%s", out)
	}
}

// The counter says requests are missing from the graph; only the line can say
// whose, and a resource with no service.name has to be identified another way.
func TestUnnamedResourceIsWarnedWithIdentityHints(t *testing.T) {
	log, dump := capturedLog()
	p := NewProcessor(Config{}, nil, log)
	base := len(dump())

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("k8s.namespace.name", "shop")
	rs.Resource().Attributes().PutStr("k8s.pod.name", "legacy-7d9")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID(1))
	sp.SetSpanID(spanID(1))
	sp.SetKind(ptrace.SpanKindClient)

	for range 3 {
		p.Consume(td)
	}
	out := dump()[base:]
	if n := strings.Count(out, "no service.name"); n != 1 {
		t.Errorf("want one throttled warning, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "k8s.pod.name=legacy-7d9") {
		t.Errorf("the warning carries nothing that identifies the sender:\n%s", out)
	}
}

func TestNamedResourceIsSilent(t *testing.T) {
	log, dump := capturedLog()
	p := NewProcessor(Config{}, nil, log)
	base := len(dump())
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID(1))
	sp.SetSpanID(spanID(1))
	sp.SetKind(ptrace.SpanKindClient)
	p.Consume(td)
	if out := dump()[base:]; out != "" {
		t.Errorf("a named resource logged:\n%s", out)
	}
}

// The hints are sender-supplied values from an unauthenticated port. The throttle
// bounds how often the line is written; only the clip bounds how large it is.
func TestUnnamedWarningClipsSenderSuppliedValues(t *testing.T) {
	log, dump := capturedLog()
	p := NewProcessor(Config{}, nil, log)
	base := len(dump())

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	// Multi-byte runes, so a byte-boundary cut would produce invalid UTF-8.
	rs.Resource().Attributes().PutStr("k8s.namespace.name", strings.Repeat("é", 200_000))
	rs.Resource().Attributes().PutStr("k8s.pod.name", strings.Repeat("ω", 200_000))
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID(1))
	sp.SetSpanID(spanID(1))
	sp.SetKind(ptrace.SpanKindClient)
	p.Consume(td)

	out := dump()[base:]
	if !strings.Contains(out, "no service.name") {
		t.Fatalf("the warning did not fire:\n%.200s", out)
	}
	// Two clipped values plus the fixed message.
	if len(out) > 1024 {
		t.Errorf("the warning record is %d bytes; sender values reached the line unclipped", len(out))
	}
	if !utf8.ValidString(out) {
		t.Error("the clip cut a UTF-8 sequence in half")
	}
	if !strings.Contains(out, "…") {
		t.Errorf("the clip left no marker, so the operator cannot tell the value was cut:\n%s", out)
	}
}

func TestClipForLogLeavesShortValuesAlone(t *testing.T) {
	if got := clipForLog("shop"); got != "shop" {
		t.Errorf("clipForLog rewrote a short value: %q", got)
	}
	for _, in := range []string{
		strings.Repeat("é", maxLoggedValueBytes),
		strings.Repeat("ω", maxLoggedValueBytes),
		strings.Repeat("😀", maxLoggedValueBytes),
		strings.Repeat("a", maxLoggedValueBytes) + "é",
	} {
		got := clipForLog(in)
		if !utf8.ValidString(got) {
			t.Errorf("clipForLog(%.8q...) produced invalid UTF-8: %q", in, got)
		}
		// The 3-byte marker rides on top of the bound.
		if len(strings.TrimSuffix(got, "…")) > maxLoggedValueBytes {
			t.Errorf("clipForLog returned %d bytes, over the %d-byte bound", len(got), maxLoggedValueBytes)
		}
	}
}

// The unnamed counter must count the same population as the graph. Including
// INTERNAL and UNSPECIFIED spans would inflate the ratio to
// kubescrape_service_graph_completed_total with spans that never form an edge.
func TestUnnamedSpansCountsOnlyTheKindsPairingWouldHaveUsed(t *testing.T) {
	p := NewProcessor(Config{}, nil, discardLog())

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty() // deliberately no service.name
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	kinds := []ptrace.SpanKind{
		ptrace.SpanKindInternal, ptrace.SpanKindInternal, ptrace.SpanKindInternal,
		ptrace.SpanKindUnspecified,
		ptrace.SpanKindClient, ptrace.SpanKindServer,
		ptrace.SpanKindProducer, ptrace.SpanKindConsumer,
	}
	for i, k := range kinds {
		sp := spans.AppendEmpty()
		sp.SetTraceID(traceID(1))
		sp.SetSpanID(spanID(byte(i + 1)))
		sp.SetKind(k)
	}

	before := obs.ServiceGraphUnnamed.Value()
	p.Consume(td)
	if got := obs.ServiceGraphUnnamed.Value() - before; got != 4 {
		t.Errorf("counted %v unnamed spans, want 4 (the client/server/producer/consumer ones): the counter's unit must be the spans pairing would have used, not every span on the resource", got)
	}
}

func TestUnnamedResourceWithNoEdgeCapableSpansIsSilent(t *testing.T) {
	log, dump := capturedLog()
	p := NewProcessor(Config{}, nil, log)
	base := len(dump())

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("k8s.pod.name", "legacy-7d9")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(traceID(1))
	sp.SetSpanID(spanID(1))
	sp.SetKind(ptrace.SpanKindInternal)

	before := obs.ServiceGraphUnnamed.Value()
	p.Consume(td)
	if got := obs.ServiceGraphUnnamed.Value() - before; got != 0 {
		t.Errorf("counted %v unnamed spans for a resource whose spans could never pair", got)
	}
	if out := dump()[base:]; out != "" {
		t.Errorf("warned about a resource that costs the graph nothing:\n%s", out)
	}
}

// Config.Validate does not look at Dimensions, so each dropped entry needs its
// own warning, and it comes from the pure DimensionWarnings so that
// -check-config reports it too.
func TestDroppedDimensionsAreWarnedWithTheKey(t *testing.T) {
	cfg := Config{Dimensions: []string{"http.method", "http.method", "", "http.route"}}
	all := strings.Join(cfg.DimensionWarnings(), "\n")
	if n := strings.Count(all, "repeats an earlier entry"); n != 1 {
		t.Errorf("want one repeat warning, got %d:\n%s", n, all)
	}
	if !strings.Contains(all, `serviceGraph.dimensions[1] "http.method"`) {
		t.Errorf("the warning does not name the dropped key:\n%s", all)
	}
	if n := strings.Count(all, "is empty"); n != 1 {
		t.Errorf("want one empty-entry warning, got %d:\n%s", n, all)
	}

	log, dump := capturedLog()
	p := NewProcessor(cfg, nil, log)
	if len(p.dims) != 2 {
		t.Errorf("resolved %d dimensions, want 2", len(p.dims))
	}
	if out := dump(); strings.Contains(out, "level=WARN") {
		t.Errorf("NewProcessor warned about a dropped dimension; configWarnings owns that line, and a start would print it twice:\n%s", out)
	}
}

func TestCleanDimensionsAreSilent(t *testing.T) {
	log, dump := capturedLog()
	cfg := Config{Dimensions: []string{"http.method", "http.route"}}
	NewProcessor(cfg, nil, log)
	if out := dump(); strings.Contains(out, "level=WARN") {
		t.Errorf("a clean dimension list warned:\n%s", out)
	}
	if w := cfg.DimensionWarnings(); len(w) != 0 {
		t.Errorf("a clean dimension list warned: %q", w)
	}
}

// A start that got past Validate with a bad staleAfter must not apply a
// different eviction policy silently.
func TestUnparseableStaleAfterIsWarned(t *testing.T) {
	log, dump := capturedLog()
	r := NewRegistry(Config{StaleAfter: "nonsense"}, log)
	out := dump()
	if !strings.Contains(out, "staleAfter is invalid") {
		t.Errorf("the fallback to the default eviction age was silent:\n%s", out)
	}
	if got := r.store.StaleAfter(); got != DefaultStaleAfter {
		t.Errorf("staleAfter = %v, want the default %v", got, DefaultStaleAfter)
	}
	log2, dump2 := capturedLog()
	NewRegistry(Config{StaleAfter: "5m"}, log2)
	if out := dump2(); out != "" {
		t.Errorf("a parseable staleAfter warned:\n%s", out)
	}
}
