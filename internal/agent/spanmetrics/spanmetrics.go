// SPDX-License-Identifier: MIT

// Package spanmetrics derives RED metrics from ingested OTLP spans, following the
// OpenTelemetry spanmetrics conventions: a `calls` counter, a `size` counter
// (span bytes) and a `duration` histogram (seconds, with exemplars), by
// service.name, span.name, span.kind, status.code and configured attributes.
//
// It is a tap in the trace tier's owner chain (cmd/kubescrape-agent's
// buildOwnerChain). It must sit after the re-shard hop, so each span is counted
// once and the counters sum across shards, and above the samplers, so the metrics
// describe all traffic.
//
// It does not use metrics.Registry, which cannot express exemplars. The series
// store, eviction and export loop are agent/cumagg, shared with
// agent/servicegraph.
package spanmetrics

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const scopeName = "github.com/JohanLindvall/kubescrape/agent/spanmetrics"

// Built-in dimension label names.
const (
	dimService = "service.name"
	dimSpan    = "span.name"
	dimKind    = "span.kind"
	dimStatus  = "status.code"
)

// builtinDims must match the order observe and dims emit them in.
var builtinDims = []string{dimService, dimSpan, dimKind, dimStatus}

// builtins is the collision guard for configured dimensions (cumagg.Builtins).
// It includes `le`, which the OTLP to Prometheus mapping adds to the duration
// histogram's points.
var builtins = cumagg.NewBuiltins(append(slices.Clone(builtinDims), "le")...)

// defaultBuckets are the classic spanmetrics latency boundaries in SECONDS.
var defaultBuckets = []float64{0.002, 0.004, 0.006, 0.008, 0.01, 0.05, 0.1, 0.2, 0.4, 0.8, 1, 1.4, 2, 5, 10, 15}

const (
	defaultNamePrefix     = "traces.span.metrics"
	defaultMaxCardinality = 20000
	// defaultStaleAfter must outlast the gaps of a slow but live endpoint, yet
	// free the slots of one-off span names within about one alerting window.
	defaultStaleAfter = 15 * time.Minute
)

// keyScratchBytes sizes observe's stack buffer for the series key. A longer key
// is allocated on the heap for every span, so it must hold the built-ins at their
// truncation limit (builtinKeyMax: length prefixes plus values). The rest is
// headroom for short configured dimensions; long ones can still spill.
const (
	keyScratchBytes = 640
	builtinKeyMax   = 2*(2+cumagg.MaxLabelBytes) +
		(1 + len("SPAN_KIND_UNSPECIFIED")) + (1 + len("STATUS_CODE_UNSET"))
)

// Fails to compile when keyScratchBytes is below builtinKeyMax.
var _ [keyScratchBytes - builtinKeyMax]struct{}

// Exporter sends one OTLP metrics payload; satisfied by otlpexport.Client.
type Exporter = cumagg.Exporter

// Config tunes the generator. The zero value is valid and uses the defaults.
type Config struct {
	// NamePrefix prefixes the span-metric names (default "traces.span.metrics",
	// giving .calls, .size and .duration).
	NamePrefix string `json:"namePrefix,omitempty"`
	// Buckets are the duration histogram boundaries in SECONDS (default: the
	// spanmetrics latency buckets).
	Buckets []float64 `json:"buckets,omitempty"`
	// Dimensions are extra span (falling back to resource) attribute keys to add
	// as labels, beyond the four built-ins. A missing attribute yields "".
	Dimensions []string `json:"dimensions,omitempty"`
	// MaxCardinality caps the number of distinct dimension tuples (default
	// 20000, 0 = default). A span with a new tuple over the cap is counted as
	// dropped and still forwarded; existing tuples keep reporting.
	MaxCardinality int `json:"maxCardinality,omitempty"`
	// Exemplars attaches a trace/span-id exemplar to the duration histogram: the
	// latest per bucket, reset after each delivered export. nil means true. Only
	// a span ExemplarKeep admits anchors one.
	Exemplars *bool `json:"exemplars,omitempty"`
	// StaleAfter evicts a series not observed for this long (a Go duration;
	// empty = 15m, "0" disables eviction, negative is refused). A string because
	// the config decoder cannot parse "15m" into a time.Duration.
	StaleAfter string `json:"staleAfter,omitempty"`

	// ExemplarKeep, when set, reports whether a span will be exported. A refused
	// span is counted but anchors no exemplar, since its trace link would be
	// dead. The tier wires tracesample.Sampler.SpanKept; the rate cap and the
	// tail sampler's later verdict are not predictable here, so those can still
	// leave dead links.
	//
	// It runs per span outside the series lock: it must be safe for concurrent
	// use and must not allocate. Wiring, not config.
	ExemplarKeep func(ptrace.Span) bool `json:"-"`

	// Logger is wiring, not config; nil means slog.Default().
	Logger *slog.Logger `json:"-"`
}

// staleAfterField is StaleAfter's config path, for messages.
const staleAfterField = "traceMetrics.staleAfter"

func (c Config) staleAfter() (time.Duration, error) {
	return cumagg.ParseStaleAfter(staleAfterField, c.StaleAfter, defaultStaleAfter)
}

// DimensionWarnings is one sentence per configured dimension New will drop
// (empty, a built-in, a repeat). configWarnings in cmd/kubescrape-agent emits
// these; New logs drops only at Debug, or a start would print each twice.
func (c Config) DimensionWarnings() []string {
	return builtins.DimensionWarnings(dimensionsField, c.Dimensions)
}

// dimensionsField is Dimensions' config path, for messages.
const dimensionsField = "traceMetrics.dimensions"

// Validate reports a malformed config. New itself falls back to defaults.
func (c Config) Validate() error {
	if _, err := c.staleAfter(); err != nil {
		return err
	}
	if c.MaxCardinality < 0 {
		return errors.New("maxCardinality must not be negative")
	}
	return cumagg.ValidateBuckets("buckets", c.Buckets)
}

// Generator aggregates spans into calls/size/duration metrics. Safe for
// concurrent Consume from the ingest goroutines.
type Generator struct {
	prefix       string
	names        []string // full dimension label names (built-ins + extras), in order
	extra        []string
	bounds       []float64 // histogram bucket bounds, ascending, seconds
	exemplars    bool
	exemplarKeep func(ptrace.Span) bool
	now          func() time.Time

	store *cumagg.Store[*spanSeries]

	// renderMu serializes renders so snaps can be reused. Lock order: renderMu
	// before the store's mutex, never the reverse.
	renderMu sync.Mutex
	snaps    cumagg.Snapshotter[*spanSeries, spanSnapshot]
}

// spanSnapshot is one series' state at render time. dims is aliased (never
// mutated after admission); the histogram must be a copy, because Consume writes
// it under the mutex the build runs without.
type spanSnapshot struct {
	dims  []string
	calls uint64
	size  int64
	start time.Time
	dur   cumagg.HistSnap
}

type spanSeries struct {
	cumagg.Meta
	dims  []string // dimension values, aligned with Generator.names
	calls uint64
	size  int64
	dur   cumagg.Hist // the duration histogram, len(bounds)+1 buckets
}

// resetExemplars is the store's after-delivery hook (a failed send keeps them).
func (s *spanSeries) resetExemplars() { s.dur.ClearExemplars() }

// clock reads g.now on each call, so a test replacing it also replaces the
// store's clock.
func (g *Generator) clock() time.Time { return g.now() }

// New builds a generator from cfg.
func New(cfg Config) *Generator {
	prefix := cfg.NamePrefix
	if prefix == "" {
		prefix = defaultNamePrefix
	}
	maxCard := cfg.MaxCardinality
	if maxCard <= 0 {
		maxCard = defaultMaxCardinality
	}
	ex := true
	if cfg.Exemplars != nil {
		ex = *cfg.Exemplars
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	// Dropped dimensions are only a Debug line here; see DimensionWarnings.
	names := append([]string(nil), builtinDims...)
	names = append(names, builtins.Configure(dimensionsField, cfg.Dimensions, log)...)
	stale := cumagg.ResolveStaleAfter(staleAfterField, cfg.StaleAfter, defaultStaleAfter, log)
	g := &Generator{
		prefix:       prefix,
		names:        names,
		extra:        names[len(builtinDims):], // the configured dimensions, aliased (never diverges from names)
		bounds:       boundsOrDefault(cfg.Buckets),
		exemplars:    ex,
		exemplarKeep: cfg.ExemplarKeep,
		now:          time.Now,
	}
	nb := len(g.bounds) + 1
	g.snaps = cumagg.Snapshotter[*spanSeries, spanSnapshot]{
		CopyLocked: copySpanSeries,
		Fit:        func(e *spanSnapshot) { e.dur.Fit(nb) },
		Release:    func(e *spanSnapshot) { e.dims = nil },
	}
	g.store = cumagg.NewStore(cumagg.Options[*spanSeries]{
		Scope:          scopeName,
		Name:           "span metrics",
		MaxCardinality: maxCard,
		StaleAfter:     stale,
		Dropped:        obs.SpanMetricsDropped,
		Evicted:        obs.SpanMetricsEvicted,
		Now:            g.clock,
		NewSeries:      func() *spanSeries { return &spanSeries{} },
		Render:         g.renderRED,
		ResetExemplars: (*spanSeries).resetExemplars,
	})
	return g
}

// boundsOrDefault returns a sorted copy of b, or the default buckets when empty.
func boundsOrDefault(b []float64) []float64 {
	if len(b) == 0 {
		b = defaultBuckets
	}
	out := append([]float64(nil), b...)
	sort.Float64s(out)
	return out
}

// Consume aggregates every span in td and never mutates it. Safe for concurrent
// use. The series mutex is taken per span: a hold per batch would let the sender
// choose how long the lock is held, and measured no faster.
func (g *Generator) Consume(td ptrace.Traces) {
	// One clock read per batch: it only feeds staleness eviction.
	now := g.now()
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		resAttrs := rs.Resource().Attributes()
		svc := cumagg.AttrStr(resAttrs, dimService)
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				g.observe(spans.At(k), resAttrs, svc, now)
			}
		}
	}
}

func (g *Generator) observe(span ptrace.Span, resAttrs pcommon.Map, svc string, now time.Time) {
	// The key is built on the stack, so a warm lookup allocates nothing. Every
	// part must be cut exactly where dims() cuts the rendered value, or two keys
	// yield one label set (a duplicate series; see cumagg.Trunc).
	var keyScratch [keyScratchBytes]byte
	key := keyScratch[:0]
	key = cumagg.AppendKeyPart(key, cumagg.Trunc(svc))
	key = cumagg.AppendKeyPart(key, cumagg.Trunc(span.Name()))
	key = cumagg.AppendKeyPart(key, kindStr(span.Kind()))
	key = cumagg.AppendKeyPart(key, statusStr(span.Status().Code()))
	for _, k := range g.extra {
		// Appended from the value: rendering an Int to a string first would
		// allocate per span. Must stay byte-identical to cumagg.DimStr, which
		// dims() renders.
		if v, ok := cumagg.DimValue(span.Attributes(), resAttrs, k); ok {
			key = cumagg.AppendValueKeyPart(key, v)
		} else {
			key = cumagg.AppendKeyPart(key, "")
		}
	}
	d := cumagg.SpanSeconds(span)
	sz := spanSize(span)
	idx := cumagg.BucketIndex(g.bounds, d)
	ex := g.exemplars && (g.exemplarKeep == nil || g.exemplarKeep(span))

	g.store.Lock()
	s, fresh, ok := g.store.AdmitLocked(key, now)
	if !ok {
		g.store.Unlock() // over the cardinality cap; AdmitLocked counted it
		return
	}
	if fresh {
		s.dims = g.dims(span, resAttrs, svc)
	}
	s.calls++
	s.size += sz
	nb := len(g.bounds) + 1
	s.dur.Observe(idx, nb, d)
	if ex {
		s.dur.SetExemplar(idx, nb, d, span.EndTimestamp(), span.TraceID(), span.SpanID())
	}
	g.store.ObservedLocked(s, now)
	g.store.Unlock()
}

// dims materializes a new series' dimension values. cumagg.Retain clones what it
// cuts, so a series does not pin the sender's payload.
func (g *Generator) dims(span ptrace.Span, resAttrs pcommon.Map, svc string) []string {
	vals := make([]string, 0, len(g.names))
	vals = append(vals, cumagg.Retain(svc), cumagg.Retain(span.Name()),
		kindStr(span.Kind()), statusStr(span.Status().Code()))
	for _, k := range g.extra {
		vals = append(vals, cumagg.Retain(cumagg.DimStr(span.Attributes(), resAttrs, k)))
	}
	return vals
}

// kindNames and statusNames are the span.kind and status.code label values: the
// OTLP enum spellings the Collector's spanmetrics connector and Tempo write.
// pdata's String() spells them differently, and dashboards and alerts selecting
// on these labels would match nothing. A value outside the enum renders "".
var (
	kindNames = [...]string{
		ptrace.SpanKindUnspecified: "SPAN_KIND_UNSPECIFIED",
		ptrace.SpanKindInternal:    "SPAN_KIND_INTERNAL",
		ptrace.SpanKindServer:      "SPAN_KIND_SERVER",
		ptrace.SpanKindClient:      "SPAN_KIND_CLIENT",
		ptrace.SpanKindProducer:    "SPAN_KIND_PRODUCER",
		ptrace.SpanKindConsumer:    "SPAN_KIND_CONSUMER",
	}
	statusNames = [...]string{
		ptrace.StatusCodeUnset: "STATUS_CODE_UNSET",
		ptrace.StatusCodeOk:    "STATUS_CODE_OK",
		ptrace.StatusCodeError: "STATUS_CODE_ERROR",
	}
)

// kindStr is the span.kind label value.
func kindStr(k ptrace.SpanKind) string {
	if uint32(k) < uint32(len(kindNames)) {
		return kindNames[k]
	}
	return ""
}

// statusStr is the status.code label value.
func statusStr(c ptrace.StatusCode) string {
	if uint32(c) < uint32(len(statusNames)) {
		return statusNames[c]
	}
	return ""
}

// Run exports every interval until ctx is done, then once more on a detached
// context (cumagg.Store.Run).
func (g *Generator) Run(ctx context.Context, exp Exporter, interval time.Duration, res pcommon.Resource, log *slog.Logger) {
	g.store.Run(ctx, exp, interval, res, log)
}

// Export renders the current cumulative aggregate under res and sends it once.
// Exemplars are cleared only after a successful send.
func (g *Generator) Export(ctx context.Context, exp Exporter, res pcommon.Resource) error {
	return g.store.Export(ctx, exp, res)
}

// renderRED writes the three RED metrics for every live series (the store's
// Render callback). It copies series under the store lock in chunks and builds
// the payload without it: Consume takes that lock per span with an ingest RPC
// waiting, so holding it for the whole build would stall every trace push.
func (g *Generator) renderRED(sm pmetric.ScopeMetrics, now time.Time) {
	g.renderMu.Lock()
	defer g.renderMu.Unlock()

	snap := g.snaps.Take(g.store, now)
	if len(snap) == 0 {
		return
	}

	ts := pcommon.NewTimestampFromTime(now)
	calls := cumagg.SumMetric(sm, g.prefix+".calls", "Count of spans observed, by dimensions.", "")
	size := cumagg.SumMetric(sm, g.prefix+".size", "Total size of spans observed, in bytes.", "By")
	dur := cumagg.HistMetric(sm, g.prefix+".duration", "Span duration in seconds, by dimensions.")
	for i := range snap {
		s := &snap[i]
		// A series admitted after Export's clock read starts past ts; unclamped,
		// its first interval would be inverted.
		start := cumagg.ClampStart(pcommon.NewTimestampFromTime(s.start), ts)
		cp := calls.AppendEmpty()
		putDims(cp.Attributes(), g.names, s.dims)
		cp.SetStartTimestamp(start)
		cp.SetTimestamp(ts)
		cp.SetIntValue(int64(s.calls))

		zp := size.AppendEmpty()
		putDims(zp.Attributes(), g.names, s.dims)
		zp.SetStartTimestamp(start)
		zp.SetTimestamp(ts)
		zp.SetIntValue(s.size)

		hp := dur.AppendEmpty()
		putDims(hp.Attributes(), g.names, s.dims)
		cumagg.PutHistPoint(hp, &s.dur, g.bounds, start, ts)
	}
}

// copySpanSeries runs under the store lock.
func copySpanSeries(e *spanSnapshot, s *spanSeries) {
	e.dims = s.dims // aliased
	e.calls, e.size, e.start = s.calls, s.size, s.Start
	e.dur.CopyFrom(&s.dur)
}

// Tap returns a TracesExporter that forwards each batch to inner and then runs it
// through Consume. It must see enriched spans.
func (g *Generator) Tap(inner TracesExporter) TracesExporter {
	return &tap{gen: g, inner: inner}
}

// TracesExporter forwards traces onward.
type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

type tap struct {
	gen   *Generator
	inner TracesExporter
}

func (t *tap) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	// Aggregate only after a successful forward: the sender re-pushes a failed
	// batch, which would otherwise count twice in cumulative counters. (A retry
	// after a lost ack still double-counts.)
	if err := t.inner.ExportTraces(ctx, td); err != nil {
		return err
	}
	t.gen.Consume(td)
	return nil
}

// --- span sizing ---

// spanSize approximates the span's OTLP encoded size without allocating.
func spanSize(span ptrace.Span) int64 {
	n := int64(len(span.Name()) + 24) // name + trace id (16) + span id (8)
	n += attrsSize(span.Attributes())
	events := span.Events()
	for i := 0; i < events.Len(); i++ {
		e := events.At(i)
		n += int64(len(e.Name())) + attrsSize(e.Attributes())
	}
	links := span.Links()
	for i := 0; i < links.Len(); i++ {
		n += 24 + attrsSize(links.At(i).Attributes())
	}
	return n
}

func attrsSize(m pcommon.Map) int64 {
	var n int64
	m.Range(func(k string, v pcommon.Value) bool {
		n += int64(len(k) + valueSize(v))
		return true
	})
	return n
}

// valueSize estimates an attribute value's size without allocating (AsString
// would). Slices and maps are sized by their contents. The recursion is bounded
// by otlpingest's nesting guard at the receive seam.
func valueSize(v pcommon.Value) int {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return len(v.Str())
	case pcommon.ValueTypeBytes:
		return v.Bytes().Len()
	case pcommon.ValueTypeBool:
		return 1
	case pcommon.ValueTypeSlice:
		s := v.Slice()
		n := 0
		for i := 0; i < s.Len(); i++ {
			n += valueSize(s.At(i))
		}
		return n
	case pcommon.ValueTypeMap:
		return int(attrsSize(v.Map()))
	default: // int, double, empty
		return 8
	}
}

func putDims(a pcommon.Map, names, dims []string) {
	// Without this the map regrows for every point of every export.
	a.EnsureCapacity(min(len(names), len(dims)))
	for i, name := range names {
		if i < len(dims) {
			a.PutStr(name, dims[i])
		}
	}
}
