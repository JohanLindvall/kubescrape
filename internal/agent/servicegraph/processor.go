// SPDX-License-Identifier: MIT

package servicegraph

import (
	"context"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// EdgeSink receives every edge the store finishes with, and the pairing pass's
// clock. It runs under the pairing mutex, so it must not read another clock or call
// back into the processor.
type EdgeSink interface{ RecordAt(Edge, time.Time) }

const (
	attrServiceName = "service.name"

	// Consume's incremental expiry budget must scale with the batch: a fixed one
	// would fall behind large pushes and fill the store. A span creates at most one
	// half-edge, so one retirement per span keeps pace; sweepFloorPerBatch is the
	// extra that lets a backlog drain.
	sweepFloorPerBatch = 32
	// maxSweepBudgetPerBatch bounds what one Consume may spend in total; the
	// ticker's sweep picks up the remainder.
	maxSweepBudgetPerBatch = 16384

	// expirePerHold bounds one hold of the pairing mutex, which every concurrent
	// Consume needs, in every expiry pass. It is never a total: expireInPasses
	// spends larger budgets in passes of this size.
	expirePerHold = 1024
)

// databaseAttrs mark a client span as talking to a database: Tempo's two, plus the
// current semconv spellings, which are all a modern SDK emits. It only classifies
// connection_type and is wider than DefaultPeerAttributes on purpose; see there.
var databaseAttrs = []string{"db.system", "db.name", "db.system.name", "db.namespace"}

// dbAttrPrefix must prefix every databaseAttrs entry: namesDatabase gates on it.
const dbAttrPrefix = "db."

// Processor pairs the spans of one shard into edges. It keeps no series: everything
// it derives leaves through the sink.
type Processor struct {
	// wait is Config.Wait, resolved.
	wait time.Duration
	log  *slog.Logger
	// unnamedWarn throttles the no-service.name warning.
	unnamedWarn logdedupe.Throttle

	store *edgeStore
	sink  EdgeSink

	// clientDims and serverDims are dims with the client_/server_ prefix applied
	// once; concatenating per span would allocate.
	dims                   []string
	clientDims, serverDims []string

	// peerAttrs are the virtual-node peer attributes in precedence order;
	// peerIsDB[i] marks those that name a database.
	peerAttrs []string
	peerIsDB  []bool

	// now is injectable for tests.
	now func() time.Time
}

// NewProcessor builds a processor from cfg writing its edges to sink. A nil sink is
// legal: the processor then only pairs and counts.
func NewProcessor(cfg Config, sink EdgeSink, log *slog.Logger) *Processor {
	if log == nil {
		log = slog.Default()
	}
	cfg = cfg.withDefaults()
	// An invalid wait falls back to the default; Config.Validate refuses it at
	// startup.
	wait, err := cfg.wait()
	if err != nil {
		log.Warn("serviceGraph.wait is invalid; using the default pairing window", "error", err, "wait", wait)
	}
	p := &Processor{wait: wait, log: log, now: time.Now, sink: sink}

	// Dropped dimensions are only a Debug line here; see DimensionWarnings.
	for _, d := range noBuiltins.Configure(dimensionsField, cfg.Dimensions, log) {
		p.dims = append(p.dims, d)
		p.clientDims = append(p.clientDims, "client_"+d)
		p.serverDims = append(p.serverDims, "server_"+d)
	}
	for _, a := range cfg.VirtualNodePeerAttributes {
		if a == "" {
			continue
		}
		p.peerAttrs = append(p.peerAttrs, a)
		p.peerIsDB = append(p.peerIsDB, strings.HasPrefix(a, "db."))
	}
	p.store = newEdgeStore(cfg.MaxItems, wait, p.emit, log)
	log.Debug("service-graph pairing configured",
		"wait", wait, "maxItems", cfg.MaxItems,
		"dimensions", len(p.dims), "peerAttributes", len(p.peerAttrs))
	return p
}

// Wait reports the effective pairing window; the caller driving Sweep derives its
// cadence from it.
func (p *Processor) Wait() time.Duration { return p.wait }

// Stats reports the pairing counters.
func (p *Processor) Stats() Stats { return p.store.stats() }

func (p *Processor) emit(e Edge, now time.Time) {
	if p.sink == nil {
		return
	}
	p.sink.RecordAt(e, now)
}

// Consume feeds every span in td into the pairing store. Safe for concurrent use;
// it never mutates td.
func (p *Processor) Consume(td ptrace.Traces) {
	// One clock read per batch: it only feeds an expiry measured in seconds.
	now := p.now()
	// The whole budget must be spent, not one pass of it, or a large batch expires
	// fewer half-edges than it adds. See sweepFloorPerBatch.
	p.store.expireInPasses(now, min(td.SpanCount()+sweepFloorPerBatch, maxSweepBudgetPerBatch))

	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		resAttrs := rs.Resource().Attributes()
		// Cut once per resource: a label value on every edge of its spans.
		svc := cumagg.Retain(cumagg.AttrStr(resAttrs, attrServiceName))
		sss := rs.ScopeSpans()
		if svc == "" {
			// Pairing these would create one anonymous node shared by every
			// unattributable sender. The spans are still forwarded. Only spans that
			// pairing would have used are counted, so the counter is comparable
			// with the completed edges.
			if n := edgeCapableSpans(sss); n > 0 {
				obs.ServiceGraphUnnamed.Add(float64(n))
				p.reportUnnamed(rs.Resource().Attributes(), n)
			}
			continue
		}
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				p.observe(spans.At(k), resAttrs, svc, now)
			}
		}
	}
}

// Tap returns a TracesExporter that forwards each batch to inner first and feeds it
// to Consume only on success: the sender re-pushes a failed batch, which would
// otherwise pair twice and inflate the cumulative edge counters. (A retry after a
// lost ack still double-counts.)
func (p *Processor) Tap(inner TracesExporter) TracesExporter {
	return &pairTap{proc: p, inner: inner}
}

type pairTap struct {
	proc  *Processor
	inner TracesExporter
}

func (t *pairTap) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if err := t.inner.ExportTraces(ctx, td); err != nil {
		return err
	}
	t.proc.Consume(td)
	return nil
}

// edgeCapableSpans counts the spans pairing would have used.
func edgeCapableSpans(sss ptrace.ScopeSpansSlice) int {
	n := 0
	for j := 0; j < sss.Len(); j++ {
		spans := sss.At(j).Spans()
		for k := 0; k < spans.Len(); k++ {
			if _, _, ok := spanSide(spans.At(k).Kind()); ok {
				n++
			}
		}
	}
	return n
}

// unnamedHints are the attributes the unnamed-resource warning quotes. Never log
// the whole map, which the sender controls.
var unnamedHints = []string{"k8s.namespace.name", "k8s.pod.name", "host.name", "telemetry.sdk.language"}

// unnamedWarnEvery re-warns while unnameable senders keep pushing.
const unnamedWarnEvery = 5 * time.Minute

// maxLoggedValueBytes bounds one sender-supplied value on a log line: the
// application ports are unauthenticated, and a value can be megabytes.
const maxLoggedValueBytes = 96

// clipForLog bounds a sender-supplied value for a log attribute.
func clipForLog(v string) string { return clip.Ellipsis(v, maxLoggedValueBytes) }

// reportUnnamed says whose requests are missing from the graph, which the counter
// cannot. Throttled, because such a sender pushes continuously.
func (p *Processor) reportUnnamed(attrs pcommon.Map, spans int) {
	if !p.unnamedWarn.Allow(unnamedWarnEvery) {
		return
	}
	args := []any{"spans", spans}
	for _, k := range unnamedHints {
		if v, ok := attrs.Get(k); ok {
			args = append(args, k, clipForLog(v.AsString()))
		}
	}
	p.log.Warn("spans arrived on a resource with no service.name, so they can name no graph node and their requests are on no edge at all; they still reach the collector",
		args...)
}

// Sweep retires every half-edge whose Wait has elapsed; the caller owns the
// cadence. It serves the shard that has gone quiet, where no Consume drives expiry.
//
// It must retire everything due, not one pass's worth: the cadence promises
// promotion within 1.5x Wait, which a bounded pass breaks once more than
// expirePerHold are due. The mutex is released between passes.
func (p *Processor) Sweep() { p.sweepDue(p.now()) }

// SweepAll is Sweep for the shutdown path, its last chance to promote half-edges
// whose wait has elapsed.
func (p *Processor) SweepAll() { p.sweepDue(p.now()) }

// sweepDue retires everything due at now. It terminates because wait is always
// positive, so nothing inserted meanwhile becomes due at the same now.
func (p *Processor) sweepDue(now time.Time) { p.store.expireInPasses(now, math.MaxInt) }

// spanSide classifies a span kind into the half of an edge it can be, and the
// connection type the kind alone settles. ok is false for kinds that are not a call
// between two services. Consume's unnamed count must use the same rule.
func spanSide(k ptrace.SpanKind) (side edgeSide, conn ConnectionType, ok bool) {
	switch k {
	case ptrace.SpanKindClient:
		return sideClient, ConnectionUnknown, true
	case ptrace.SpanKindProducer:
		return sideClient, ConnectionMessagingSystem, true
	case ptrace.SpanKindServer:
		return sideServer, ConnectionUnknown, true
	case ptrace.SpanKindConsumer:
		return sideServer, ConnectionMessagingSystem, true
	}
	// INTERNAL and UNSPECIFIED: pairing them would invent edges inside a
	// single process.
	return 0, ConnectionUnknown, false
}

func (p *Processor) observe(span ptrace.Span, resAttrs pcommon.Map, svc string, now time.Time) {
	side, conn, ok := spanSide(span.Kind())
	if !ok {
		return
	}

	tid := span.TraceID()
	if tid.IsEmpty() {
		// All such spans would share one key space and pair unrelated requests.
		// Counted, or a broken SDK would look like a quiet graph.
		p.store.countUnkeyable()
		return
	}
	// Both halves agree on the client's span id, which is the server's parent id.
	// A root server span keys under the zero id and can only expire or promote. Two
	// such roots in one trace merge, as in Tempo; dropping them would delete the
	// graph's entry edge.
	sid := span.SpanID()
	if side == sideServer {
		sid = span.ParentSpanID()
	}
	// A client half with no span id would key as (trace, zero), like every root
	// server span of the trace, and pair with an unrelated one.
	if side == sideClient && sid.IsEmpty() {
		p.store.countUnkeyable()
		return
	}

	spanAttrs := span.Attributes()
	h := halfSpan{
		service:    svc,
		seconds:    cumagg.SpanSeconds(span),
		failed:     span.Status().Code() == ptrace.StatusCodeError,
		connection: conn,
		traceID:    tid,
		// Not sid: an exemplar must point at the span that measured the latency.
		spanID: span.SpanID(),
	}

	// The first peer attribute present names the far side. Server halves are
	// scanned too, unlike in Tempo: that names an uninstrumented caller. db.* is
	// skipped there, for naming and for classification below, because it describes
	// the span's callee while a server half is missing its caller.
	for i, a := range p.peerAttrs {
		if p.peerIsDB[i] && side == sideServer {
			continue
		}
		v := cumagg.AttrStr(spanAttrs, a)
		if v == "" {
			continue
		}
		// Uncut: the store cuts it only if it keeps this half.
		h.peer = v
		if p.peerIsDB[i] {
			h.connection = ConnectionDatabase
		}
		break
	}
	// A database attribute overrides the kind-derived type, as in Tempo, whichever
	// spelling the SDK used. The peer scan can have settled it already, also from a
	// configured db.* key outside databaseAttrs.
	if side == sideClient && h.connection != ConnectionDatabase && namesDatabase(spanAttrs) {
		h.connection = ConnectionDatabase
	}

	var dims []EdgeDimension
	if len(p.dims) > 0 {
		// Stack scratch: upsert copies the dimensions and must never retain the
		// slice, or this allocates per span.
		var scratch [8]EdgeDimension
		var ds []EdgeDimension
		if len(p.dims) <= len(scratch) {
			ds = scratch[:0]
		} else {
			ds = make([]EdgeDimension, 0, len(p.dims))
		}
		names := p.clientDims
		if side == sideServer {
			names = p.serverDims
		}
		// The configured order makes the edge's dimension sequence canonical; see
		// joinDims.
		for i, d := range p.dims {
			v := cumagg.DimStr(spanAttrs, resAttrs, d)
			if v == "" {
				// The metric layer renders a missing dimension as empty.
				continue
			}
			// Uncut: cutting here would allocate per span for the completing half,
			// whose values are dropped at once. The store and sink cut what they keep.
			ds = append(ds, EdgeDimension{Name: names[i], Value: v})
		}
		dims = ds
	}

	p.store.upsert(now, makeEdgeKey(tid, sid), side, h, dims)
}

// namesDatabase reports whether the span names a database callee. One gated walk,
// because each Get would scan the attributes again and this runs per client span.
// The gate must admit every databaseAttrs entry: one without the prefix would
// silently never match.
func namesDatabase(attrs pcommon.Map) bool {
	for k := range attrs.All() {
		if strings.HasPrefix(k, dbAttrPrefix) && slices.Contains(databaseAttrs, k) {
			return true
		}
	}
	return false
}
