// SPDX-License-Identifier: MIT

package servicegraph

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const scopeName = "github.com/JohanLindvall/kubescrape/agent/servicegraph"

// The metric and label names are Grafana Tempo's verbatim: Grafana's Service Graph
// view queries these exact strings.
//
// What must match is the name in Prometheus, after the collector's translation. So
// the suffixes are already in the names (unlike the repo's other, OTel-dotted
// metrics): with metric suffixes disabled nothing would add them, and with them
// enabled the translator does not repeat a suffix that is present. That relies on
// the metric shape, so the counters must stay unitless monotonic cumulative Sums
// and the histograms must keep unit `s`.
const (
	// metricRequests counts calls on the edge.
	metricRequests = "traces_service_graph_request_total"
	// metricFailed counts the subset that failed on either side.
	metricFailed = "traces_service_graph_request_failed_total"
	// The two sides' own latency; see Edge for why they are separate.
	metricServerSeconds = "traces_service_graph_request_server_seconds"
	metricClientSeconds = "traces_service_graph_request_client_seconds"
)

// Label names. `connection_type` is emitted on every series, even when empty, as
// Tempo does. `virtual_node` is emitted only when a side was synthesized.
const (
	labelClient         = "client"
	labelServer         = "server"
	labelConnectionType = "connection_type"
	labelVirtualNode    = "virtual_node"
)

// builtinLabels are the label names RecordAt owns; a configured dimension colliding
// with one is dropped (cumagg.Builtins).
var builtinLabels = cumagg.NewBuiltins(labelClient, labelServer, labelConnectionType, labelVirtualNode)

// keyScratchBytes sizes RecordAt's stack buffer for the series key. A longer key is
// allocated on the heap for every request, inside the pairing store's mutex, so it
// must hold the built-in labels at their truncation limit (builtinKeyMax). The rest
// is headroom for short configured dimensions; long ones can still spill.
const (
	keyScratchBytes = 640
	builtinKeyMax   = 2*(2+cumagg.MaxLabelBytes) +
		(1 + len(ConnectionMessagingSystem)) + (1 + len(virtualNodeServer))
)

// Fails to compile when keyScratchBytes is below builtinKeyMax.
var _ [keyScratchBytes - builtinKeyMax]struct{}

// Exporter sends one OTLP metrics payload; satisfied by otlpexport.Client.
type Exporter = cumagg.Exporter

// Registry aggregates completed edges into the cumulative series above and renders
// them to OTLP on an interval. Safe for concurrent RecordAt.
//
// It does not use metrics.Registry, which cannot express a per-series start
// timestamp or hold several metrics under one cardinality budget. The bookkeeping
// shared with agent/spanmetrics is agent/cumagg.
type Registry struct {
	bounds    []float64 // histogram bounds, ascending, seconds
	exemplars bool
	// exemplarKeep is SetExemplarKeep's predicate, guarded by the store's mutex.
	exemplarKeep func(pcommon.TraceID) bool
	now          func() time.Time

	store *cumagg.Store[*edgeSeries]

	// renderMu serializes renders so snaps can be reused, including renders that
	// bypass Export and its gate. Lock order: renderMu before the store's mutex,
	// never the reverse.
	renderMu sync.Mutex
	// snaps is reused because it is otherwise tens of megabytes of garbage per
	// export at the cardinality cap.
	snaps cumagg.Snapshotter[*edgeSeries, edgeSnapshot]
}

// edgeSnapshot is one series' state at render time. labels is aliased (never
// mutated after admission); the histograms must be copies, because RecordAt writes
// them under the mutex the render has let go of.
type edgeSnapshot struct {
	labels         []edgeLabel
	requests       uint64
	failed         uint64
	start          time.Time
	client, server cumagg.HistSnap
}

// edgeSeries is one (client, server, connection_type, dimensions...) tuple's
// cumulative state.
type edgeSeries struct {
	cumagg.Meta
	labels   []edgeLabel // rendered attribute set, built once when the series is admitted
	requests uint64
	failed   uint64
	// A side stays unobserved until first seen; a virtual-node edge never has
	// both.
	client cumagg.Hist
	server cumagg.Hist
}

// resetExemplars must only run once the payload carrying them was acked.
func (s *edgeSeries) resetExemplars() {
	s.client.ClearExemplars()
	s.server.ClearExemplars()
}

type edgeLabel struct{ name, value string }

// clock reads r.now on each call, so a test replacing it also replaces the store's
// clock.
func (r *Registry) clock() time.Time { return r.now() }

// NewRegistry builds the aggregator from cfg (Tempo's defaults fill the zero
// value). log may be nil.
func NewRegistry(cfg Config, log *slog.Logger) *Registry {
	if log == nil {
		log = slog.Default()
	}
	cfg = cfg.withDefaults()
	bounds := slices.Clone(cfg.HistogramBuckets)
	slices.Sort(bounds) // Validate demands ascending; New never refuses to aggregate over it
	ex := true          // see Config.Exemplars
	if cfg.Exemplars != nil {
		ex = *cfg.Exemplars
	}
	stale := cumagg.ResolveStaleAfter(staleAfterField, cfg.StaleAfter, DefaultStaleAfter, log)
	r := &Registry{bounds: bounds, exemplars: ex, now: time.Now}
	nb := len(bounds) + 1
	r.snaps = cumagg.Snapshotter[*edgeSeries, edgeSnapshot]{
		CopyLocked: copyEdgeSeries,
		Fit: func(e *edgeSnapshot) {
			e.client.Fit(nb)
			e.server.Fit(nb)
		},
		Release: func(e *edgeSnapshot) { e.labels = nil },
	}
	r.store = cumagg.NewStore(cumagg.Options[*edgeSeries]{
		Scope:          scopeName,
		Name:           "service-graph metrics",
		MaxCardinality: cfg.MaxCardinality,
		StaleAfter:     stale,
		// Per-aggregator counters, so an operator can tell which cap binds.
		Dropped:        obs.ServiceGraphDropped,
		Evicted:        obs.ServiceGraphEvicted,
		Now:            r.clock,
		NewSeries:      func() *edgeSeries { return &edgeSeries{} },
		Render:         r.renderEdges,
		ResetExemplars: (*edgeSeries).resetExemplars,
	})
	return r
}

// SetExemplarKeep installs the predicate asked, per completed edge, whether its
// trace will be exported; an edge it refuses is counted but records no exemplar,
// since the link would be dead. nil removes it. The tier wires
// tracesample.Sampler.TraceKept. The tail sampler's later verdict is not
// predictable here, so under tailSampling an exemplar can still name a dropped
// trace.
//
// A setter because the tier builds this Registry before the sampler. Safe at any
// time. The predicate runs under the series lock on every completed request: it
// must be cheap and must not allocate.
func (r *Registry) SetExemplarKeep(keep func(pcommon.TraceID) bool) {
	r.store.Lock()
	r.exemplarKeep = keep
	r.store.Unlock()
}

// Record aggregates one edge at the Registry's own clock.
func (r *Registry) Record(e Edge) { r.RecordAt(e, r.now()) }

// RecordAt aggregates one completed edge observed at now, the pairing pass's clock
// read. It must not read the clock itself: it runs per request inside the pairing
// store's mutex, where every concurrent Consume would wait for it.
func (r *Registry) RecordAt(e Edge, now time.Time) {

	// e.Dimensions is already in canonical order (see joinDims), so the key needs
	// no sort. Every value in the key must be cut where edgeLabels cuts it, or two
	// keys render one label set: a duplicate series.
	client := cumagg.Trunc(e.ClientService)
	server := cumagg.Trunc(e.ServerService)

	var keyScratch [keyScratchBytes]byte
	key := keyScratch[:0]
	key = cumagg.AppendKeyPart(key, client)
	key = cumagg.AppendKeyPart(key, server)
	key = cumagg.AppendKeyPart(key, string(e.Connection))
	key = cumagg.AppendKeyPart(key, e.VirtualNode)
	for _, d := range e.Dimensions {
		if builtinLabels.Has(d.Name) {
			continue
		}
		key = cumagg.AppendKeyPart(key, d.Name)
		key = cumagg.AppendKeyPart(key, cumagg.Trunc(d.Value))
	}

	r.store.Lock()
	s, fresh, ok := r.store.AdmitLocked(key, now)
	if !ok {
		r.store.Unlock() // over the cardinality cap; AdmitLocked counted it
		return
	}
	if fresh {
		s.labels = edgeLabels(e)
	}
	s.requests++
	if e.Failed {
		s.failed++
	}
	// A side that never arrived is not observed: a zero would read as a
	// zero-latency call.
	//
	// Exemplars are stamped with this shard's clock, not a span's end: the two
	// sides' clocks are not synchronised.
	nb := len(r.bounds) + 1
	ts := pcommon.NewTimestampFromTime(now)
	ex := r.exemplars && (r.exemplarKeep == nil || r.exemplarKeep(e.TraceID))
	if e.HaveClient {
		i := cumagg.BucketIndex(r.bounds, e.ClientSeconds)
		s.client.Observe(i, nb, e.ClientSeconds)
		if ex {
			s.client.SetExemplar(i, nb, e.ClientSeconds, ts, e.TraceID, e.ClientSpanID)
		}
	}
	if e.HaveServer {
		i := cumagg.BucketIndex(r.bounds, e.ServerSeconds)
		s.server.Observe(i, nb, e.ServerSeconds)
		if ex {
			s.server.SetExemplar(i, nb, e.ServerSeconds, ts, e.TraceID, e.ServerSpanID)
		}
	}
	r.store.ObservedLocked(s, now)
	r.store.Unlock()
}

// edgeLabels materializes a new series' attribute set. It must copy every string
// out of e, whose dimension slice is borrowed. It cuts the original values: Retain
// on an already truncated reslice would keep the sender's whole string alive.
func edgeLabels(e Edge) []edgeLabel {
	out := make([]edgeLabel, 0, 4+len(e.Dimensions))
	out = append(out,
		edgeLabel{labelClient, cumagg.Retain(e.ClientService)},
		edgeLabel{labelServer, cumagg.Retain(e.ServerService)},
		edgeLabel{labelConnectionType, string(e.Connection)})
	if e.VirtualNode != "" {
		out = append(out, edgeLabel{labelVirtualNode, e.VirtualNode})
	}
	for _, d := range e.Dimensions {
		if builtinLabels.Has(d.Name) {
			continue
		}
		out = append(out, edgeLabel{d.Name, cumagg.Retain(d.Value)})
	}
	return out
}

// Run exports every interval until ctx is done, then once more on a detached
// context (cumagg.Store.Run).
func (r *Registry) Run(ctx context.Context, exp Exporter, interval time.Duration, res pcommon.Resource, log *slog.Logger) {
	r.store.Run(ctx, exp, interval, res, log)
}

// Export renders the current cumulative aggregate under res and sends it once.
func (r *Registry) Export(ctx context.Context, exp Exporter, res pcommon.Resource) error {
	return r.store.Export(ctx, exp, res)
}

// copyEdgeSeries runs under the store lock.
func copyEdgeSeries(e *edgeSnapshot, s *edgeSeries) {
	e.labels = s.labels
	e.requests, e.failed, e.start = s.requests, s.failed, s.Start
	e.client.CopyFrom(&s.client)
	e.server.CopyFrom(&s.server)
}

// renderEdges writes the four metrics for every live series (the store's Render
// callback). Only the snapshot holds the store's mutex, in chunks: RecordAt takes
// that mutex inside the pairing store's own, so holding it for the whole build
// would block every Consume on the shard.
func (r *Registry) renderEdges(sm pmetric.ScopeMetrics, now time.Time) {
	r.renderMu.Lock()
	defer r.renderMu.Unlock()

	snap := r.snaps.Take(r.store, now)
	if len(snap) == 0 {
		return
	}

	// Decided before any point is appended, so the metric order is fixed.
	var anyClient, anyServer bool
	for i := range snap {
		anyClient = anyClient || snap[i].client.Present
		anyServer = anyServer || snap[i].server.Present
		if anyClient && anyServer {
			break
		}
	}

	ts := pcommon.NewTimestampFromTime(now)
	requests := cumagg.SumMetric(sm, metricRequests, "Total count of requests between two nodes.", "")
	failed := cumagg.SumMetric(sm, metricFailed, "Total count of failed requests between two nodes.", "")
	var server, client pmetric.HistogramDataPointSlice
	if anyServer {
		server = cumagg.HistMetric(sm, metricServerSeconds, "Time for a request between two nodes as seen from the server.")
	}
	if anyClient {
		client = cumagg.HistMetric(sm, metricClientSeconds, "Time for a request between two nodes as seen from the client.")
	}

	for i := range snap {
		s := &snap[i]
		// A series admitted after Export's clock read starts past ts; unclamped,
		// its first interval would be inverted.
		start := cumagg.ClampStart(pcommon.NewTimestampFromTime(s.start), ts)

		rp := requests.AppendEmpty()
		putLabels(rp.Attributes(), s.labels)
		rp.SetStartTimestamp(start)
		rp.SetTimestamp(ts)
		rp.SetIntValue(int64(s.requests))

		// Emitted even at zero, unlike Tempo: otherwise the error ratio is
		// undefined for healthy edges.
		fp := failed.AppendEmpty()
		putLabels(fp.Attributes(), s.labels)
		fp.SetStartTimestamp(start)
		fp.SetTimestamp(ts)
		fp.SetIntValue(int64(s.failed))

		if s.server.Present {
			putHist(server.AppendEmpty(), s.labels, &s.server, r.bounds, start, ts)
		}
		if s.client.Present {
			putHist(client.AppendEmpty(), s.labels, &s.client, r.bounds, start, ts)
		}
	}
}

func putLabels(a pcommon.Map, labels []edgeLabel) {
	a.EnsureCapacity(len(labels))
	for _, l := range labels {
		// Dotted dimension names are sanitized downstream, to Tempo's spelling.
		a.PutStr(l.name, l.value)
	}
}

// putHist writes one side's histogram point.
func putHist(p pmetric.HistogramDataPoint, labels []edgeLabel, h *cumagg.HistSnap, bounds []float64, start, ts pcommon.Timestamp) {
	putLabels(p.Attributes(), labels)
	cumagg.PutHistPoint(p, h, bounds, start, ts)
}
