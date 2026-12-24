// SPDX-License-Identifier: MIT

package metrics

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/haste/xxh3"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
)

// Registry is a set of directly-driven series for a process's OWN metrics, exported over
// OTLP (Export, Run) or served through Dump when that push is off
// (-self-metrics-interval=0). The API mirrors the Prometheus client.
//
// Its series never expire and have no cardinality cap: label sets come from code.
type Registry struct {
	mu     sync.Mutex
	series []*series
	// byName is the one series per metric NAME, which a repeated registration
	// reuses. Two series of one name cannot be scraped: Gather's duplicate check
	// fails and promhttp answers 500 to every scrape. The per-instance Register*
	// hooks do repeat names.
	byName map[string]*series
	// funcNames marks the names registered through addFunc. A name must not be both
	// func-backed and direct: Dump skips a func-backed series' db, so the direct
	// observations would be pushed but never scraped.
	funcNames map[string]bool
	funcs     []*gaugeFunc
	// passes numbers the func EVALUATION PASSES: Export and Dump each take the next
	// one before evaluating any func. PerPass keys its memo on it.
	passes atomic.Uint64
	// drops are this registry's refusal counters, unpublished: only a bug in this
	// repo moves them, and the refusal's own warning names the metric.
	drops drops
	// skippedPoints counts data points missing from the /metrics exposition, whether
	// skipped by Dump (noteLabelParseError) or by the obs bridge (NoteSkippedPoint).
	// It is published, because that response may be the only delivery of this
	// process's telemetry.
	skippedPoints atomic.Uint64
	// dumpWarn throttles the line beside that counter.
	dumpWarn logdedupe.Throttle
}

// SkippedPoints reports how many data points were left out of the /metrics exposition.
// Published as kubescrape_self_metrics_points_skipped_total.
func (r *Registry) SkippedPoints() uint64 { return r.skippedPoints.Load() }

// registryExpiration means "never": a self-metric is cumulative for the process lifetime.
const registryExpiration = 200 * 365 * 24 * time.Hour

type gaugeFunc struct {
	s  *series
	fn func() float64
	// labelName and fnVec hold the LABELED form, one data point per label value.
	// When fnVec is non-nil, fn is unused.
	labelName string
	fnVec     func() map[string]float64
	// mu serializes evaluating fn and updating last/lastVec, which concurrent
	// Exports would otherwise double-count.
	mu sync.Mutex
	// last is the previously pushed total of a COUNTER func: the series accumulates
	// observations, so each export pushes only the growth.
	last float64
	// lastVec is last per label value. Entries are never removed, so a value that
	// reappears continues its stream.
	lastVec map[string]float64
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry { return &Registry{} }

// add returns the series for name, creating it on first registration and reusing it
// afterwards (Registry.byName): two CounterFuncs of one name sum.
//
// Repeating a name with a DIFFERENT shape, func-backed versus direct included, panics:
// the two cannot both be rendered, and registrations are code that runs at startup.
func (r *Registry) add(name, desc string, kind seriesKind, buckets []float64, funcBacked bool) *series {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.byName[name]; ok {
		if s.kind != kind || s.action != actionSet || !s.sameBuckets(kind, buckets) {
			panic("metrics: " + name + " re-registered with a different type, action or buckets")
		}
		if r.funcNames[name] != funcBacked {
			panic("metrics: " + name + " re-registered as both a direct metric and a func-backed one")
		}
		return s
	}
	s := newSeries(seriesSpec{
		name: name, desc: desc, kind: kind, action: actionSet, role: roleSelfMetric,
		expiration: registryExpiration, buckets: buckets, drops: &r.drops,
	})
	if r.byName == nil {
		r.byName = make(map[string]*series)
	}
	r.byName[name] = s
	if funcBacked {
		if r.funcNames == nil {
			r.funcNames = make(map[string]bool)
		}
		r.funcNames[name] = true
	}
	r.series = append(r.series, s)
	return s
}

// Counter registers a monotonic counter.
func (r *Registry) Counter(name, desc string) *RegCounter {
	return &RegCounter{newBound(r.add(name, desc, kindCounter, nil, false), nil)}
}

// CounterVec registers a labeled monotonic counter.
func (r *Registry) CounterVec(name, desc string, labelNames ...string) *RegCounterVec {
	return &RegCounterVec{vec[RegCounter]{
		s: r.add(name, desc, kindCounter, nil, false), keys: labelNames,
		wrap: func(b bound) *RegCounter { return &RegCounter{b} },
	}}
}

// Gauge registers a set-latest gauge.
func (r *Registry) Gauge(name, desc string) *RegGauge {
	return &RegGauge{newBound(r.add(name, desc, kindGauge, nil, false), nil)}
}

// addFunc registers a series evaluated at export time: fn for the scalar form, labelName
// and fnVec for the labeled one.
func (r *Registry) addFunc(name, desc string, kind seriesKind, labelName string, fn func() float64, fnVec func() map[string]float64) {
	s := r.add(name, desc, kind, nil, true)
	r.mu.Lock()
	r.funcs = append(r.funcs, &gaugeFunc{s: s, fn: fn, labelName: labelName, fnVec: fnVec})
	r.mu.Unlock()
}

// GaugeFunc registers a gauge evaluated at export time.
func (r *Registry) GaugeFunc(name, desc string, fn func() float64) {
	r.addFunc(name, desc, kindGauge, "", fn, nil)
}

// CounterFunc registers a monotonic counter whose running total is read at export time.
// fn must be non-decreasing.
func (r *Registry) CounterFunc(name, desc string, fn func() float64) {
	r.addFunc(name, desc, kindCounter, "", fn, nil)
}

// GaugeFuncVec registers a gauge with ONE label: fn returns a value per label value, read
// at export time.
//
// The label values fn reports may grow but must not shrink. One it stops reporting stays
// FROZEN on the OTLP push, since nothing unlinks it, but vanishes from the scrape.
func (r *Registry) GaugeFuncVec(name, desc, labelName string, fn func() map[string]float64) {
	r.addFunc(name, desc, kindGauge, labelName, nil, fn)
}

// CounterFuncVec is GaugeFuncVec for MONOTONIC running totals. Use it for a since-start
// total: a gauge does not mark restarts, so rate() would misread one. A label value fn
// stops reporting keeps its last total on the push and continues if it reappears.
func (r *Registry) CounterFuncVec(name, desc, labelName string, fn func() map[string]float64) {
	r.addFunc(name, desc, kindCounter, labelName, nil, fn)
}

// HistogramVec registers a labeled histogram (nil buckets = defaultBuckets, 5ms to 10s).
// A duration that can exceed 10s needs explicit buckets.
func (r *Registry) HistogramVec(name, desc string, buckets []float64, labelNames ...string) *RegHistogramVec {
	// An "le" label would split the distribution (see rejectHistogramLe). A panic,
	// because label names here are literals and registration runs in every test binary.
	for _, k := range labelNames {
		if k == leLabel {
			panic("metrics: histogram " + name + " declares a label named " + leLabel +
				": it is the bucket-bound label generated from the histogram's own buckets")
		}
	}
	return &RegHistogramVec{vec[RegHistogram]{
		s: r.add(name, desc, kindHistogram, buckets, false), keys: labelNames,
		wrap: func(b bound) *RegHistogram { return &RegHistogram{b} },
	}}
}

// bound is a series with a fixed label set and its precomputed hash.
type bound struct {
	s    *series
	lbls labels
	hash xxh3.Uint128 // lbls.hash(), precomputed
}

func newBound(s *series, lbls labels) bound {
	return bound{s: s, lbls: lbls, hash: lbls.hash()}
}

var emptyResource = pcommon.NewMap()

func (b bound) observe(v float64) {
	b.s.observePreHashed(b.lbls, b.hash, v, emptyResource)
}

// materialize creates this label set's series at zero.
func (b bound) materialize() {
	b.s.materialize(b.lbls, b.hash)
}

// Value returns the current value of the bound label set, for tests and debugging.
func (b bound) Value() float64 {
	b.s.mu.Lock()
	defer b.s.mu.Unlock()
	var total float64
	for samp := range b.s.all() {
		if lb, err := parseLabels(samp.labels); err == nil && lb.hash() == b.hash {
			total += samp.value
		}
	}
	return total
}

// RegCounter is a monotonic counter.
type RegCounter struct{ bound }

// Inc adds one.
func (c *RegCounter) Inc() { c.observe(1) }

// Add adds v, which must be >= 0: a negative is refused, counted and warned about
// (series.refuse).
func (c *RegCounter) Add(v float64) { c.observe(v) }

// RegGauge is a set-latest gauge.
type RegGauge struct{ bound }

// Set records the current value.
func (g *RegGauge) Set(v float64) { g.observe(v) }

// vec resolves label values to bound wrappers, caching the WRAPPER per value tuple so
// that a repeated WithLabelValues does not allocate.
//
// BINDING A LABEL SET CREATES ITS SERIES at zero, so that "never happened" differs from
// "not configured". Bind only outcomes this process can produce. Registration alone
// publishes nothing, because obs registers the metrics of both binaries in each.
type vec[W any] struct {
	s    *series
	keys []string
	wrap func(bound) *W

	mu    sync.Mutex
	cache map[string]*W
}

// appendVecKey appends a collision-proof cache key for a MULTI-label tuple, each value
// length-prefixed. It appends to dst so that the caller can probe the cache from a stack
// buffer without allocating.
func appendVecKey(dst []byte, vals []string) []byte {
	for _, v := range vals {
		dst = strconv.AppendInt(dst, int64(len(v)), 10)
		dst = append(dst, ':')
		dst = append(dst, v...)
	}
	return dst
}

// vecKeyBuf is the stack buffer with() builds a multi-label key into; a longer one goes
// to the heap.
const vecKeyBuf = 128

func (v *vec[W]) with(vals []string) *W {
	if len(vals) == 1 && len(v.keys) == 1 {
		// A single-label vec keys on the value itself. Only when the vec is
		// single-label, or the key could alias a multi-label tuple's.
		v.mu.Lock()
		w, ok := v.cache[vals[0]]
		if !ok {
			w = v.miss(vals, vals[0])
		}
		v.mu.Unlock()
		return w
	}
	var buf [vecKeyBuf]byte
	key := appendVecKey(buf[:0], vals)
	v.mu.Lock()
	w, ok := v.cache[string(key)] // no allocation
	if !ok {
		w = v.miss(vals, string(key))
	}
	v.mu.Unlock()
	return w
}

// miss binds a label tuple seen for the first time (caller holds v.mu).
func (v *vec[W]) miss(vals []string, key string) *W {
	lbls := make(labels, 0, len(v.keys))
	for i, k := range v.keys {
		if i < len(vals) {
			lbls = lbls.set(k, vals[i])
		}
	}
	b := newBound(v.s, lbls)
	b.materialize()
	w := v.wrap(b)
	if v.cache == nil {
		v.cache = make(map[string]*W)
	}
	v.cache[key] = w
	return w
}

// RegCounterVec is a labeled monotonic counter.
type RegCounterVec struct{ vec[RegCounter] }

// WithLabelValues binds label values, in the order of the registered names.
func (v *RegCounterVec) WithLabelValues(vals ...string) *RegCounter {
	return v.with(vals)
}

// RegHistogramVec is a labeled histogram.
type RegHistogramVec struct{ vec[RegHistogram] }

// WithLabelValues binds label values.
func (v *RegHistogramVec) WithLabelValues(vals ...string) *RegHistogram {
	return v.with(vals)
}

// RegHistogram observes into fixed buckets.
type RegHistogram struct{ bound }

// Observe records one value.
func (h *RegHistogram) Observe(v float64) { h.observe(v) }

// counterDelta is the growth to push for a counter func's running total. A total that
// SHRANK was reset, so all of it is growth.
func counterDelta(prev, v float64) float64 {
	if d := v - prev; d >= 0 {
		return d
	}
	return v
}

// PerPass returns f memoised for one EVALUATION PASS of r: every func metric one Export or
// Dump evaluates reads the same f call. Use it for a stats source published as several
// func metrics, which would otherwise be sampled once per field at different instants.
//
// It is keyed on the pass, not on time: a time window would republish a stale reading when
// two passes run back to back, as at shutdown. A direct call is attributed to the latest
// pass STARTED; before the first pass, every call reads f.
func PerPass[T any](r *Registry, f func() T) func() T {
	var (
		mu   sync.Mutex
		pass uint64 // the pass last read; 0 = none
		last T
	)
	return func() T {
		p := r.passes.Load()
		mu.Lock()
		defer mu.Unlock()
		// Newer only: a late func of an older, overlapping pass takes the newer reading,
		// so the source is read at most once per pass.
		if p == 0 || p > pass {
			last, pass = f(), p
		}
		return last
	}
}

// push evaluates one func metric and folds the reading into its series: a gauge is set, a
// counter observes only its growth. dumpFunc is the scrape path's counterpart.
func (gf *gaugeFunc) push() {
	gf.mu.Lock()
	defer gf.mu.Unlock()
	counter := gf.s.kind == kindCounter
	if gf.fnVec != nil {
		for lv, v := range gf.fnVec() {
			obsV := v
			if counter {
				obsV = counterDelta(gf.lastVec[lv], v)
				if gf.lastVec == nil {
					gf.lastVec = map[string]float64{}
				}
				gf.lastVec[lv] = v
			}
			gf.s.observe(labels{}.set(gf.labelName, lv), obsV, xxh3.Uint128{}, emptyResource, nil)
		}
		return
	}
	v := gf.fn()
	if counter {
		d := counterDelta(gf.last, v)
		gf.last = v
		v = d
	}
	gf.s.observe(nil, v, xxh3.Uint128{}, emptyResource, nil)
}

// seriesSnap pairs a series with its snapshot, for rearm after a failed export.
type seriesSnap struct {
	s       *series
	samples []sample
}

// Export renders every registered series into one ResourceMetrics with the given resource
// attributes and sends it. The payload must stay fresh per call and never be re-sent: the
// agent marks it as a transform handoff, which may mutate it in place.
func (r *Registry) Export(ctx context.Context, exp Exporter, res pcommon.Resource) error {
	r.mu.Lock()
	series := append([]*series(nil), r.series...)
	funcs := append([]*gaugeFunc(nil), r.funcs...)
	r.mu.Unlock()

	r.passes.Add(1)
	for _, gf := range funcs {
		gf.push()
	}

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	res.CopyTo(rm.Resource())
	scope := rm.ScopeMetrics().AppendEmpty()
	setScope(scope, RegistryScopeName)
	ts := time.Now()
	var snaps []seriesSnap
	for _, s := range series {
		samples := s.snapshot(ts)
		if len(samples) == 0 {
			continue
		}
		renderSeries(scope, s, samples, ts)
		snaps = append(snaps, seriesSnap{s, samples})
	}
	if rm.ScopeMetrics().At(0).Metrics().Len() == 0 {
		return nil
	}
	err := exp.ExportMetrics(ctx, md)
	if err != nil {
		// Nothing is retained: the next export re-reads every value.
		baseline := !partlyDelivered(err)
		for _, sn := range snaps {
			sn.s.rearm(sn.samples, baseline)
		}
	}
	return err
}

// Run exports the registry every interval until ctx is done, then once more.
func (r *Registry) Run(ctx context.Context, exp Exporter, interval time.Duration, res pcommon.Resource, log *slog.Logger) {
	r.ExportEvery(ctx, exp, interval, res, log)
	// WithoutCancel, not Background: otlpexport's ownership marker rides on
	// the context.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), FinalExportTimeout)
	defer cancel()
	r.FinalExport(fctx, exp, res, log)
}

// ExportEvery is Run without the export at the end, for a caller that makes its own
// once its producers have stopped.
func (r *Registry) ExportEvery(ctx context.Context, exp Exporter, interval time.Duration, res pcommon.Resource, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var outage logdedupe.Outage
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := r.Export(ctx, exp, res)
			switch {
			case err != nil:
				// This process's own telemetry is what fails to arrive, so no counter
				// can report it: the line is the only signal and must restate itself.
				now := time.Now()
				if _, loud := outage.Fail(now, reWarnInterval); loud {
					log.Warn("exporting self-metrics failed; this process's own telemetry is not reaching the collector",
						"error", err, "failures", outage.Failures(), "outage", outage.Lasted(now))
				} else {
					log.Debug("exporting self-metrics failed", "error", err, "failures", outage.Failures())
				}
			case outage.Failing():
				n, lasted, _ := outage.Recover(time.Now())
				log.Info("exporting self-metrics succeeded again", "failures", n, "outage", lasted)
			}
		}
	}
}

// FinalExportTimeout is the budget Run's own shutdown branch gives the last export.
const FinalExportTimeout = 10 * time.Second

// FinalExport pushes one last snapshot. The metadata service calls it once more after its
// producers have stopped, so that counters bumped by the final flushes are not lost. ctx
// is the caller's shutdown budget.
func (r *Registry) FinalExport(ctx context.Context, exp Exporter, res pcommon.Resource, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	if err := r.Export(ctx, exp, res); err != nil {
		log.Warn("final self-metrics export failed", "error", err)
	}
}
