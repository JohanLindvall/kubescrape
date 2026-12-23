// SPDX-License-Identifier: MIT

// Package cumagg is the cumulative-series state machine behind agent/spanmetrics
// and agent/servicegraph. Neither can use metrics.Registry, which expresses
// neither exemplars nor a per-series start timestamp. The rules it owns:
//
//   - values move observed -> rendered -> delivered, and only a DELIVERED series
//     may be evicted: anything else destroys values no collector saw;
//   - an export (render, send, mark) is one transaction and never overlaps
//     another (Store.exportGate);
//   - eviction keeps the cardinality cap from being a one-way latch;
//   - a re-created series gets a fresh start timestamp, or the restarted counter
//     reads as jumping backwards;
//   - exemplars are cleared on delivery, so a failed send keeps them;
//   - an idle cycle sends no payload;
//   - the loop makes one final export on a detached context.
package cumagg

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// finalExportTimeout bounds the detached export Run makes after its context is
// cancelled: long enough for one round trip to a collector that is up, short
// enough that a shutting-down process is not held by one that is not.
const finalExportTimeout = 10 * time.Second

// Counter is one obs counter. Each aggregator passes its own, so an operator can
// tell which cap bound.
type Counter interface{ Inc() }

// Exporter sends one OTLP metrics payload; satisfied by otlpexport.Client.
type Exporter interface {
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// State tracks a series' values from observation to delivery, so eviction only
// ever drops values the collector has acked.
type State uint8

const (
	// Observed means there are new values since the last render.
	Observed State = iota
	// Rendered means the values went into a payload; delivery is unknown.
	Rendered
	// Delivered means a payload carrying them was acked.
	Delivered
)

// Meta is the bookkeeping every cumulative series carries. Embed it in the
// aggregate; the Store reads and writes it through Series.
type Meta struct {
	// Start is when this series was created, fresh after an eviction: that is how
	// OTLP spells the counter reset.
	Start time.Time
	// LastSeen is the last observation; eviction needs staleness AND State.
	LastSeen time.Time
	State    State
}

func (m *Meta) meta() *Meta { return m }

// Series is any pointer to a struct embedding Meta; the unexported method makes
// embedding the only way to satisfy it.
type Series interface{ meta() *Meta }

// Options configures a Store.
type Options[S Series] struct {
	// Scope is the OTLP instrumentation scope name stamped on every payload.
	Scope string
	// Name is what the export loop's log lines call this aggregate ("span
	// metrics", "service-graph metrics").
	Name string
	// MaxCardinality bounds the distinct series. A new one over the cap is refused
	// and counted; admitted series keep reporting.
	MaxCardinality int
	// StaleAfter evicts a delivered series not observed since. Zero DISABLES
	// eviction; parse the operator's spelling with ParseStaleAfter.
	StaleAfter time.Duration
	// Dropped counts cardinality-cap refusals, Evicted counts stale evictions.
	Dropped, Evicted Counter
	// Now is the clock. To share an injectable clock field, pass a method value
	// that reads it, not the field's current value.
	Now func() time.Time
	// NewSeries makes an empty series. The Store stamps Meta.Start; the caller
	// fills the rest when AdmitLocked reports the series fresh.
	NewSeries func() S
	// Render writes the caller's metrics into sm, leaving it EMPTY when there is
	// nothing to report. It is called with the Store unlocked.
	Render func(sm pmetric.ScopeMetrics, now time.Time)
	// ResetExemplars clears one series' exemplars after a DELIVERED export; nil
	// for an aggregator without exemplars. It runs under the Store's lock.
	ResetExemplars func(S)
}

// Store holds the series map and runs the state machine over it.
//
// Its mutex is exported through Lock/Unlock because lookup and fold must share
// one hold, and passing a closure would allocate per span or edge.
type Store[S Series] struct {
	opt Options[S]

	mu     sync.Mutex
	series map[string]S
	// rendered lists the series the current render marked (guarded by mu), for
	// the delivery mark to walk. Export empties it on every way out: a leftover
	// list would pin series eviction has dropped.
	rendered []S
	// capRefused counts cap refusals since the export loop last reported them.
	// Atomic because Run reads it without the series lock.
	capRefused atomic.Uint64
	// capWarn throttles that line.
	capWarn logdedupe.Throttle

	// exportGate holds one token, taken for a whole Export. The delivery mark
	// cannot tell whose render marked a series, so of two overlapping exports one's
	// success would certify values only the other's FAILED payload carried, and
	// eviction could destroy them unseen. A shutdown export can overlap Run's.
	//
	// A channel because the acquire must be cancellable: final exports run on a
	// shutdown budget, which a wedged send would otherwise consume.
	exportGate chan struct{}
}

// NewStore builds a Store from opt.
func NewStore[S Series](opt Options[S]) *Store[S] {
	if opt.Now == nil {
		opt.Now = time.Now
	}
	st := &Store[S]{opt: opt, series: make(map[string]S), exportGate: make(chan struct{}, 1)}
	st.exportGate <- struct{}{} // the token starts free
	return st
}

// Lock takes the series lock, which every *Locked method requires.
func (st *Store[S]) Lock() { st.mu.Lock() }

// Unlock releases the series lock.
func (st *Store[S]) Unlock() { st.mu.Unlock() }

// AdmitLocked returns the series stored under key, creating it when absent.
// fresh means the caller still has to fill its own parts; ok is false when the
// cap refused a NEW series, which is counted here.
//
// key is a []byte because map[string(key)] does not copy for the lookup, so a
// warm series costs no allocation.
func (st *Store[S]) AdmitLocked(key []byte, now time.Time) (s S, fresh, ok bool) {
	if got, have := st.series[string(key)]; have {
		return got, false, true
	}
	if len(st.series) >= st.opt.MaxCardinality {
		if st.opt.Dropped != nil {
			st.opt.Dropped.Inc()
		}
		// The log line is the export loop's job (reportCapPressure): this path is
		// per span / per edge and allocation-budgeted.
		st.capRefused.Add(1)
		return s, false, false // s is still the zero value
	}
	s = st.opt.NewSeries()
	s.meta().Start = now
	st.series[string(key)] = s
	return s, true, true
}

// ObservedLocked records that s was just observed. Call it last in a fold:
// returning to Observed stops eviction from dropping unrendered values.
func (st *Store[S]) ObservedLocked(s S, now time.Time) {
	m := s.meta()
	m.LastSeen = now
	m.State = Observed
}

// MarkRenderedLocked records that s' current values went into a payload and
// lists s for the delivery mark.
func (st *Store[S]) MarkRenderedLocked(s S) {
	s.meta().State = Rendered
	st.rendered = append(st.rendered, s)
}

// LivePointersLocked evicts the stale series and appends every survivor to dst
// (the caller's scratch) in map order.
//
// Eviction and collection share ONE walk: a map cannot be iterated across lock
// releases, so this is the one hold on the receive path's mutex that scales
// with MaxCardinality.
func (st *Store[S]) LivePointersLocked(dst []S, now time.Time) []S {
	evict := st.opt.StaleAfter > 0
	for k, s := range st.series {
		// Only Delivered may go: an interval longer than StaleAfter, or a failed
		// export, must not destroy observations unseen.
		if m := s.meta(); evict && m.State == Delivered && now.Sub(m.LastSeen) > st.opt.StaleAfter {
			delete(st.series, k)
			if st.opt.Evicted != nil {
				st.opt.Evicted.Inc()
			}
			continue
		}
		dst = append(dst, s)
	}
	return dst
}

// Len is the number of live series.
func (st *Store[S]) Len() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.series)
}

// Range calls f for every live series, stopping early on false. f runs under the
// lock, so it must not take it. For tests only.
func (st *Store[S]) Range(f func(key string, s S) bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for k, s := range st.series {
		if !f(k, s) {
			return
		}
	}
}

// StaleAfter is the resolved eviction age (0 = eviction disabled).
func (st *Store[S]) StaleAfter() time.Duration { return st.opt.StaleAfter }

// Render builds one payload under res, or an EMPTY pmetric.Metrics when
// Options.Render reported nothing.
//
// Metrics without data points are pruned here: SumMetric and HistMetric append
// the shell first, and an empty one is legal OTLP that would ship unnoticed on
// every export.
func (st *Store[S]) Render(res pcommon.Resource, now time.Time) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	res.CopyTo(rm.Resource())
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(st.opt.Scope)
	sm.Scope().SetVersion(obs.ScopeVersion)

	st.opt.Render(sm, now)
	sm.Metrics().RemoveIf(noDataPoints)
	if sm.Metrics().Len() == 0 {
		return pmetric.NewMetrics()
	}
	return md
}

func noDataPoints(m pmetric.Metric) bool { return otlpsplit.DataPointCount(m) == 0 }

// Export renders the current aggregate under res and sends it once. The series
// are marked delivered only after a successful send, because that mark unlocks
// eviction and clears the exemplars.
//
// Exports are serialized (Store.exportGate). One whose ctx ends while waiting
// returns ctx's error having sent nothing; the next export carries the values.
func (st *Store[S]) Export(ctx context.Context, exp Exporter, res pcommon.Resource) error {
	select {
	case <-st.exportGate:
		defer func() { st.exportGate <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	}
	st.resetRendered()
	defer st.resetRendered()
	md := st.Render(res, st.opt.Now())
	if md.ResourceMetrics().Len() == 0 {
		return nil
	}
	// Consumed: md is never re-offered (a failed send is rendered anew), so the
	// transform may run in place, and a failed send's script drops are counted
	// now or never.
	if err := exp.ExportMetrics(transform.Consumed(ctx), md); err != nil {
		return err
	}
	st.afterDelivered()
	return nil
}

// afterDelivered marks the rendered series delivered and resets the exemplars
// the payload carried. A series observed since the render is back in Observed
// and stays unmarked: its new values are not exported yet. An exemplar recorded
// on it in that window is lost, which is accepted.
//
// It walks st.rendered, not the map, so the walk can be chunked: the receive
// path takes this mutex per span and per edge.
func (st *Store[S]) afterDelivered() {
	st.mu.Lock()
	// Nothing rewrites the entries below this length before Export's deferred
	// reset, so they can be read unlocked.
	ptrs := st.rendered
	st.mu.Unlock()

	st.eachChunked(ptrs, st.markDeliveredLocked)
}

func (st *Store[S]) markDeliveredLocked(_ int, s S) {
	if m := s.meta(); m.State == Rendered {
		m.State = Delivered
	}
	if st.opt.ResetExemplars != nil {
		st.opt.ResetExemplars(s)
	}
}

// resetRendered empties the list and drops its references.
func (st *Store[S]) resetRendered() {
	st.mu.Lock()
	clear(st.rendered)
	st.rendered = st.rendered[:0]
	st.mu.Unlock()
}

// Run exports every interval until ctx is done, then once more. A non-positive
// interval, on which NewTicker would panic, falls back to one minute with a
// warning.
func (st *Store[S]) Run(ctx context.Context, exp Exporter, interval time.Duration, res pcommon.Resource, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	if interval <= 0 {
		log.Warn("a non-positive cumulative-metrics export interval has no meaning (it is not 'off' and not 'as fast as possible'); exporting every minute instead",
			"aggregate", st.opt.Name, "interval", interval)
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var outage logdedupe.Outage
	for {
		select {
		case <-ctx.Done():
			// Detached, because ctx is already done. WithoutCancel, not Background: the
			// otlpexport ownership marker travels as a ctx value.
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalExportTimeout)
			if err := st.Export(fctx, exp, res); err != nil {
				log.Warn("the final cumulative-metrics export failed, so this process' last aggregation window is lost",
					"error", err, "aggregate", st.opt.Name)
			}
			cancel()
			return
		case <-ticker.C:
			err := st.Export(ctx, exp, res)
			now := time.Now()
			switch {
			case err != nil && ctx.Err() != nil:
				// Shutdown interrupted it; the final export carries its series.
			case err != nil:
				if _, loud := outage.Fail(now, exportWarnEvery); loud {
					log.Warn("exporting cumulative metrics failed; the series are cumulative, so the next export carries them",
						"error", err, "aggregate", st.opt.Name, "failures", outage.Failures(), "outage", outage.Lasted(now))
				} else {
					log.Debug("exporting cumulative metrics failed", "error", err, "aggregate", st.opt.Name,
						"failures", outage.Failures())
				}
			case outage.Failing():
				failures, lasted, _ := outage.Recover(now)
				log.Info("cumulative-metrics export recovered", "aggregate", st.opt.Name,
					"failures", failures, "outage", lasted)
			}
			st.reportCapPressure(log)
		}
	}
}

// reportCapPressure emits the throttled line for cap refusals since the last
// report.
//
// The order matters. Ask the throttle before draining the tally, or suppressed
// cycles zero it and the line undercounts its window. Check for refusals before
// asking the throttle, or a quiet cycle spends the slot. It runs only on Run's
// goroutine; a refusal between Load and Swap is carried by the Swap.
func (st *Store[S]) reportCapPressure(log *slog.Logger) {
	if st.capRefused.Load() == 0 || !st.capWarn.Allow(capWarnEvery) {
		return
	}
	n := st.capRefused.Swap(0)
	log.Warn("the cumulative-metrics cardinality cap is refusing new series, so anything that starts now is missing from these metrics until eviction frees a slot",
		"aggregate", st.opt.Name, "dropped", n, "maxCardinality", st.opt.MaxCardinality,
		"series", st.Len(), "staleAfter", st.opt.StaleAfter)
}

const capWarnEvery = 5 * time.Minute

// exportWarnEvery restates a persisting export failure; attempts between are
// logged at Debug.
const exportWarnEvery = 5 * time.Minute
