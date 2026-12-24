// SPDX-License-Identifier: MIT

package metrics

// The OTLP output half BOTH products share. A change here changes the self-metrics
// wire format and the log-derived one alike.

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// Exporter sends OTLP metrics.
type Exporter interface {
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// ScopeName is the instrumentation scope of log-derived metrics.
const ScopeName = "github.com/JohanLindvall/kubescrape/internal/metrics"

// RegistryScopeName is the instrumentation scope of the self-metrics Registry.
const RegistryScopeName = "github.com/JohanLindvall/kubescrape/internal/obs"

// scopeVersion is the build version stamped on every scope. internal/obs pushes it
// here at init, because importing obs would be a cycle. Empty means no version is
// set.
var scopeVersion atomic.Pointer[string]

// SetScopeVersion records the build version to stamp on exported scopes.
func SetScopeVersion(v string) { scopeVersion.Store(&v) }

func setScope(sm pmetric.ScopeMetrics, name string) {
	sc := sm.Scope()
	sc.SetName(name)
	if v := scopeVersion.Load(); v != nil && *v != "" {
		sc.SetVersion(*v)
	}
}

// reWarnInterval is how often a persisting export or retention failure restates
// itself.
const reWarnInterval = 5 * time.Minute

// renderSeries appends the samples' data points to scope, reusing the Metric an
// earlier call for the same name created: a retained generation and the fresh snapshot
// must share ONE Metric, since OTLP allows one per name. Generations arrive
// oldest-first, which keeps the points in timestamp order.
func renderSeries(scope pmetric.ScopeMetrics, s *series, samples []sample, ts time.Time) {
	var m pmetric.Metric
	found := false
	ms := scope.Metrics()
	for i := 0; i < ms.Len(); i++ {
		if ms.At(i).Name() == s.name {
			m, found = ms.At(i), true
			break
		}
	}
	if !found {
		m = ms.AppendEmpty()
		m.SetName(s.name)
		m.SetDescription(s.desc)
	}

	switch s.kind {
	case kindHistogram:
		renderHistogram(m, s, samples, ts)
	case kindSummary:
		renderSummary(m, samples, ts)
	case kindGauge:
		if m.Type() != pmetric.MetricTypeGauge {
			m.SetEmptyGauge()
		}
		renderNumber(m.Gauge().DataPoints(), samples, ts, false)
	default: // counter
		if m.Type() != pmetric.MetricTypeSum {
			sum := m.SetEmptySum()
			sum.SetIsMonotonic(true)
			sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		}
		renderNumber(m.Sum().DataPoints(), samples, ts, true)
	}
}

// StartBefore is the start timestamp for a cumulative point at ts: start when it is
// earlier, otherwise 0, which omits it. Call it wherever a start is written, because a
// start can be later than ts: a series can be admitted after its export read the clock,
// and a scraped sample can predate the agent.
//
// Do not clamp to ts instead: some backends read start == ts as a reset.
func StartBefore(start, ts pcommon.Timestamp) pcommon.Timestamp {
	if start < ts {
		return start
	}
	return 0
}

// startOf is the start timestamp of s in an export at ts, or 0.
func startOf(s sample, ts time.Time) pcommon.Timestamp {
	return StartBefore(pcommon.NewTimestampFromTime(time.Unix(s.start, 0)), pcommon.NewTimestampFromTime(ts))
}

// baselineBack is how far before the export the older of a counter's two synthetic
// zeros is stamped; the younger is at half of it.
const baselineBack = 2 * time.Minute

// renderNumber writes gauge or counter samples as number data points. A counter's first
// point is preceded by two synthetic zeros so that rate() has a baseline (one minute is
// too short given timestamp normalization: Mimir takes the max value for a counter).
//
// The start timestamp does not replace them: Prometheus-lineage backends discard it by
// default, and rate() needs two samples anyway.
func renderNumber(dps pmetric.NumberDataPointSlice, samples []sample, ts time.Time, counter bool) {
	now := pcommon.Timestamp(ts.UnixNano())
	for _, s := range samples {
		start := startOf(s, ts)
		// With no start there is nothing to keep the zeros after.
		if counter && s.initial && start != 0 {
			baselineZeros(dps, s.labels, start, ts)
		}
		dp := dps.AppendEmpty()
		dp.SetDoubleValue(s.value)
		dp.SetStartTimestamp(start)
		dp.SetTimestamp(now)
		putLabels(dp.Attributes(), s.labels)
	}
}

// baselineZeros appends a first counter point's synthetic zeros, at baselineBack and
// half of it before ts, but only strictly AFTER the stream's start. When neither
// qualifies, in a process's first minutes, a single zero goes just after the start.
//
// Never emit one at or before the start: it could precede the previous process's last
// samples of the same series, and be refused or stored as a fake reset.
func baselineZeros(dps pmetric.NumberDataPointSlice, labels string, start pcommon.Timestamp, ts time.Time) {
	zero := func(at pcommon.Timestamp) {
		dp := dps.AppendEmpty()
		dp.SetDoubleValue(0)
		dp.SetStartTimestamp(start)
		dp.SetTimestamp(at)
		putLabels(dp.Attributes(), labels)
	}
	emitted := false
	for _, back := range [...]time.Duration{baselineBack, baselineBack / 2} {
		if at := pcommon.Timestamp(ts.Add(-back).UnixNano()); at > start {
			zero(at)
			emitted = true
		}
	}
	if end := pcommon.Timestamp(ts.UnixNano()); !emitted && end > start {
		if at := start + min(pcommon.Timestamp(time.Second), (end-start)/2); at > start && at < end {
			zero(at)
		}
	}
}

// renderSummary writes summary samples as OTLP summary points with count and sum, no
// quantiles.
func renderSummary(m pmetric.Metric, samples []sample, ts time.Time) {
	now := pcommon.Timestamp(ts.UnixNano())
	// SetEmptySummary would wipe an earlier generation's points.
	if m.Type() != pmetric.MetricTypeSummary {
		m.SetEmptySummary()
	}
	dps := m.Summary().DataPoints()
	for _, s := range samples {
		dp := dps.AppendEmpty()
		dp.SetStartTimestamp(startOf(s, ts))
		dp.SetTimestamp(now)
		dp.SetCount(s.count)
		dp.SetSum(s.value)
		putLabels(dp.Attributes(), s.labels)
	}
}

// renderHistogram writes one cumulative OTLP histogram point per sample.
func renderHistogram(m pmetric.Metric, s *series, samples []sample, ts time.Time) {
	now := pcommon.Timestamp(ts.UnixNano())

	// SetEmptyHistogram would wipe an earlier generation's points.
	if m.Type() != pmetric.MetricTypeHistogram {
		m.SetEmptyHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	}
	hist := m.Histogram()

	for _, samp := range samples {
		dp := hist.DataPoints().AppendEmpty()
		dp.SetStartTimestamp(startOf(samp, ts))
		dp.SetTimestamp(now)
		putLabels(dp.Attributes(), samp.labels)
		dp.ExplicitBounds().FromRaw(s.bounds) // copies
		dp.SetSum(samp.value)
		dp.SetCount(samp.count)
		dp.BucketCounts().FromRaw(absoluteBuckets(samp.counts, samp.count))
	}
}

// absoluteBuckets converts cumulative bucket counts into the absolute ones OTLP wants,
// +Inf being the total minus the last. The subtraction cannot underflow, because record
// increments total and counts together.
func absoluteBuckets(counts []uint64, total uint64) []uint64 {
	out := make([]uint64, len(counts)+1)
	var prev uint64
	for i, c := range counts {
		out[i] = c - prev
		prev = c
	}
	out[len(counts)] = total - prev
	return out
}

func putLabels(dst pcommon.Map, serialized string) {
	lbls, _ := parseLabels(serialized)
	dst.EnsureCapacity(len(lbls))
	for _, e := range lbls {
		if e.key != "" && e.value != "" {
			dst.PutStr(e.key, e.value)
		}
	}
}
