// SPDX-License-Identifier: MIT

package promscrape

// The OTLP side every batcher shares: a family's descriptor, the size model that
// keeps a chunk under the collector's receive limit, and the point writers.

import (
	"cmp"
	"encoding/hex"
	"math"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// metricMeta is a family's "# HELP"/"# UNIT", stamped once per metric.
type metricMeta struct{ help, unit string }

func sampleMeta(s Sample) metricMeta { return metricMeta{help: s.Help, unit: s.Unit} }

// apply stamps the description and unit on a newly created metric and returns
// the bytes they add to the chunk-size estimate.
func (mm metricMeta) apply(m pmetric.Metric) int {
	n := 0
	if mm.help != "" {
		m.SetDescription(mm.help)
		n += len(mm.help) + metaFieldBytes
	}
	if mm.unit != "" {
		m.SetUnit(mm.unit)
		n += len(mm.unit) + metaFieldBytes
	}
	return n
}

// Size estimation for byte-bounded chunking. A collector's default gRPC receive
// limit is 4 MiB of DECOMPRESSED message, and a batch over it is rejected whole.
// These constants approximate the OTLP protobuf encoding; they run a few percent
// low, which the default BatchBytes headroom absorbs.
//
// Resources and metric descriptors must be charged where they are created: the
// split and cadvisor batchers repeat them per described object, and counting only
// points underestimates a kube-state-metrics split by ~2x.
const (
	pointOverheadBytes = 32 // timestamps, value, framing of one data point
	attrOverheadBytes  = 8  // per-attribute protobuf framing
	// One explicit bound + its count, both fixed 8 bytes in OTLP; only the
	// exponential histogram's counts are varint.
	bucketBytes         = 16
	histFixedBytes      = 16 // count + sum
	quantileBytes       = 18 // quantile + value
	exemplarBytes       = 48 // value, timestamp, trace/span ids (labels charged separately)
	resOverheadBytes    = 24 // ResourceMetrics + Resource + ScopeMetrics framing
	metricOverheadBytes = 16 // one Metric: descriptor framing, type wrapper, temporality
	// One description/unit string field's framing (tag + length varint).
	metaFieldBytes = 3
)

// The instrumentation scope names stamped on every emitted ScopeMetrics.
const (
	scopeName         = "github.com/JohanLindvall/kubescrape/agent/promscrape"
	scopeNameCadvisor = "github.com/JohanLindvall/kubescrape/agent/promscrape/cadvisor"
	scopeNameSummary  = "github.com/JohanLindvall/kubescrape/agent/promscrape/summary"
)

// resourceBytes estimates the encoded size of one ResourceMetrics' non-point
// content. The scope version must be charged too: it is a 40-char revision in a
// shipped build, repeated per described object. A `go test` binary has a 7-char
// fallback, so the chunk-size tests cannot notice an omission.
func resourceBytes(res pcommon.Resource, scopeName string) int {
	n := resOverheadBytes + len(scopeName) + len(obs.ScopeVersion) + metaFieldBytes
	res.Attributes().Range(func(k string, v pcommon.Value) bool {
		n += len(k) + len(v.AsString()) + attrOverheadBytes
		return true
	})
	return n
}

func labelBytes(labels []Label) int {
	n := 0
	for _, l := range labels {
		n += len(l.Name) + len(l.Value) + attrOverheadBytes
	}
	return n
}

// exemplarSize estimates one exemplar's encoded size including its labels, which
// can reach 512 bytes and mostly become FilteredAttributes.
func exemplarSize(e *Exemplar) int {
	return exemplarBytes + labelBytes(e.Labels)
}

func numberBytes(s Sample) int {
	n := pointOverheadBytes + labelBytes(s.Labels)
	if s.Exemplar != nil {
		n += exemplarSize(s.Exemplar)
	}
	return n
}

func histBytes(acc *histAcc) int {
	// +8 for the overflow count: a family that omitted +Inf has no entry in
	// acc.buckets to charge it against.
	n := pointOverheadBytes + histFixedBytes + labelBytes(acc.labels) +
		len(acc.buckets)*bucketBytes + 8
	for i := range acc.exemplars {
		n += exemplarSize(&acc.exemplars[i])
	}
	return n
}

func summBytes(acc *summAcc) int {
	return pointOverheadBytes + histFixedBytes + labelBytes(acc.labels) +
		len(acc.quantiles)*quantileBytes
}

func expHistBytes(p *expPoint) int {
	// 9 bytes/bucket is the max varint: counts near 2^63 need it, and an
	// under-charged batch is rejected whole.
	n := pointOverheadBytes + histFixedBytes + labelBytes(p.labels) +
		16 + // zero threshold + zero count
		(len(p.pos)+len(p.neg))*9 + 16 // varint bucket counts + span framing
	for i := range p.exemplars {
		n += exemplarSize(&p.exemplars[i])
	}
	return n
}

// expPoint is one decoded native histogram.
type expPoint struct {
	labels    []Label
	meta      metricMeta
	exemplars []Exemplar
	ts        int64
	schema    int32
	zeroCount uint64
	zeroTh    float64
	count     uint64
	sum       float64
	hasSum    bool
	pos, neg  []uint64
	posOffset int32
	negOffset int32
}

// pointTS is the sample's own timestamp (ms), or the scrape time when it has
// none that can be represented.
func pointTS(tsMs int64, scrapeTS pcommon.Timestamp) pcommon.Timestamp {
	if tsMs > 0 {
		// Beyond this the nanosecond product wraps int64.
		if tsMs > math.MaxInt64/int64(time.Millisecond) {
			return scrapeTS
		}
		return pcommon.Timestamp(tsMs * int64(time.Millisecond))
	}
	// Zero means no timestamp. A negative one is legal in the classic format,
	// but pcommon.Timestamp is unsigned.
	return scrapeTS
}

// writeNumber appends s to m and returns the point's attributes, for the caller to
// fill, with its charge to the size estimate. That charge covers the sample's own
// labels only. A Sum's start time is subject to metrics.StartBefore. ok is false,
// counted as a name collision, when m has another shape: a family name reused across
// incompatible kinds. The siblings below do the same for the other kinds.
func writeNumber(m pmetric.Metric, startTS, scrapeTS pcommon.Timestamp, s Sample) (attrs pcommon.Map, bytes int, ok bool) {
	ts := pointTS(s.TimestampMs, scrapeTS)
	var dp pmetric.NumberDataPoint
	switch m.Type() {
	case pmetric.MetricTypeSum:
		dp = m.Sum().DataPoints().AppendEmpty()
		dp.SetStartTimestamp(metrics.StartBefore(startTS, ts))
	case pmetric.MetricTypeGauge:
		dp = m.Gauge().DataPoints().AppendEmpty()
	default:
		obs.ScrapeCollisions.Inc()
		return pcommon.Map{}, 0, false
	}
	dp.SetTimestamp(ts)
	dp.SetDoubleValue(s.Value)
	if s.Exemplar != nil {
		setExemplar(dp.Exemplars().AppendEmpty(), *s.Exemplar, scrapeTS)
	}
	return dp.Attributes(), numberBytes(s), true
}

func writeHistogram(m pmetric.Metric, startTS, scrapeTS pcommon.Timestamp, acc *histAcc) (attrs pcommon.Map, bytes int, ok bool) {
	if m.Type() != pmetric.MetricTypeHistogram {
		obs.ScrapeCollisions.Inc()
		return pcommon.Map{}, 0, false
	}
	ts := pointTS(acc.ts, scrapeTS)
	dp := m.Histogram().DataPoints().AppendEmpty()
	dp.SetStartTimestamp(metrics.StartBefore(startTS, ts))
	dp.SetTimestamp(ts)
	fillHistogramPoint(dp, acc)
	for _, e := range acc.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, scrapeTS)
	}
	return dp.Attributes(), histBytes(acc), true
}

func writeExponential(m pmetric.Metric, startTS, scrapeTS pcommon.Timestamp, p expPoint) (attrs pcommon.Map, bytes int, ok bool) {
	if m.Type() != pmetric.MetricTypeExponentialHistogram {
		obs.ScrapeCollisions.Inc()
		return pcommon.Map{}, 0, false
	}
	ts := pointTS(p.ts, scrapeTS)
	dp := m.ExponentialHistogram().DataPoints().AppendEmpty()
	dp.SetStartTimestamp(metrics.StartBefore(startTS, ts))
	dp.SetTimestamp(ts)
	fillExponentialPoint(dp, p)
	for _, e := range p.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, scrapeTS)
	}
	return dp.Attributes(), expHistBytes(&p), true
}

func writeSummary(m pmetric.Metric, startTS, scrapeTS pcommon.Timestamp, acc *summAcc) (attrs pcommon.Map, bytes int, ok bool) {
	if m.Type() != pmetric.MetricTypeSummary {
		obs.ScrapeCollisions.Inc()
		return pcommon.Map{}, 0, false
	}
	ts := pointTS(acc.ts, scrapeTS)
	dp := m.Summary().DataPoints().AppendEmpty()
	dp.SetStartTimestamp(metrics.StartBefore(startTS, ts))
	dp.SetTimestamp(ts)
	fillSummaryPoint(dp, acc)
	return dp.Attributes(), summBytes(acc), true
}

// The shape funcs initialize a just-created metric's kind. A function taking one
// as its `shape` argument must call it synchronously and never retain it:
// addNumber passes a closure per point, which would otherwise escape to the heap.
// TestSplitBatcherRoutingIsAllocationFree and
// TestCadvisorBatcherRoutingIsAllocationFree pin that.
func shapeNumber(m pmetric.Metric, monotonic bool) {
	if monotonic {
		sum := m.SetEmptySum()
		sum.SetIsMonotonic(true)
		sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	} else {
		m.SetEmptyGauge()
	}
}

func shapeHistogram(m pmetric.Metric) {
	m.SetEmptyHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
}

func shapeExponentialHistogram(m pmetric.Metric) {
	m.SetEmptyExponentialHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
}

func shapeSummary(m pmetric.Metric) { m.SetEmptySummary() }

// chargeDescriptor stamps a newly created metric's HELP/UNIT and returns the
// descriptor's full contribution to the chunk-size estimate.
func chargeDescriptor(m pmetric.Metric, name string, meta metricMeta) int {
	return len(name) + metricOverheadBytes + meta.apply(m)
}

// fillHistogramPoint converts accumulated cumulative buckets into the OTLP
// shape: bounds exclude +Inf, counts are de-cumulated, and the overflow bucket is
// derived from the total.
func fillHistogramPoint(dp pmetric.HistogramDataPoint, acc *histAcc) {
	// Stable, so that the last of several equal bounds is the last one exposed.
	slices.SortStableFunc(acc.buckets, func(a, b cumBucket) int { return cmp.Compare(a.le, b.le) })
	// Deduplicate repeated le values (keep the last occurrence).
	buckets := acc.buckets[:0]
	for i, bk := range acc.buckets {
		if i+1 < len(acc.buckets) && acc.buckets[i+1].le == bk.le {
			continue
		}
		buckets = append(buckets, bk)
	}

	total := acc.count
	if !acc.hasCount {
		if n := len(buckets); n > 0 {
			total = buckets[n-1].cum
		}
	}
	dp.SetCount(total)
	if acc.hasSum {
		dp.SetSum(acc.sum)
	}

	bounds := dp.ExplicitBounds()
	counts := dp.BucketCounts()
	// OTLP requires sum(bucket_counts) == count, and a validating collector may
	// reject the whole chunk over one point that breaks it. The exposition's
	// counts may decrease or exceed its _count, so clamp each into [run, total],
	// where run is what this point has emitted so far.
	var run uint64
	for _, bk := range buckets {
		if math.IsInf(bk.le, 1) {
			continue
		}
		bounds.Append(bk.le)
		cum := max(bk.cum, run)
		cum = min(cum, total)
		counts.Append(cum - run)
		run = cum
	}
	// Overflow bucket: closes the point to exactly count.
	counts.Append(total - run)
}

// fillSummaryPoint sets count, sum and sorted quantile values.
func fillSummaryPoint(dp pmetric.SummaryDataPoint, acc *summAcc) {
	if acc.hasCount {
		dp.SetCount(acc.count)
	}
	if acc.hasSum {
		dp.SetSum(acc.sum)
	}
	// Stable for the same reason as in fillHistogramPoint.
	slices.SortStableFunc(acc.quantiles, func(a, b quantileValue) int { return cmp.Compare(a.q, b.q) })
	// Deduplicate repeated quantiles ("0.5" and "0.50"; keep the last): two
	// entries for one quantile become duplicate samples of one Prometheus series.
	for i, qv := range acc.quantiles {
		if i+1 < len(acc.quantiles) && acc.quantiles[i+1].q == qv.q {
			continue
		}
		q := dp.QuantileValues().AppendEmpty()
		q.SetQuantile(qv.q)
		q.SetValue(qv.v)
	}
}

// fillExponentialPoint copies one decoded native histogram onto an OTLP point.
// The schema IS the OTLP scale: both are base-2.
func fillExponentialPoint(dp pmetric.ExponentialHistogramDataPoint, p expPoint) {
	dp.SetScale(p.schema)
	dp.SetZeroCount(p.zeroCount)
	dp.SetZeroThreshold(p.zeroTh)
	dp.SetCount(p.count)
	if p.hasSum {
		dp.SetSum(p.sum)
	}
	dp.Positive().SetOffset(p.posOffset)
	dp.Positive().BucketCounts().FromRaw(p.pos)
	dp.Negative().SetOffset(p.negOffset)
	dp.Negative().BucketCounts().FromRaw(p.neg)
}

func putLabels(attrs pcommon.Map, labels []Label) {
	attrs.EnsureCapacity(len(labels))
	for _, l := range labels {
		attrs.PutStr(l.Name, l.Value)
	}
}

// setExemplar maps an exposition exemplar onto an OTLP one: valid trace_id and
// span_id labels become the id fields, everything else a filtered attribute.
func setExemplar(ex pmetric.Exemplar, e Exemplar, fallbackTS pcommon.Timestamp) {
	ex.SetDoubleValue(e.Value)
	// Through pointTS, because a far-future timestamp wraps here too.
	ex.SetTimestamp(pointTS(e.TimestampMs, fallbackTS))
	for _, l := range e.Labels {
		switch l.Name {
		case "trace_id":
			var id pcommon.TraceID
			if decodeHexID(id[:], l.Value) {
				ex.SetTraceID(id)
				continue
			}
		case "span_id":
			var id pcommon.SpanID
			if decodeHexID(id[:], l.Value) {
				ex.SetSpanID(id)
				continue
			}
		}
		ex.FilteredAttributes().PutStr(l.Name, l.Value)
	}
}

// decodeHexID decodes s into dst when s is exactly dst's hex encoding. The
// length is checked first, so an over-long value from the target costs nothing.
func decodeHexID(dst []byte, s string) bool {
	if len(s) != hex.EncodedLen(len(dst)) {
		return false
	}
	_, err := hex.Decode(dst, []byte(s))
	return err == nil
}
