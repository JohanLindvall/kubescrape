// SPDX-License-Identifier: MIT

package cumagg

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// AppendKeyPart appends one length-prefixed value to a series key, so distinct
// tuples never collide (("a","bc") vs ("ab","c")). The length is a uvarint:
// prefix-free, and cheaper than decimal on this per-span path.
func AppendKeyPart(dst []byte, v string) []byte {
	n := uint(len(v))
	for n >= 0x80 {
		dst = append(dst, byte(n)|0x80)
		n >>= 7
	}
	dst = append(dst, byte(n))
	return append(dst, v...)
}

// BucketIndex is the index of the first bound >= v, or the +Inf overflow bucket.
func BucketIndex(bounds []float64, v float64) int {
	for i, b := range bounds {
		if v <= b {
			return i
		}
	}
	return len(bounds)
}

// MaxLabelBytes bounds one label value. The cardinality cap counts series, not
// bytes, and these values come from unauthenticated senders, who could otherwise
// pin arbitrary memory for staleAfter.
const MaxLabelBytes = 256

// Trunc bounds a value that is consumed at once, such as a key part. The result
// keeps the WHOLE original alive; use Retain for a value that is kept.
//
// A key part must be cut exactly where the rendered label is. An untruncated key
// is finer than its label, so two series would render identical attribute sets.
func Trunc(v string) string {
	if len(v) <= MaxLabelBytes {
		return v
	}
	return v[:truncLen(v)]
}

// truncLen is where a value longer than MaxLabelBytes is cut: the byte bound,
// backed off to a rune boundary, since invalid UTF-8 in an OTLP string can get
// the whole payload rejected.
func truncLen(v string) int {
	end := MaxLabelBytes
	for end > 0 && v[end]&0xC0 == 0x80 {
		end--
	}
	if end == 0 {
		// Already invalid UTF-8, all continuation bytes. An empty label would
		// merge series that differ only in it, so cut at the byte bound.
		return MaxLabelBytes
	}
	return end
}

// Retain is Trunc for a value something KEEPS. It clones when it truncates,
// because a slice would pin the sender's whole string. Do not use it for a
// consumed value: that allocates per span.
func Retain(v string) string {
	if len(v) <= MaxLabelBytes {
		return v
	}
	return strings.Clone(v[:truncLen(v)])
}

// AttrStr is an attribute's value as a string, "" when absent.
func AttrStr(m pcommon.Map, key string) string {
	if v, ok := m.Get(key); ok {
		return ValueStr(v)
	}
	return ""
}

// DimValue resolves one configured dimension: the span attribute first, then the
// resource's (Tempo reads the resource first). A span attribute that renders
// empty falls through to the resource.
//
// Key and label must both resolve through it, or a series' key disagrees with
// the labels it renders. It returns the Value so that a key can append it
// without materializing a string (AppendValueKeyPart).
func DimValue(spanAttrs, resAttrs pcommon.Map, key string) (pcommon.Value, bool) {
	if v, ok := spanAttrs.Get(key); ok && !rendersEmpty(v) {
		return v, true
	}
	return resAttrs.Get(key)
}

// DimStr is DimValue as a label value, "" when unset.
func DimStr(spanAttrs, resAttrs pcommon.Map, key string) string {
	if v, ok := DimValue(spanAttrs, resAttrs, key); ok {
		return ValueStr(v)
	}
	return ""
}

// rendersEmpty reports whether v.AsString() is "", without calling it. An empty
// map or slice renders "{}" or "[]", so those are not empty.
func rendersEmpty(v pcommon.Value) bool {
	switch v.Type() {
	case pcommon.ValueTypeEmpty:
		return true
	case pcommon.ValueTypeStr:
		return v.Str() == ""
	case pcommon.ValueTypeBytes:
		return v.Bytes().Len() == 0
	}
	return false
}

// ValueStr is v.AsString(), byte for byte, without the allocation AsString makes
// for an Int over 99: a status-code dimension would cost one per span. The table
// strings are static, so retaining one pins nothing.
func ValueStr(v pcommon.Value) string {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return v.Str()
	case pcommon.ValueTypeInt:
		if n := v.Int(); n >= 0 && n < smallInts {
			return smallIntStrs()[n]
		}
	}
	return v.AsString()
}

// smallInts bounds ValueStr's table: it covers every HTTP and gRPC status code.
const smallInts = 1000

// smallIntStrs is ValueStr's table: slices of one backing string, built on first
// use.
var smallIntStrs = sync.OnceValue(func() *[smallInts]string {
	var ends [smallInts]int
	buf := make([]byte, 0, 3*smallInts)
	for n := range smallInts {
		buf = strconv.AppendInt(buf, int64(n), 10)
		ends[n] = len(buf)
	}
	t := new([smallInts]string)
	all, start := string(buf), 0
	for n, end := range ends {
		t[n] = all[start:end]
		start = end
	}
	return t
})

// AppendValueKeyPart appends exactly AppendKeyPart(dst, Trunc(v.AsString())),
// byte for byte, without materializing the string: a key finer or coarser than
// its label duplicates or merges series.
func AppendValueKeyPart(dst []byte, v pcommon.Value) []byte {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return AppendKeyPart(dst, Trunc(v.Str()))
	case pcommon.ValueTypeInt:
		var digits [20]byte // len("-9223372036854775808")
		d := strconv.AppendInt(digits[:0], v.Int(), 10)
		// The uvarint length prefix; at most 20, so one byte.
		dst = append(dst, byte(len(d)))
		return append(dst, d...)
	}
	return AppendKeyPart(dst, Trunc(ValueStr(v)))
}

// SpanSeconds is a span's duration, 0 for an unset start or end and for a clock-skewed
// end.
func SpanSeconds(span ptrace.Span) float64 {
	end, start := span.EndTimestamp(), span.StartTimestamp()
	if start == 0 || end <= start {
		return 0
	}
	return float64(end-start) / float64(time.Second)
}

// Exemplar links one latency bucket to a request that landed in it.
type Exemplar struct {
	Set     bool
	Value   float64
	TS      pcommon.Timestamp
	TraceID pcommon.TraceID
	SpanID  pcommon.SpanID
}

// RecordExemplar keeps this sample as bucket idx's exemplar, latest wins, and
// returns ex, allocated on first use. A sample without a trace id is skipped: it
// would be a dead link.
func RecordExemplar(ex []Exemplar, buckets, idx int, v float64, ts pcommon.Timestamp, tid pcommon.TraceID, sid pcommon.SpanID) []Exemplar {
	if tid.IsEmpty() {
		return ex
	}
	if ex == nil {
		ex = make([]Exemplar, buckets)
	}
	ex[idx] = Exemplar{Set: true, Value: v, TS: ts, TraceID: tid, SpanID: sid}
	return ex
}

// ClearExemplars marks every slot unset, keeping the slice. Call it only for a
// DELIVERED payload: a failed send keeps its exemplars for the retry.
func ClearExemplars(ex []Exemplar) {
	for i := range ex {
		ex[i].Set = false
	}
}

func PutExemplar(dst pmetric.ExemplarSlice, e Exemplar) {
	x := dst.AppendEmpty()
	x.SetDoubleValue(e.Value)
	x.SetTimestamp(e.TS)
	x.SetTraceID(e.TraceID)
	x.SetSpanID(e.SpanID)
}

// SumMetric appends a monotonic cumulative Sum shell and returns its data points.
// The Prometheus translation keys its `_total` rule off that shape, so a name
// that already ends in _total survives only while it holds.
func SumMetric(sm pmetric.ScopeMetrics, name, desc, unit string) pmetric.NumberDataPointSlice {
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	m.SetDescription(desc)
	if unit != "" {
		m.SetUnit(unit)
	}
	s := m.SetEmptySum()
	s.SetIsMonotonic(true)
	s.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	return s.DataPoints()
}

// HistMetric appends a cumulative Histogram shell in seconds and returns its data
// points.
func HistMetric(sm pmetric.ScopeMetrics, name, desc string) pmetric.HistogramDataPointSlice {
	m := sm.Metrics().AppendEmpty()
	m.SetName(name)
	m.SetDescription(desc)
	m.SetUnit("s")
	h := m.SetEmptyHistogram()
	h.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	return h.DataPoints()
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
