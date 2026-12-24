// SPDX-License-Identifier: MIT

package promscrape

// Prometheus protobuf exposition parsing: the only format carrying native
// histograms, which map 1:1 onto OTLP exponential histograms (same base-2
// scheme). Opt-in through -scrape-native-histograms. A family with both native
// and classic data uses the native one, as Prometheus does.

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// protoContentType is the media type of the protobuf exposition, for both the
// Accept offer and the response check.
const protoContentType = "application/vnd.google.protobuf"

// maxProtoMessageBytes bounds one delimited MetricFamily message, gunzipped, on
// the WIRE. It does not bound the decode's heap: an empty Metric is two wire
// bytes but a whole struct, so an in-cap message can decode to 265 MiB. That is
// maxProtoDecodedBytes' job.
const maxProtoMessageBytes = 4 << 20

// maxProtoDecodedBytes bounds the heap one message may decode to, estimated by
// protoDecodedSize before the decode runs. A dense realistic 4 MiB family
// estimates at ~38 MiB and fits; the empty-Metric shape at 256 MiB is refused.
// One decode runs per in-flight scrape, so the process-wide worst case is
// -scrape-concurrency times this.
const maxProtoDecodedBytes = 16 * maxProtoMessageBytes

// protoSubmessageBytes is the estimated heap of one decoded submessage and its
// slot in the parent, measured on an empty Metric. Strings are not charged: they
// are no larger than the wire bytes.
const protoSubmessageBytes = 128

// protoDeltaBytes is one decoded int64 of a native histogram's delta list, which
// can cost a single byte on the wire.
const protoDeltaBytes = 8

// protoPresizeBytes bounds what an unverified length prefix may allocate before
// the target has delivered any of the message.
const protoPresizeBytes = 64 << 10

// readDelimited reads the n-byte message body into dst, growing it only as bytes
// arrive. n is the target's claim: sizing dst from it would let a target allocate
// maxProtoMessageBytes per scrape by sending nothing. The buffer is returned for
// reuse.
func readDelimited(r io.Reader, dst []byte, n int) ([]byte, error) {
	start := min(n, protoPresizeBytes)
	if cap(dst) < start {
		dst = make([]byte, 0, start)
	}
	dst = dst[:0]
	for len(dst) < n {
		if len(dst) == cap(dst) {
			grown := make([]byte, len(dst), min(cap(dst)*2, n))
			copy(grown, dst)
			dst = grown
		}
		m, err := io.ReadFull(r, dst[len(dst):min(cap(dst), n)])
		dst = dst[:len(dst)+m]
		if err != nil {
			// ReadFull returns io.EOF when it read nothing, but here that is a
			// truncated message, not the clean end the caller tests io.EOF for.
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return dst, err
		}
	}
	return dst, nil
}

// maxExpBuckets bounds the dense expansion of span-encoded buckets, whose spans
// can declare arbitrary gaps.
const maxExpBuckets = 4096

// parseProtoAndExport consumes a delimited-protobuf exposition. Classic families
// go through the same converter as text samples (ss.accept). Native histograms go
// straight to the batcher, filtered and relabeled under their FAMILY name
// (ss.keep) because they have no component series. malformed includes the
// converter's count on every return path.
func (ss *scrapeSession) parseProtoAndExport(body io.Reader) (malformed int, err error) {
	defer func() {
		malformed += ss.conv.malformed
		if err != nil {
			ss.salvage()
		}
	}()

	br := bufio.NewReaderSize(body, 64*1024)
	var buf []byte
	var mf dto.MetricFamily
	var meta protoMetaBudget
	for {
		n, rerr := binary.ReadUvarint(br)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return malformed, rerr
		}
		if n > maxProtoMessageBytes {
			// Only this refusal is wrapped: read errors carry their own timeout
			// or connect type, which an explicit reason would override.
			return malformed, classify(reasonBody, fmt.Errorf("proto message of %d bytes exceeds the %d-byte cap", n, maxProtoMessageBytes))
		}
		var rerr2 error
		if buf, rerr2 = readDelimited(br, buf, int(n)); rerr2 != nil {
			return malformed, rerr2
		}
		if est := protoDecodedSize(buf, maxProtoDecodedBytes); est > maxProtoDecodedBytes {
			// Before the decode, so the heap is never built. What was converted
			// earlier still ships (salvage).
			malformed++
			return malformed, classify(reasonBody, fmt.Errorf("proto message of %d bytes would decode to over %d bytes of heap (estimated at least %d)", n, maxProtoDecodedBytes, est))
		}
		mf.Reset()
		if perr := proto.Unmarshal(buf, &mf); perr != nil {
			malformed++
			continue
		}
		bad, ferr := ss.protoFamily(&mf, &meta)
		malformed += bad
		if ferr != nil {
			return malformed, ferr
		}
		if ferr := ss.flushIfFull(); ferr != nil {
			return malformed, ferr
		}
	}
	if ferr := ss.conv.finish(); ferr != nil {
		return malformed, ferr
	}
	return malformed, nil
}

// protoMetaBudget is the protobuf front's copy of the text parser's
// per-exposition HELP/UNIT accounting (promparse's setMeta). It must charge the
// same way, name included although nothing here retains it, so that a target is
// described alike whichever format it negotiates.
//
// The one difference is a family repeated within an exposition, which this front
// charges again because it keeps no per-family table. A conforming protobuf
// exposition never repeats one.
type protoMetaBudget struct {
	bytes    int // charged against maxMetaBytes
	families int // families described, against maxTrackedFamilies
}

// admit returns the part of a family's HELP and UNIT the budget has room for, and
// charges it. HELP goes first and a field that does not fit is dropped alone, as
// in the text front.
func (b *protoMetaBudget) admit(family, help, unit string) (string, string) {
	described := false
	if help != "" && !b.charge(family, len(help), &described) {
		help = ""
	}
	if unit != "" && !b.charge(family, len(unit), &described) {
		unit = ""
	}
	return help, unit
}

// charge spends n bytes, plus the family name and a family slot on the family's
// first admitted field, or spends nothing and reports false.
func (b *protoMetaBudget) charge(family string, n int, described *bool) bool {
	if !*described {
		if b.families >= maxTrackedFamilies {
			return false
		}
		n += len(family)
	}
	if b.bytes+n > maxMetaBytes {
		return false
	}
	b.bytes += n
	if !*described {
		b.families++
		*described = true
	}
	return true
}

// protoFamily converts one MetricFamily. Native points bypass ss.accept, so they
// charge MaxSamples via ss.countNative and flush between points themselves.
//
// It must check the scrape context per Metric and per component row: the whole
// message is resident, so no socket read enforces the deadline, and one message
// of wide label sets could otherwise run for tens of seconds while cycle() waits.
func (ss *scrapeSession) protoFamily(mf *dto.MetricFamily, meta *protoMetaBudget) (int, error) {
	malformed := 0
	name := mf.GetName()
	// The text grammar rejects a nameless sample, but an unset proto name
	// decodes cleanly and would export an empty-named metric. The decoder does not
	// check UTF-8 either, because the schema is proto2.
	if name == "" || !utf8.ValidString(name) {
		return len(mf.GetMetric()), nil
	}
	// A field past the budget is dropped, and the family still ships.
	help, unit := meta.admit(name,
		strings.ToValidUTF8(mf.GetHelp(), invalidUTF8Replacement),
		strings.ToValidUTF8(mf.GetUnit(), invalidUTF8Replacement))
	e := protoEmit{ss: ss, base: Sample{Family: name, Help: help, Unit: unit}}
	// One reusable exemplar per family: a Sample only borrows it for the call.
	var ex Exemplar
	typ := mf.GetType()
	// Built once per family, not per Metric.
	var nameBucket, nameSum, nameCount, nameGSum, nameGCount string
	switch typ {
	case dto.MetricType_SUMMARY:
		nameSum, nameCount = name+"_sum", name+"_count"
	case dto.MetricType_HISTOGRAM:
		nameBucket, nameSum, nameCount = name+"_bucket", name+"_sum", name+"_count"
	case dto.MetricType_GAUGE_HISTOGRAM:
		nameBucket, nameGSum, nameGCount = name+"_bucket", name+"_gsum", name+"_gcount"
	}
	var floats floatStrings
	// comp is a component row's label set, built once per Metric in one reused
	// slice; each row rewrites only the last slot. Safe because a Sample only
	// borrows its Labels for the accept call.
	var comp []Label
	native := typ == dto.MetricType_HISTOGRAM && familyIsNative(mf)
	var droppedClassic, droppedNHCB int
	defer func() {
		if droppedClassic > 0 {
			obs.ScrapeHistogramMixed.WithLabelValues(ss.pipeline, "classic").Add(float64(droppedClassic))
		}
		if droppedNHCB > 0 {
			obs.ScrapeHistogramMixed.WithLabelValues(ss.pipeline, "nhcb").Add(float64(droppedNHCB))
		}
		if droppedClassic > 0 || droppedNHCB > 0 {
			// Keyed on the target alone: the family name comes off the scraped
			// body, and fresh names would fill the never-expiring warnOnce table
			// and silence every other complaint.
			ss.s.warnOnce("histmixed:"+ss.warnKey,
				"a protobuf histogram family carries more than one representation; the metrics in the losing one are dropped",
				"target", ss.what, "metric", clipForLog(name), "native", native,
				"droppedClassic", droppedClassic, "droppedNHCB", droppedNHCB)
		}
	}()
	for _, m := range mf.GetMetric() {
		if err := ss.ctx.Err(); err != nil {
			return malformed, err
		}
		labels, ok := protoLabels(m)
		if !ok {
			malformed++
			continue
		}
		ts := m.GetTimestampMs()
		e.base.TimestampMs = ts
		switch typ {
		case dto.MetricType_COUNTER:
			cnt := m.GetCounter()
			if err := e.emit(name, RoleCounter, labels, cnt.GetValue(), ss.protoExemplar(cnt.GetExemplar(), &ex)); err != nil {
				return malformed, err
			}
		case dto.MetricType_GAUGE, dto.MetricType_UNTYPED:
			v := m.GetGauge().GetValue()
			if typ == dto.MetricType_UNTYPED {
				v = m.GetUntyped().GetValue()
			}
			if err := e.emit(name, RoleGauge, labels, v, nil); err != nil {
				return malformed, err
			}
		case dto.MetricType_SUMMARY:
			sum := m.GetSummary()
			if comp, ok = withComponent(comp, labels, "quantile", len(sum.GetQuantile())); !ok {
				malformed++
				continue
			}
			for _, q := range sum.GetQuantile() {
				if err := ss.ctx.Err(); err != nil {
					return malformed, err
				}
				comp[len(comp)-1].Value = floats.get(q.GetQuantile())
				if err := e.emit(name, RoleSummaryQuantile, comp, q.GetValue(), nil); err != nil {
					return malformed, err
				}
			}
			if err := e.emit(nameSum, RoleSummarySum, labels, sum.GetSampleSum(), nil); err != nil {
				return malformed, err
			}
			if err := e.emit(nameCount, RoleSummaryCount, labels, float64(sum.GetSampleCount()), nil); err != nil {
				return malformed, err
			}
		case dto.MetricType_GAUGE_HISTOGRAM:
			// OTLP has no gauge-histogram shape. The buckets are a current snapshot
			// that may decrease, so a cumulative histogram would misdeclare their
			// temporality. The components ship as gauges under the OpenMetrics
			// names, as the text front does; a native one keeps only its
			// _gcount/_gsum.
			h := m.GetHistogram()
			if comp, ok = withComponent(comp, labels, "le", len(h.GetBucket())); !ok {
				malformed++
				continue
			}
			for _, b := range h.GetBucket() {
				if err := ss.ctx.Err(); err != nil {
					return malformed, err
				}
				comp[len(comp)-1].Value = floats.get(b.GetUpperBound())
				if err := e.emit(nameBucket, RoleGauge, comp, bucketCount(b), nil); err != nil {
					return malformed, err
				}
			}
			if err := e.emit(nameGSum, RoleGauge, labels, h.GetSampleSum(), nil); err != nil {
				return malformed, err
			}
			if err := e.emit(nameGCount, RoleGauge, labels, sampleCount(h), nil); err != nil {
				return malformed, err
			}
		case dto.MetricType_HISTOGRAM:
			h := m.GetHistogram()
			if native {
				if r := reprOf(h); r != reprNative {
					// The family ships as one exponential histogram metric, so a
					// child in another shape is dropped, and counted.
					if r == reprNHCB {
						droppedNHCB++
					} else {
						droppedClassic++
					}
					continue
				}
				if err := ss.countNative(); err != nil {
					return malformed, err
				}
				if !ss.keep(name, labels) {
					continue
				}
				if !ss.addNativeHistogram(name, metricMeta{help: help, unit: unit}, labels, h, ts) {
					malformed++
					continue
				}
				if err := ss.flushIfFull(); err != nil {
					return malformed, err
				}
				continue
			}
			if isNHCB(h) {
				// The bounds are unreachable (see isNHCB). Converting it as classic
				// would ship a count and sum beside a boundless distribution.
				malformed++
				continue
			}
			// Not before the native branch, where `le` is an ordinary label.
			if comp, ok = withComponent(comp, labels, "le", len(h.GetBucket())); !ok {
				malformed++
				continue
			}
			for _, b := range h.GetBucket() {
				if err := ss.ctx.Err(); err != nil {
					return malformed, err
				}
				comp[len(comp)-1].Value = floats.get(b.GetUpperBound())
				if err := e.emit(nameBucket, RoleHistogramBucket, comp, bucketCount(b), ss.protoExemplar(b.GetExemplar(), &ex)); err != nil {
					return malformed, err
				}
			}
			if err := e.emit(nameSum, RoleHistogramSum, labels, h.GetSampleSum(), nil); err != nil {
				return malformed, err
			}
			if err := e.emit(nameCount, RoleHistogramCount, labels, sampleCount(h), nil); err != nil {
				return malformed, err
			}
		default:
			malformed++
		}
	}
	return malformed, nil
}

// protoEmit emits the Samples of one protobuf family. base carries the fields
// every row shares. Help and Unit must be on every row: an accumulator takes its
// meta from whichever component sample creates it.
type protoEmit struct {
	ss   *scrapeSession
	base Sample
}

// emit accepts one row. The Sample only borrows labels and ex for the call.
func (e *protoEmit) emit(name string, role SampleRole, labels []Label, v float64, ex *Exemplar) error {
	smp := e.base
	smp.Name, smp.Role, smp.Labels, smp.Value, smp.Exemplar = name, role, labels, v, ex
	return e.ss.accept(smp)
}

// protoExemplar converts a protobuf exemplar into the text path's shape, reusing
// the caller's scratch. nil when there is none or -scrape-exemplars is off.
//
// The label block is bounded by OpenMetrics' 128 code points, as in the text
// front. That also bounds the O(labels²) scans (hasLabel, and PutStr in
// setExemplar), which run uninterruptibly on the scrape goroutine. A refused
// exemplar is not malformed: its sample is still exported.
func (ss *scrapeSession) protoExemplar(pe *dto.Exemplar, scratch *Exemplar) *Exemplar {
	if pe == nil || !ss.s.cfg.Exemplars {
		return nil
	}
	lps := pe.GetLabel()
	// Every accepted label costs at least one rune, so a longer list cannot fit.
	if len(lps) > maxExemplarLabelSetRunes {
		ss.badExemplars++
		return nil
	}
	runes := 0
	for _, lp := range lps {
		runes += utf8.RuneCountInString(lp.GetName()) + utf8.RuneCountInString(lp.GetValue())
		if runes > maxExemplarLabelSetRunes {
			ss.badExemplars++
			return nil
		}
	}
	var ok bool
	if scratch.Labels, ok = appendProtoLabels(scratch.Labels[:0], lps); !ok {
		ss.badExemplars++
		return nil
	}
	scratch.Value = pe.GetValue()
	scratch.TimestampMs = 0
	if t := pe.GetTimestamp(); t.IsValid() {
		scratch.TimestampMs = t.AsTime().UnixMilli()
	}
	return scratch
}

// histRepr is the representation a HISTOGRAM message carries. Each maps to a
// different OTLP metric type, or for NHCB to none.
type histRepr uint8

const (
	reprClassic histRepr = iota // per-bucket `bucket` rows -> OTLP Histogram
	reprNative                  // span-encoded exponential -> OTLP ExponentialHistogram
	reprNHCB                    // custom-bucket native (schema -53) -> nothing, see isNHCB
)

func reprOf(h *dto.Histogram) histRepr {
	switch {
	case isNative(h):
		return reprNative
	case isNHCB(h):
		return reprNHCB
	default:
		return reprClassic
	}
}

// familyIsNative resolves native-vs-classic once per family: a metric name
// carries exactly one OTLP type, so a per-Metric choice would let the first
// child decide and the batcher's type guard drop the others. Native wins, as in
// Prometheus.
func familyIsNative(mf *dto.MetricFamily) bool {
	for _, m := range mf.GetMetric() {
		if isNative(m.GetHistogram()) {
			return true
		}
	}
	return false
}

// isNHCB reports whether a histogram carries custom-bucket native data: schema
// -53, with bounds in custom_values, a field client_model v0.6.2 does not
// generate. Such a message is refused. One that also has classic bucket rows is
// not NHCB here, because those bounds are readable.
func isNHCB(h *dto.Histogram) bool {
	if h == nil || h.GetSchema() != -53 || len(h.GetBucket()) > 0 {
		return false
	}
	return len(h.GetPositiveSpan()) > 0 || len(h.GetNegativeSpan()) > 0
}

// isNative reports whether a histogram carries native exponential data.
//
// It tests VALUES, not field presence, as Prometheus's isNativeHistogram does: an
// exporter may materialise zero-valued native fields on a classic histogram, and
// an empty native one declares itself with a zero-length span.
//
// h is nil when a Metric omits its histogram submessage, so raw field reads here
// would let a scraped target crash the process.
func isNative(h *dto.Histogram) bool {
	if h == nil {
		return false
	}
	if h.GetSchema() == -53 {
		return false
	}
	return len(h.GetPositiveSpan()) > 0 || len(h.GetNegativeSpan()) > 0 ||
		h.GetZeroThreshold() > 0 || h.GetZeroCount() > 0
}

// sampleCount, bucketCount and zeroBucketCount read a histogram's observation
// counts. A *_float field overrides its integer counterpart when > 0. Every count
// read must go through these, or a float histogram reads as all zeros.
func sampleCount(h *dto.Histogram) float64 {
	if f := h.GetSampleCountFloat(); f > 0 {
		return f
	}
	return float64(h.GetSampleCount())
}

func bucketCount(b *dto.Bucket) float64 {
	if f := b.GetCumulativeCountFloat(); f > 0 {
		return f
	}
	return float64(b.GetCumulativeCount())
}

func zeroBucketCount(h *dto.Histogram) float64 {
	if f := h.GetZeroCountFloat(); f > 0 {
		return f
	}
	return float64(h.GetZeroCount())
}

// bucketPopulation is the number of observations a native histogram's buckets
// carry; false when it overflows uint64, which no valid point can express.
func bucketPopulation(zero uint64, pos, neg []uint64) (uint64, bool) {
	total := zero
	for _, counts := range [2][]uint64{pos, neg} {
		for _, v := range counts {
			sum := total + v
			if sum < total {
				return 0, false
			}
			total = sum
		}
	}
	return total, true
}

// addNativeHistogram appends one exponential histogram point to the batcher;
// false means undecodable, or a value no valid OTLP point can carry.
func (ss *scrapeSession) addNativeHistogram(name string, meta metricMeta, labels []Label, h *dto.Histogram, ts int64) bool {
	eb, ok := ss.cb.(expSink)
	if !ok {
		return false
	}
	// Stamped verbatim onto the OTLP point. Prometheus defines exponential
	// schemas only in [-4, 8]. An out-of-range value makes an invalid point
	// that a strict backend rejects with its whole batch, so it is refused;
	// clamping would hide the producer's bug.
	if sch := h.GetSchema(); sch < -4 || sch > 8 {
		return false
	}
	if zt := h.GetZeroThreshold(); math.IsNaN(zt) || math.IsInf(zt, 0) || zt < 0 {
		return false
	}
	pos, posOff, ok := decodeSpans(h.GetPositiveSpan(), h.GetPositiveDelta(), h.GetPositiveCount())
	if !ok {
		return false
	}
	neg, negOff, ok := decodeSpans(h.GetNegativeSpan(), h.GetNegativeDelta(), h.GetNegativeCount())
	if !ok {
		return false
	}
	count, ok := countOf(sampleCount(h))
	if !ok {
		return false
	}
	zero, ok := countOf(zeroBucketCount(h))
	if !ok {
		return false
	}
	// OTLP requires count == zero_count + sum of buckets, but float counts are
	// each rounded on their own, so the buckets can exceed the count. Only ever
	// raise count: a NaN observation legitimately counts without entering a
	// bucket, so count > bucket sum is the target's truth.
	population, ok := bucketPopulation(zero, pos, neg)
	if !ok {
		return false
	}
	count = max(count, population)
	var exemplars []Exemplar
	if ss.s.cfg.Exemplars {
		var scratch Exemplar
		for _, pe := range h.GetExemplars() {
			if len(exemplars) >= maxExemplarsPerPoint {
				break
			}
			if e := ss.protoExemplar(pe, &scratch); e != nil {
				exemplars = append(exemplars, copyExemplar(*e))
			}
		}
	}
	eb.addExponential(name, expPoint{
		labels:    labels,
		meta:      meta,
		exemplars: exemplars,
		ts:        ts,
		schema:    h.GetSchema(),
		zeroCount: zero,
		zeroTh:    h.GetZeroThreshold(),
		count:     count,
		sum:       h.GetSampleSum(),
		hasSum:    h.SampleSum != nil,
		pos:       pos, posOffset: posOff,
		neg: neg, negOffset: negOff,
	})
	return true
}

// decodeSpans expands Prometheus span bucket encoding into the dense absolute
// counts OTLP wants. Prometheus bucket i covers (base^(i-1), base^i] and OTLP
// index j covers (base^(offset+j), base^(offset+j+1)], so the OTLP offset is the
// first Prometheus index minus one.
//
// An integer histogram delta-encodes its counts, a float one carries them
// absolutely. The running index is int64 because the target chooses the offsets
// and lengths; one leaving int32 range is refused, never wrapped.
func decodeSpans(spans []*dto.BucketSpan, deltas []int64, absolute []float64) (counts []uint64, offset int32, ok bool) {
	if len(spans) == 0 {
		return nil, 0, true
	}
	// Deltas win when a message carries both.
	floats := len(deltas) == 0 && len(absolute) > 0
	var idx, start int64
	first := true
	var cur int64
	di := 0
	for _, sp := range spans {
		idx += int64(sp.GetOffset())
		if idx < math.MinInt32 || idx > math.MaxInt32 {
			return nil, 0, false
		}
		if first {
			start = idx
			first = false
		} else {
			gap := idx - start - int64(len(counts))
			if gap < 0 || int64(len(counts))+gap > maxExpBuckets {
				return nil, 0, false
			}
			counts = append(counts, make([]uint64, gap)...)
		}
		for i := uint32(0); i < sp.GetLength(); i++ {
			var v uint64
			if floats {
				if di >= len(absolute) {
					return nil, 0, false
				}
				var vok bool
				if v, vok = countOf(absolute[di]); !vok {
					return nil, 0, false
				}
			} else {
				if di >= len(deltas) {
					return nil, 0, false
				}
				cur += deltas[di]
				if cur < 0 {
					return nil, 0, false
				}
				v = uint64(cur)
			}
			di++
			if len(counts) >= maxExpBuckets {
				return nil, 0, false
			}
			counts = append(counts, v)
		}
		// The next span's offset is relative to the index AFTER this span.
		idx += int64(sp.GetLength())
		if idx < math.MinInt32 || idx > math.MaxInt32 {
			return nil, 0, false
		}
	}
	if start-1 < math.MinInt32 {
		return nil, 0, false
	}
	return counts, int32(start - 1), true
}

// protoLabels converts a metric's label pairs; ok is false for a set
// appendProtoLabels refuses.
func protoLabels(m *dto.Metric) ([]Label, bool) {
	lps := m.GetLabel()
	if len(lps) == 0 {
		return nil, true
	}
	out, ok := appendProtoLabels(nil, lps)
	if !ok {
		return nil, false
	}
	return out, true
}

// appendProtoLabels appends wire label pairs to dst. It refuses the set whole (ok
// false, dst at its original length) in four cases, as the text front does:
//   - an empty name, which would become an empty OTLP attribute key;
//   - invalid UTF-8 in a name or value, for which a strict receiver refuses the export;
//   - a repeated name: labelValue reads the first match but PutStr ships the last,
//     so filters would judge a value the export does not carry, and a repeated
//     `le` would collapse every bucket;
//   - more than maxLabelsPerSample pairs, because the duplicate scan is O(n²) and
//     uninterruptible. This bounds one set; protoFamily's context checks bound
//     the message.
func appendProtoLabels(dst []Label, lps []*dto.LabelPair) ([]Label, bool) {
	if len(lps) > maxLabelsPerSample {
		return dst, false
	}
	base := len(dst)
	dst = slices.Grow(dst, len(lps))
	for _, lp := range lps {
		name, value := lp.GetName(), lp.GetValue()
		if name == "" || !utf8.ValidString(name) || !utf8.ValidString(value) || hasLabel(dst[base:], name) {
			return dst[:base], false
		}
		dst = append(dst, Label{Name: name, Value: value})
	}
	return dst, true
}

// withComponent builds a component row's label set into dst: the metric's labels
// plus a trailing slot named component, whose value the caller sets per row. ok
// is false when the metric will emit rows and already carries that name: a
// duplicate appendProtoLabels cannot see, which would collapse the bucket rows.
func withComponent(dst, labels []Label, component string, rows int) ([]Label, bool) {
	if rows > 0 && hasLabel(labels, component) {
		return dst, false
	}
	dst = append(dst[:0], labels...)
	return append(dst, Label{Name: component}), true
}

// protoMsg is a MetricFamily submessage kind, for the pre-decode size walk.
type protoMsg uint8

const (
	pmScalar    protoMsg = iota // a string, a packed scalar list or unknown bytes: no submessage
	pmLeaf                      // LabelPair, Gauge, Untyped, Quantile, BucketSpan, Timestamp: scalar fields only
	pmFamily                    // MetricFamily
	pmMetric                    // Metric
	pmCounter                   // Counter
	pmSummary                   // Summary
	pmHistogram                 // Histogram
	pmBucket                    // Bucket
	pmExemplar                  // Exemplar
)

// protoChild names the submessage kind a length-delimited field of parent decodes
// into, with field numbers from client_model's metrics.pb.go. The schema is not
// recursive, so the walk is at most five levels deep.
func protoChild(parent protoMsg, field protowire.Number) protoMsg {
	switch parent {
	case pmFamily:
		if field == 4 { // metric
			return pmMetric
		}
	case pmMetric:
		switch field {
		case 1, 2, 5: // label, gauge, untyped
			return pmLeaf
		case 3:
			return pmCounter
		case 4:
			return pmSummary
		case 7:
			return pmHistogram
		}
	case pmCounter:
		switch field {
		case 2:
			return pmExemplar
		case 3: // created_timestamp
			return pmLeaf
		}
	case pmSummary:
		if field == 3 || field == 4 { // quantile, created_timestamp
			return pmLeaf
		}
	case pmHistogram:
		switch field {
		case 3:
			return pmBucket
		case 9, 12, 15: // negative_span, positive_span, created_timestamp
			return pmLeaf
		case 16: // exemplars
			return pmExemplar
		}
	case pmBucket:
		if field == 3 {
			return pmExemplar
		}
	case pmExemplar:
		if field == 1 || field == 3 { // label, timestamp
			return pmLeaf
		}
	}
	return pmScalar
}

// protoDecodedSize estimates from the wire the heap proto.Unmarshal would build
// for one MetricFamily, stopping once it passes limit. Allocation-free. Malformed
// wire just ends the walk: the decode fails on it.
func protoDecodedSize(b []byte, limit int) int {
	w := protoSizeWalk{limit: limit}
	w.walk(b, pmFamily)
	return w.n
}

type protoSizeWalk struct{ n, limit int }

func (w *protoSizeWalk) walk(b []byte, kind protoMsg) bool {
	for len(b) > 0 {
		if w.n > w.limit {
			return false
		}
		num, typ, tl := protowire.ConsumeTag(b)
		if tl < 0 {
			return false
		}
		b = b[tl:]
		// negative_delta, positive_delta: sint64 lists, packed or not.
		deltas := kind == pmHistogram && (num == 10 || num == 13)
		if typ != protowire.BytesType {
			if deltas && typ == protowire.VarintType {
				w.n += protoDeltaBytes
			}
			vl := protowire.ConsumeFieldValue(num, typ, b)
			if vl < 0 {
				return false
			}
			b = b[vl:]
			continue
		}
		v, vl := protowire.ConsumeBytes(b)
		if vl < 0 {
			return false
		}
		b = b[vl:]
		switch child := protoChild(kind, num); child {
		case pmScalar:
			if deltas {
				w.n += protoDeltaBytes * varintCount(v)
			}
		case pmLeaf:
			w.n += protoSubmessageBytes
		default:
			w.n += protoSubmessageBytes
			if !w.walk(v, child) {
				return false
			}
		}
	}
	return true
}

// varintCount counts a packed run's varints: each ends in the only byte with the
// continuation bit clear.
func varintCount(b []byte) int {
	n := 0
	for _, c := range b {
		if c < 0x80 {
			n++
		}
	}
	return n
}

// floatStrings renders bucket bounds and quantiles once per distinct value, since
// every Metric of a family repeats them.
type floatStrings struct {
	buf  []byte
	memo map[float64]string
}

func (f *floatStrings) get(v float64) string {
	if s, ok := f.memo[v]; ok {
		return s
	}
	f.buf = strconv.AppendFloat(f.buf[:0], v, 'g', -1, 64)
	s := string(f.buf)
	if f.memo == nil {
		f.memo = make(map[float64]string, 16)
	}
	// Bounded because NaN never equals itself: each one inserts an entry.
	if len(f.memo) < maxInternedValues {
		f.memo[v] = s
	}
	return s
}
