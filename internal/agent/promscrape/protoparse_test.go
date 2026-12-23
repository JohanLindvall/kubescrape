// SPDX-License-Identifier: MIT

package promscrape

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func protoBody(t testing.TB, families ...*dto.MetricFamily) []byte {
	t.Helper()
	var out []byte
	var lenBuf [binary.MaxVarintLen64]byte
	for _, mf := range families {
		b, err := proto.Marshal(mf)
		if err != nil {
			t.Fatal(err)
		}
		n := binary.PutUvarint(lenBuf[:], uint64(len(b)))
		out = append(out, lenBuf[:n]...)
		out = append(out, b...)
	}
	return out
}

// A native histogram converts to an OTLP exponential histogram: scale = schema, zero bucket
// carried, span/delta buckets decoded to dense counts with the right offset. Classic
// families in the same exposition convert as usual.
func TestNativeHistogramScrape(t *testing.T) {
	nh := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{{Name: new("svc"), Value: new("a")}},
			Histogram: &dto.Histogram{
				SampleCount:   new(uint64(10)),
				SampleSum:     new(3.5),
				Schema:        new(int32(3)),
				ZeroThreshold: new(1e-9),
				ZeroCount:     new(uint64(2)),
				// Buckets at indexes 1,2 then a gap of 2, then 5: counts 3,2,1.
				PositiveSpan: []*dto.BucketSpan{
					{Offset: new(int32(1)), Length: new(uint32(2))},
					{Offset: new(int32(2)), Length: new(uint32(1))},
				},
				PositiveDelta: []int64{3, -1, -1},
			},
		}},
	}
	classic := &dto.MetricFamily{
		Name:   new("http_requests_total"),
		Type:   dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(7.0)}}},
	}
	body := protoBody(t, nh, classic)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if acc := r.Header.Get("Accept"); acc == "" || acc[:20] != "application/vnd.goog" {
			t.Errorf("Accept = %q", acc)
		}
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)

	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true,
		Targets:          staticTargets{testTarget(srv.URL)},
		Exporter:         exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())

	var expHist pmetric.Metric
	var counter pmetric.Metric
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			ms := rms.At(i).ScopeMetrics().At(0).Metrics()
			for j := 0; j < ms.Len(); j++ {
				switch ms.At(j).Name() {
				case "rpc_latency_seconds":
					expHist = ms.At(j)
				case "http_requests_total":
					counter = ms.At(j)
				}
			}
		}
	}
	if expHist.Type() != pmetric.MetricTypeExponentialHistogram {
		t.Fatalf("native histogram type = %v", expHist.Type())
	}
	dp := expHist.ExponentialHistogram().DataPoints().At(0)
	if dp.Scale() != 3 || dp.ZeroCount() != 2 || dp.Count() != 10 || dp.Sum() != 3.5 {
		t.Fatalf("dp: scale=%d zero=%d count=%d sum=%v", dp.Scale(), dp.ZeroCount(), dp.Count(), dp.Sum())
	}
	// Spans: indexes 1,2 (counts 3,2), gap 2 (zeros), index 5 (count 1).
	// OTLP offset = first index - 1 = 0.
	if dp.Positive().Offset() != 0 {
		t.Fatalf("offset = %d", dp.Positive().Offset())
	}
	want := []uint64{3, 2, 0, 0, 1}
	got := dp.Positive().BucketCounts().AsRaw()
	if len(got) != len(want) {
		t.Fatalf("buckets = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("buckets = %v, want %v", got, want)
		}
	}
	if v, _ := dp.Attributes().Get("svc"); v.Str() != "a" {
		t.Fatal("labels lost")
	}
	if counter.Type() != pmetric.MetricTypeSum || counter.Sum().DataPoints().At(0).DoubleValue() != 7 {
		t.Fatalf("classic counter in the same exposition: %v", counter.Type())
	}
}

// The protobuf path must carry exemplars as the OpenMetrics text path does, under the SAME
// -scrape-exemplars gate: -scrape-native-histograms makes targets answer protobuf, so the
// two flags would otherwise exclude each other. HELP/UNIT ride along.
func TestProtoExemplarsAndDescriptions(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const spanID = "00f067aa0ba902b7"
	exTime := time.Unix(1700000000, 0).UTC()
	counter := &dto.MetricFamily{
		Name: new("http_requests_total"), Help: new("Total requests."), Unit: new("requests"),
		Type: dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{
			Counter: &dto.Counter{Value: new(7.0), Exemplar: &dto.Exemplar{
				Label: []*dto.LabelPair{
					{Name: new("trace_id"), Value: new(traceID)},
					{Name: new("span_id"), Value: new(spanID)},
					{Name: new("shard"), Value: new("b")},
				},
				Value:     new(1.0),
				Timestamp: timestamppb.New(exTime),
			}},
		}},
	}
	hist := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"), Help: new("RPC latency."), Unit: new("seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(3)), SampleSum: new(0.6),
				Bucket: []*dto.Bucket{
					{UpperBound: new(0.5), CumulativeCount: new(uint64(2)), Exemplar: &dto.Exemplar{
						Label: []*dto.LabelPair{{Name: new("trace_id"), Value: new(traceID)}},
						Value: new(0.3),
					}},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(3))},
				},
			},
		}},
	}
	body := protoBody(t, counter, hist)

	run := func(t *testing.T, exemplars bool) map[string]pmetric.Metric {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
			_, _ = w.Write(body)
		}))
		t.Cleanup(srv.Close)
		exp := &captureExporter{}
		s := New(Config{
			Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
			NativeHistograms: true, Exemplars: exemplars,
			Targets:  staticTargets{testTarget(srv.URL)},
			Exporter: exp, StartTime: time.Now(),
		})
		s.cycle(context.Background())
		out := map[string]pmetric.Metric{}
		for _, md := range exp.batches {
			rms := md.ResourceMetrics()
			for i := 0; i < rms.Len(); i++ {
				ms := rms.At(i).ScopeMetrics().At(0).Metrics()
				for j := 0; j < ms.Len(); j++ {
					out[ms.At(j).Name()] = ms.At(j)
				}
			}
		}
		return out
	}

	got := run(t, true)
	c, ok := got["http_requests_total"]
	if !ok {
		t.Fatalf("counter missing: %v", got)
	}
	if c.Description() != "Total requests." || c.Unit() != "requests" {
		t.Errorf("counter description/unit = %q/%q", c.Description(), c.Unit())
	}
	cex := c.Sum().DataPoints().At(0).Exemplars()
	if cex.Len() != 1 {
		t.Fatalf("counter exemplars = %d, want 1", cex.Len())
	}
	e := cex.At(0)
	if e.TraceID().String() != traceID || e.SpanID().String() != spanID {
		t.Errorf("exemplar ids = %s/%s, want %s/%s", e.TraceID(), e.SpanID(), traceID, spanID)
	}
	if e.DoubleValue() != 1 {
		t.Errorf("exemplar value = %v, want 1", e.DoubleValue())
	}
	if e.Timestamp().AsTime().UTC() != exTime {
		t.Errorf("exemplar timestamp = %v, want %v", e.Timestamp().AsTime().UTC(), exTime)
	}
	if v, ok := e.FilteredAttributes().Get("shard"); !ok || v.Str() != "b" {
		t.Errorf("exemplar labels beyond trace/span must become filtered attributes: %v", e.FilteredAttributes().AsRaw())
	}

	h, ok := got["rpc_latency_seconds"]
	if !ok {
		t.Fatalf("histogram missing: %v", got)
	}
	if h.Description() != "RPC latency." || h.Unit() != "seconds" {
		t.Errorf("histogram description/unit = %q/%q", h.Description(), h.Unit())
	}
	hex := h.Histogram().DataPoints().At(0).Exemplars()
	if hex.Len() != 1 {
		t.Fatalf("histogram bucket exemplars = %d, want 1", hex.Len())
	}
	if hex.At(0).DoubleValue() != 0.3 || hex.At(0).TraceID().String() != traceID {
		t.Errorf("bucket exemplar = %v/%s", hex.At(0).DoubleValue(), hex.At(0).TraceID())
	}
	// A bucket exemplar with no timestamp falls back to the scrape time.
	if hex.At(0).Timestamp() == 0 {
		t.Error("timestamp-less exemplar must fall back to the scrape time")
	}

	// With -scrape-exemplars off, nothing is attached.
	off := run(t, false)
	if n := off["http_requests_total"].Sum().DataPoints().At(0).Exemplars().Len(); n != 0 {
		t.Errorf("counter exemplars with the flag off = %d", n)
	}
	if n := off["rpc_latency_seconds"].Histogram().DataPoints().At(0).Exemplars().Len(); n != 0 {
		t.Errorf("histogram exemplars with the flag off = %d", n)
	}
}

// A native histogram's exemplars live on the Histogram message rather than on
// buckets; the exponential point must carry them too.
func TestProtoNativeHistogramExemplars(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	nh := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"), Help: new("RPC latency."), Unit: new("seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(4)), SampleSum: new(1.5),
				Schema: new(int32(2)), ZeroThreshold: new(1e-9), ZeroCount: new(uint64(1)),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
				PositiveDelta: []int64{3},
				Exemplars: []*dto.Exemplar{{
					Label: []*dto.LabelPair{{Name: new("trace_id"), Value: new(traceID)}},
					Value: new(0.25),
				}},
			},
		}},
	}
	body := protoBody(t, nh)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, Exemplars: true,
		Targets:  staticTargets{testTarget(srv.URL)},
		Exporter: exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())

	m := exp.batches[0].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
	if m.Type() != pmetric.MetricTypeExponentialHistogram {
		t.Fatalf("type = %v", m.Type())
	}
	if m.Description() != "RPC latency." || m.Unit() != "seconds" {
		t.Errorf("description/unit = %q/%q", m.Description(), m.Unit())
	}
	ex := m.ExponentialHistogram().DataPoints().At(0).Exemplars()
	if ex.Len() != 1 || ex.At(0).TraceID().String() != traceID || ex.At(0).DoubleValue() != 0.25 {
		t.Fatalf("native histogram exemplars = %d", ex.Len())
	}
}

// Span decoding rejects hostile shapes instead of allocating unbounded buckets or wrapping
// counts.
func TestDecodeSpansGuards(t *testing.T) {
	// Gap past the cap.
	_, _, ok := decodeSpans([]*dto.BucketSpan{
		{Offset: new(int32(0)), Length: new(uint32(1))},
		{Offset: new(int32(100000)), Length: new(uint32(1))},
	}, []int64{1, 0}, nil)
	if ok {
		t.Fatal("unbounded gap accepted")
	}
	// Negative running count.
	_, _, ok = decodeSpans([]*dto.BucketSpan{{Offset: new(int32(0)), Length: new(uint32(2))}}, []int64{1, -5}, nil)
	if ok {
		t.Fatal("negative count accepted")
	}
	// Missing deltas.
	_, _, ok = decodeSpans([]*dto.BucketSpan{{Offset: new(int32(0)), Length: new(uint32(3))}}, []int64{1}, nil)
	if ok {
		t.Fatal("missing deltas accepted")
	}
}

// Span offsets and lengths are the TARGET's, and in int32 arithmetic a running index can
// wrap back into a legal-looking gap. Leaving int32 range must be rejected, or the point
// ships with buckets at an impossible index.
func TestDecodeSpansRejectsIndexOverflow(t *testing.T) {
	if _, _, ok := decodeSpans([]*dto.BucketSpan{
		{Offset: new(int32(math.MaxInt32)), Length: new(uint32(1))},
		{Offset: new(int32(2)), Length: new(uint32(1))},
	}, []int64{1, 1}, nil); ok {
		t.Fatal("span index past MaxInt32 accepted: the gap guard was bypassed by the wrap")
	}
	// The OTLP offset is the first index MINUS ONE, which underflows on its own.
	if _, _, ok := decodeSpans([]*dto.BucketSpan{
		{Offset: new(int32(math.MinInt32)), Length: new(uint32(1))},
	}, []int64{1}, nil); ok {
		t.Fatal("span index at MinInt32 accepted: offset-1 underflows to a positive index")
	}
}

// A FLOAT native histogram (spans plus absolute positive_count, no deltas) is well formed
// and must convert, not be dropped as malformed.
func TestFloatNativeHistogramConverts(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCountFloat: new(9.0),
				SampleSum:        new(2.25),
				Schema:           new(int32(2)),
				ZeroThreshold:    new(1e-9),
				ZeroCountFloat:   new(2.0),
				PositiveSpan:     []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(3))}},
				PositiveCount:    []float64{4, 2, 1}, // absolute, not deltas
			},
		}},
	}
	got := scrapeProtoFamilies(t, fam)
	m, ok := got["rpc_latency_seconds"]
	if !ok {
		t.Fatalf("the family was dropped whole; exported %v", slices.Sorted(maps.Keys(got)))
	}
	if m.Type() != pmetric.MetricTypeExponentialHistogram {
		t.Fatalf("float native histogram type = %v", m.Type())
	}
	dp := m.ExponentialHistogram().DataPoints().At(0)
	if dp.Count() != 9 || dp.Sum() != 2.25 || dp.ZeroCount() != 2 || dp.Scale() != 2 {
		t.Fatalf("dp: count=%d sum=%v zero=%d scale=%d", dp.Count(), dp.Sum(), dp.ZeroCount(), dp.Scale())
	}
	if got, want := dp.Positive().BucketCounts().AsRaw(), []uint64{4, 2, 1}; !slices.Equal(got, want) {
		t.Fatalf("buckets = %v, want %v (absolute float counts, not delta-decoded)", got, want)
	}
	if dp.Positive().Offset() != 0 {
		t.Fatalf("offset = %d, want the first index minus one", dp.Positive().Offset())
	}
}

// An exporter that materialises default fields sends a CLASSIC histogram whose
// schema/zero_threshold/zero_count are present and zero. Native detection must therefore be
// on the VALUES, as Prometheus does it, or the point loses all its buckets.
func TestClassicHistogramWithZeroValuedNativeFields(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount:   new(uint64(4)),
				SampleSum:     new(1.5),
				Schema:        new(int32(0)),
				ZeroThreshold: new(0.0),
				ZeroCount:     new(uint64(0)),
				Bucket: []*dto.Bucket{
					{UpperBound: new(0.5), CumulativeCount: new(uint64(3))},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(4))},
				},
			},
		}},
	}
	got := scrapeProtoFamilies(t, fam)
	m, ok := got["rpc_latency_seconds"]
	if !ok {
		t.Fatalf("the family was not exported at all; got %v", slices.Sorted(maps.Keys(got)))
	}
	if m.Type() != pmetric.MetricTypeHistogram {
		t.Fatalf("type = %v, want a classic histogram: zero-VALUED native fields are not native data", m.Type())
	}
	dp := m.Histogram().DataPoints().At(0)
	if got, want := dp.BucketCounts().AsRaw(), []uint64{3, 1}; !slices.Equal(got, want) {
		t.Fatalf("buckets = %v, want %v", got, want)
	}
	if dp.Count() != 4 || dp.Sum() != 1.5 {
		t.Fatalf("dp: count=%d sum=%v", dp.Count(), dp.Sum())
	}
}

// A native histogram with no observations declares itself with a zero-length no-op span,
// which the value-based detection must still find.
func TestNoOpSpanIsStillNative(t *testing.T) {
	h := &dto.Histogram{
		SampleCount:  new(uint64(0)),
		Schema:       new(int32(3)),
		PositiveSpan: []*dto.BucketSpan{{Offset: new(int32(0)), Length: new(uint32(0))}},
	}
	if !isNative(h) {
		t.Fatal("a no-op span must mark a histogram native")
	}
}

// GAUGE_HISTOGRAM buckets are a CURRENT snapshot and may decrease, so a cumulative
// monotonic histogram would misdeclare their temporality. Both fronts ship gauges.
func TestGaugeHistogramConvertsToGauges(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("cache_entries"),
		Type: dto.MetricType_GAUGE_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(4)),
				SampleSum:   new(1.5),
				Bucket: []*dto.Bucket{
					{UpperBound: new(0.5), CumulativeCount: new(uint64(3))},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(4))},
				},
			},
		}},
	}
	got := scrapeProtoFamilies(t, fam)
	if m, ok := got["cache_entries"]; ok {
		t.Fatalf("gauge histogram exported as %v: OTLP has no gauge-histogram shape", m.Type())
	}
	for _, name := range []string{"cache_entries_bucket", "cache_entries_gsum", "cache_entries_gcount"} {
		m, ok := got[name]
		if !ok {
			t.Fatalf("%s missing; got %v", name, slices.Sorted(maps.Keys(got)))
		}
		if m.Type() != pmetric.MetricTypeGauge {
			t.Fatalf("%s type = %v, want a gauge", name, m.Type())
		}
	}
	if v := got["cache_entries_gcount"].Gauge().DataPoints().At(0).DoubleValue(); v != 4 {
		t.Fatalf("_gcount = %v, want 4", v)
	}
	if got["cache_entries_bucket"].Gauge().DataPoints().Len() != 2 {
		t.Fatal("bucket rows lost")
	}
}

// scrapeProtoFamilies runs one protobuf exposition through a real scrape and
// returns the exported metrics by name.
func scrapeProtoFamilies(t *testing.T, families ...*dto.MetricFamily) map[string]pmetric.Metric {
	t.Helper()
	body := protoBody(t, families...)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)

	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true,
		Targets:          staticTargets{testTarget(srv.URL)},
		Exporter:         exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())

	out := map[string]pmetric.Metric{}
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := range rms.Len() {
			ms := rms.At(i).ScopeMetrics().At(0).Metrics()
			for j := range ms.Len() {
				out[ms.At(j).Name()] = ms.At(j)
			}
		}
	}
	return out
}

// Each classic sample is counted ONCE: emit counts it, so the family must not. A double
// count inflates scrape_samples_scraped and halves MaxSamples.
func TestProtoClassicSampleCountAccurate(t *testing.T) {
	c := &dto.Counter{Value: new(1.0)}
	g1 := &dto.Gauge{Value: new(2.0)}
	g2 := &dto.Gauge{Value: new(3.0)}
	fams := []*dto.MetricFamily{
		{Name: new("reqs_total"), Type: dto.MetricType_COUNTER.Enum(), Metric: []*dto.Metric{{Counter: c}}},
		{Name: new("temp"), Type: dto.MetricType_GAUGE.Enum(), Metric: []*dto.Metric{{Gauge: g1}, {Gauge: g2}}},
	}
	body := protoBody(t, fams...)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	exp := &captureExporter{}
	s := New(Config{Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, Targets: staticTargets{testTarget(srv.URL)}, Exporter: exp, StartTime: time.Now()})

	// 1 counter + 2 gauges.
	got, err := s.scrapeProto(context.Background(), strings.NewReader(string(body)), newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now()), nil, "t", "t")
	if err != nil {
		t.Fatal(err)
	}
	if got != 3 {
		t.Fatalf("proto sample count = %d, want 3 (double-counted?)", got)
	}
}

// A HISTOGRAM family whose Metric omits the histogram submessage yields nil from
// GetHistogram(). Any target can send this, and nothing in the agent recovers a panic, so
// reading the nil's fields would crash-loop the node's DaemonSet pod.
//
// The family must degrade to the classic path (_sum 0, _count 0, no buckets) and the rest
// of the exposition must still convert.
func TestProtoHistogramWithNoHistogramSubmessage(t *testing.T) {
	for _, mt := range []dto.MetricType{dto.MetricType_HISTOGRAM, dto.MetricType_GAUGE_HISTOGRAM} {
		t.Run(mt.String(), func(t *testing.T) {
			bad := &dto.MetricFamily{
				Name:   new("broken_histogram_seconds"),
				Type:   mt.Enum(),
				Metric: []*dto.Metric{{Label: []*dto.LabelPair{{Name: new("a"), Value: new("b")}}}}, // no Histogram
			}
			// A well-formed family after it, which must still be parsed.
			good := &dto.MetricFamily{
				Name:   new("http_requests_total"),
				Type:   dto.MetricType_COUNTER.Enum(),
				Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(7.0)}}},
			}
			body := protoBody(t, bad, good)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited")
				_, _ = w.Write(body)
			}))
			t.Cleanup(srv.Close)

			exp := &captureExporter{}
			s := New(Config{
				Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
				NativeHistograms: true,
				Targets:          staticTargets{testTarget(srv.URL)},
				Exporter:         exp, StartTime: time.Now(),
			})
			s.cycle(context.Background()) // must not panic

			var sawCounter bool
			for _, md := range exp.batches {
				rms := md.ResourceMetrics()
				for i := range rms.Len() {
					ms := rms.At(i).ScopeMetrics().At(0).Metrics()
					for j := range ms.Len() {
						if ms.At(j).Name() == "http_requests_total" {
							sawCounter = true
						}
					}
				}
			}
			if !sawCounter {
				t.Error("the family after the malformed one was not converted: the exposition aborted")
			}
		})
	}
}

// conv.finish() emits through the converter's own exportIfFull hook and can ship the whole
// chunk itself. The flush after it must then not export an EMPTY payload: a wasted RPC, and
// a wasted durable record with -buffer-dir.
func TestProtoFlushDoesNotExportEmptyChunks(t *testing.T) {
	classic := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(4)), SampleSum: new(1.5),
				Bucket: []*dto.Bucket{
					{UpperBound: new(0.5), CumulativeCount: new(uint64(3))},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(4))},
				},
			},
		}},
	}
	native := &dto.MetricFamily{
		Name: new("io_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(3)), SampleSum: new(0.9),
				Schema: new(int32(2)), ZeroThreshold: new(1e-9), ZeroCount: new(uint64(1)),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
				PositiveDelta: []int64{2},
			},
		}},
	}
	body := protoBody(t, classic, native)

	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, BatchPoints: 1,
		Targets:  staticTargets{},
		Exporter: exp, StartTime: time.Now(),
	})
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	if _, err := s.scrapeProto(context.Background(), strings.NewReader(string(body)), cb, nil, "t", "t"); err != nil {
		t.Fatal(err)
	}
	if len(exp.batches) == 0 {
		t.Fatal("nothing exported")
	}
	for i, md := range exp.batches {
		if md.DataPointCount() == 0 {
			t.Fatalf("export %d of %d carried no data points", i+1, len(exp.batches))
		}
	}
}

// protoConvert runs one protobuf exposition through the protobuf front and returns the
// exported metrics by name plus the malformed count, which scrapeProtoFamilies does not
// show.
func protoConvert(t *testing.T, families ...*dto.MetricFamily) (map[string]pmetric.Metric, int) {
	t.Helper()
	body := protoBody(t, families...)
	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, Targets: staticTargets{},
		Exporter: exp, StartTime: time.Now(),
	})
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	ss := s.newScrapeSession(context.Background(), cb, pipelineTargets, "t", "t", nil, true)
	malformed, err := ss.parseProtoAndExport(strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	if cb.count() > 0 {
		if err := ss.export(); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]pmetric.Metric{}
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := range rms.Len() {
			ms := rms.At(i).ScopeMetrics().At(0).Metrics()
			for j := range ms.Len() {
				out[ms.At(j).Name()] = ms.At(j)
			}
		}
	}
	return out, malformed
}

// An unset family or label name decodes cleanly in protobuf, but would become an
// empty-named metric or attribute key that downstream translation rejects. Both are refused
// as malformed, like the text front's whole-line reject; well-formed neighbours still
// convert.
func TestProtoRejectsEmptyNames(t *testing.T) {
	nameless := &dto.MetricFamily{ // Name unset entirely
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(1.0)}}},
	}
	badLabel := &dto.MetricFamily{
		Name: new("bad_label_total"),
		Type: dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{
			Label:   []*dto.LabelPair{{Value: new("v")}}, // Name unset
			Counter: &dto.Counter{Value: new(2.0)},
		}},
	}
	good := &dto.MetricFamily{
		Name:   new("good_total"),
		Type:   dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(3.0)}}},
	}
	got, malformed := protoConvert(t, nameless, badLabel, good)
	if _, ok := got[""]; ok {
		t.Error("an empty-named metric was exported")
	}
	if _, ok := got["bad_label_total"]; ok {
		t.Error("a metric with an empty-named label was exported")
	}
	if _, ok := got["good_total"]; !ok {
		t.Errorf("the well-formed family was lost; got %v", slices.Sorted(maps.Keys(got)))
	}
	if malformed != 2 {
		t.Errorf("malformed = %d, want 2 (one per rejected metric)", malformed)
	}
}

// dto's *_float count fields override their integer counterparts, which is how a FLOAT
// histogram carries its counts, classic buckets included. Reading only the integer fields
// exports zeros.
func TestProtoClassicHistogramFloatCounts(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCountFloat: new(6.5),
				SampleSum:        new(1.5),
				Bucket: []*dto.Bucket{
					{UpperBound: new(1.0), CumulativeCount: new(uint64(0)), CumulativeCountFloat: new(2.5)},
					{UpperBound: new(5.0), CumulativeCount: new(uint64(0)), CumulativeCountFloat: new(6.5)},
				},
			},
		}},
	}
	got, malformed := protoConvert(t, fam)
	m, ok := got["rpc_latency_seconds"]
	if !ok {
		t.Fatalf("family missing; got %v", slices.Sorted(maps.Keys(got)))
	}
	if malformed != 0 {
		t.Fatalf("malformed = %d, want 0", malformed)
	}
	dp := m.Histogram().DataPoints().At(0)
	// 6.5 and 2.5 round to nearest (countOf), as a float NATIVE histogram's counts do.
	if dp.Count() != 7 {
		t.Errorf("count = %d, want 7 (sample_count_float overrides the zero integer field)", dp.Count())
	}
	if b := dp.ExplicitBounds().AsRaw(); !slices.Equal(b, []float64{1, 5}) {
		t.Errorf("bounds = %v, want [1 5]", b)
	}
	if c := dp.BucketCounts().AsRaw(); !slices.Equal(c, []uint64{3, 4, 0}) {
		t.Errorf("bucket counts = %v, want [3 4 0]: cumulative_count_float overrides the zero integer field", c)
	}
}

// One float count becomes one uint64 whichever representation carries it: rounded, and
// accepted up to 2^64.
func TestFloatCountConvertsIdenticallyClassicAndNative(t *testing.T) {
	for _, v := range []float64{2.5, 2.4, 0.5, 1e19} {
		classic := &dto.MetricFamily{
			Name: new("classic_h"),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{
				SampleCountFloat: new(v),
				SampleSum:        new(1.0),
				Bucket:           []*dto.Bucket{{UpperBound: new(1.0), CumulativeCountFloat: new(v)}},
			}}},
		}
		native := &dto.MetricFamily{
			Name: new("native_h"),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{
				SampleCountFloat: new(v),
				SampleSum:        new(1.0),
				Schema:           new(int32(0)),
				ZeroThreshold:    new(1e-9),
				ZeroCountFloat:   new(v),
			}}},
		}
		got, malformed := protoConvert(t, classic, native)
		if malformed != 0 {
			t.Fatalf("count %g: malformed = %d, want 0 — a count a uint64 can hold is a count", v, malformed)
		}
		cm, ok := got["classic_h"]
		nm, ok2 := got["native_h"]
		if !ok || !ok2 {
			t.Fatalf("count %g: a family was dropped; exported %v", v, slices.Sorted(maps.Keys(got)))
		}
		c := cm.Histogram().DataPoints().At(0)
		n := nm.ExponentialHistogram().DataPoints().At(0)
		if c.Count() != n.Count() {
			t.Errorf("count %g: classic exported count=%d, native count=%d", v, c.Count(), n.Count())
		}
		if first := c.BucketCounts().At(0); first != n.ZeroCount() {
			t.Errorf("count %g: classic bucket=%d, native zero bucket=%d", v, first, n.ZeroCount())
		}
	}
}

// The same override on the GAUGE_HISTOGRAM branch, which ships its buckets as gauges.
func TestProtoGaugeHistogramFloatBucketCounts(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("cache_entries"),
		Type: dto.MetricType_GAUGE_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCountFloat: new(6.5),
				SampleSum:        new(1.5),
				Bucket: []*dto.Bucket{
					{UpperBound: new(1.0), CumulativeCount: new(uint64(0)), CumulativeCountFloat: new(2.5)},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(0)), CumulativeCountFloat: new(6.5)},
				},
			},
		}},
	}
	got, _ := protoConvert(t, fam)
	m, ok := got["cache_entries_bucket"]
	if !ok {
		t.Fatalf("bucket rows missing; got %v", slices.Sorted(maps.Keys(got)))
	}
	dps := m.Gauge().DataPoints()
	if dps.Len() != 2 {
		t.Fatalf("bucket rows = %d, want 2", dps.Len())
	}
	for i := range dps.Len() {
		if dps.At(i).DoubleValue() == 0 {
			le, _ := dps.At(i).Attributes().Get("le")
			t.Errorf("bucket le=%v carries 0: the integer field was read, not cumulative_count_float", le.AsString())
		}
	}
	if v := got["cache_entries_gcount"].Gauge().DataPoints().At(0).DoubleValue(); v != 6.5 {
		t.Errorf("_gcount = %v, want 6.5", v)
	}
}

// An NHCB message (schema -53) puts its BOUNDS in custom_values, which this client_model
// does not generate, so it cannot be converted. The classic branch would ship a histogram
// with no bounds, which every histogram_quantile reads as nonsense. The loss must be
// counted, and the rest of the exposition must survive.
func TestProtoNHCBIsRefusedRatherThanShippedBucketless(t *testing.T) {
	nhcb := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(6)), SampleSum: new(1.5),
				Schema:        new(int32(-53)),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(0)), Length: new(uint32(2))}},
				PositiveDelta: []int64{2, 2},
			},
		}},
	}
	after := &dto.MetricFamily{
		Name:   new("http_requests_total"),
		Type:   dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(7.0)}}},
	}
	got, malformed := protoConvert(t, nhcb, after)
	if m, ok := got["rpc_latency_seconds"]; ok {
		dp := m.Histogram().DataPoints().At(0)
		t.Errorf("NHCB shipped as a histogram with bounds %v and counts %v: its bounds are not on the wire",
			dp.ExplicitBounds().AsRaw(), dp.BucketCounts().AsRaw())
	}
	if malformed != 1 {
		t.Errorf("malformed = %d, want 1: the refusal must be counted", malformed)
	}
	if _, ok := got["http_requests_total"]; !ok {
		t.Error("the family after the NHCB one was not converted")
	}
}

// The OTLP TYPE is per metric NAME, so a family whose children mix representations must
// resolve once: native wins, and the losers are counted with a pipeline label. Resolved per
// Metric, the batcher's type guard would drop a child with only the unlabelled collision
// counter moving.
func TestProtoMixedHistogramFamilyResolvesOnceAndCountsTheLoser(t *testing.T) {
	nativeChild := &dto.Metric{
		Label: []*dto.LabelPair{{Name: new("svc"), Value: new("a")}},
		Histogram: &dto.Histogram{
			SampleCount: new(uint64(3)), SampleSum: new(0.9),
			Schema: new(int32(2)), ZeroThreshold: new(1e-9), ZeroCount: new(uint64(1)),
			PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
			PositiveDelta: []int64{2},
		},
	}
	classicChild := &dto.Metric{
		Label: []*dto.LabelPair{{Name: new("svc"), Value: new("b")}},
		Histogram: &dto.Histogram{
			SampleCount: new(uint64(4)), SampleSum: new(1.5),
			Bucket: []*dto.Bucket{
				{UpperBound: new(0.5), CumulativeCount: new(uint64(3))},
				{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(4))},
			},
		},
	}
	for _, tc := range []struct {
		name    string
		metrics []*dto.Metric
	}{
		{"native first", []*dto.Metric{nativeChild, classicChild}},
		{"classic first", []*dto.Metric{classicChild, nativeChild}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fam := &dto.MetricFamily{Name: new("h"), Type: dto.MetricType_HISTOGRAM.Enum(), Metric: tc.metrics}
			beforeMixed := obs.ScrapeHistogramMixed.WithLabelValues(pipelineTargets, "classic").Value()
			beforeCollisions := obs.ScrapeCollisions.Value()

			got, malformed := protoConvert(t, fam)
			m, ok := got["h"]
			if !ok {
				t.Fatalf("family missing; got %v", slices.Sorted(maps.Keys(got)))
			}
			if m.Type() != pmetric.MetricTypeExponentialHistogram {
				t.Fatalf("type = %v, want the native representation to carry the family whatever the child order", m.Type())
			}
			if n := m.ExponentialHistogram().DataPoints().Len(); n != 1 {
				t.Fatalf("exponential points = %d, want 1 (the native child)", n)
			}
			if malformed != 0 {
				t.Errorf("malformed = %d, want 0: a mixed family is not malformed exposition", malformed)
			}
			if got := obs.ScrapeHistogramMixed.WithLabelValues(pipelineTargets, "classic").Value() - beforeMixed; got != 1 {
				t.Errorf("dropped classic representations counted = %v, want 1", got)
			}
			if got := obs.ScrapeCollisions.Value() - beforeCollisions; got != 0 {
				t.Errorf("name collisions = %v, want 0: the drop must be attributed, not left to the type guard", got)
			}
		})
	}
}

// schema and zero_threshold are the TARGET's values and are stamped onto the OTLP point.
// Outside [-4, 8], or with a negative or non-finite zero region, the point is spec-invalid
// and a strict backend rejects the whole BATCH. Such a histogram is refused and counted
// malformed, not clamped, since a silent rewrite hides the producer bug.
func TestNativeHistogramSchemaAndZeroThresholdBounds(t *testing.T) {
	mk := func(schema int32, zeroTh float64) *dto.MetricFamily {
		return &dto.MetricFamily{
			Name: new("rpc_latency_seconds"),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{
				Histogram: &dto.Histogram{
					SampleCount: new(uint64(3)), SampleSum: new(0.9),
					Schema: new(schema), ZeroThreshold: new(zeroTh), ZeroCount: new(uint64(1)),
					PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
					PositiveDelta: []int64{2},
				},
			}},
		}
	}
	after := &dto.MetricFamily{
		Name:   new("http_requests_total"),
		Type:   dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(7.0)}}},
	}
	for _, tc := range []struct {
		name   string
		schema int32
		zeroTh float64
		valid  bool
	}{
		{"schema 1000000", 1000000, 1e-9, false},
		{"schema -100", -100, 1e-9, false},
		{"zero_threshold NaN", 2, math.NaN(), false},
		{"zero_threshold negative", 2, -1e-9, false},
		{"zero_threshold +Inf", 2, math.Inf(1), false},
		{"schema -4 boundary", -4, 1e-9, true},
		{"schema 8 boundary", 8, 1e-9, true},
		{"zero_threshold 0 counts exact zeros", 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, malformed := protoConvert(t, mk(tc.schema, tc.zeroTh), after)
			if _, ok := got["http_requests_total"]; !ok {
				t.Error("the family after this one was not converted: the exposition aborted")
			}
			if tc.valid {
				m, ok := got["rpc_latency_seconds"]
				if !ok {
					t.Fatalf("valid native histogram refused; got %v", slices.Sorted(maps.Keys(got)))
				}
				if m.Type() != pmetric.MetricTypeExponentialHistogram {
					t.Fatalf("type = %v", m.Type())
				}
				dp := m.ExponentialHistogram().DataPoints().At(0)
				if dp.Scale() != tc.schema || dp.ZeroThreshold() != tc.zeroTh {
					t.Errorf("scale=%d zero_threshold=%v, want %d/%v", dp.Scale(), dp.ZeroThreshold(), tc.schema, tc.zeroTh)
				}
				if malformed != 0 {
					t.Errorf("malformed = %d, want 0", malformed)
				}
				return
			}
			if m, ok := got["rpc_latency_seconds"]; ok {
				t.Errorf("spec-invalid native histogram shipped as %v", m.Type())
			}
			if malformed != 1 {
				t.Errorf("malformed = %d, want 1: the refusal must be counted", malformed)
			}
		})
	}
}

// countOf rounds a FLOAT native histogram's sample count, zero count and every bucket
// INDEPENDENTLY, so a consistent message (0.6+0.6+0.6 == 1.8) can yield buckets [1 1 1]
// under count=2. addNativeHistogram must reconcile them: a point whose buckets exceed its
// count is invalid, and a validating collector may reject the whole chunk.
func TestFloatNativeHistogramBucketsNeverExceedTheirCount(t *testing.T) {
	mk := func(name string, sampleCount, zero float64, counts []float64) *dto.MetricFamily {
		return &dto.MetricFamily{
			Name: new(name),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{
				Histogram: &dto.Histogram{
					SampleCountFloat: new(sampleCount),
					SampleSum:        new(3.5),
					Schema:           new(int32(3)),
					ZeroThreshold:    new(1e-9),
					ZeroCountFloat:   new(zero),
					PositiveSpan:     []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(len(counts)))}},
					PositiveCount:    counts,
				},
			}},
		}
	}
	twenty := make([]float64, 20)
	for i := range twenty {
		twenty[i] = 0.6
	}
	cases := []struct {
		name string
		fam  *dto.MetricFamily
		want uint64 // the population the rounded buckets actually carry
	}{
		{"three-half-buckets", mk("h_small", 1.8, 0, []float64{0.6, 0.6, 0.6}), 3},
		{"error-scales-with-buckets", mk("h_wide", 12.0, 0.4, twenty), 20},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, malformed := protoConvert(t, c.fam)
			if malformed != 0 {
				t.Fatalf("a wire-consistent float native histogram was counted malformed: %d", malformed)
			}
			m, ok := got[c.fam.GetName()]
			if !ok {
				t.Fatalf("family dropped; exported %v", slices.Sorted(maps.Keys(got)))
			}
			dp := m.ExponentialHistogram().DataPoints().At(0)
			population := dp.ZeroCount()
			for _, v := range dp.Positive().BucketCounts().AsRaw() {
				population += v
			}
			for _, v := range dp.Negative().BucketCounts().AsRaw() {
				population += v
			}
			if population > dp.Count() {
				t.Fatalf("buckets carry %d observations against count = %d (zero=%d pos=%v): invalid OTLP, and a fabricated overclaim of the target's own numbers",
					population, dp.Count(), dp.ZeroCount(), dp.Positive().BucketCounts().AsRaw())
			}
			if dp.Count() != c.want {
				t.Fatalf("count = %d, want %d (raised to the population its rounded buckets carry, never lowered)", dp.Count(), c.want)
			}
		})
	}
}

// The reconciliation is ONE-DIRECTIONAL: a count LARGER than the buckets is legitimate,
// since a NaN observation increments count without entering any bucket. Clamping count to
// the buckets would delete those observations.
func TestNativeHistogramCountAboveItsBucketsIsPassedThrough(t *testing.T) {
	fam := &dto.MetricFamily{
		Name: new("h_nan_observations"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount:   new(uint64(1000000)),
				Schema:        new(int32(0)),
				ZeroThreshold: new(1e-9),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
				PositiveDelta: []int64{3},
			},
		}},
	}
	got, malformed := protoConvert(t, fam)
	if malformed != 0 {
		t.Fatalf("malformed = %d, want 0", malformed)
	}
	dp := got["h_nan_observations"].ExponentialHistogram().DataPoints().At(0)
	if dp.Count() != 1000000 {
		t.Fatalf("count = %d, want the target's own 1000000 kept", dp.Count())
	}
	if bs := dp.Positive().BucketCounts().AsRaw(); !slices.Equal(bs, []uint64{3}) {
		t.Fatalf("buckets = %v, want the target's own [3] — a symmetric clamp would have rewritten them", bs)
	}
}

// The length prefix is the TARGET's claim, so readDelimited must size its buffer from what
// ARRIVES. Otherwise declaring maxProtoMessageBytes and sending nothing pins the full cap
// per concurrent scrape.
func TestReadDelimitedAllocatesOnlyWhatArrives(t *testing.T) {
	t.Run("nothing arrives", func(t *testing.T) {
		buf, err := readDelimited(strings.NewReader(""), nil, maxProtoMessageBytes)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want io.ErrUnexpectedEOF: the prefix promised bytes that never came", err)
		}
		if cap(buf) > protoPresizeBytes {
			t.Fatalf("cap = %d for a message that sent nothing, want <= %d (the bounded head)", cap(buf), protoPresizeBytes)
		}
	})
	t.Run("a little arrives", func(t *testing.T) {
		const arrived = 100 << 10
		buf, err := readDelimited(bytes.NewReader(make([]byte, arrived)), nil, maxProtoMessageBytes)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
		}
		if len(buf) != arrived {
			t.Fatalf("len = %d, want the %d bytes that arrived", len(buf), arrived)
		}
		if limit := max(protoPresizeBytes, 2*arrived); cap(buf) > limit {
			t.Fatalf("cap = %d after %d bytes arrived, want <= %d: growth must track the bytes, not the claim", cap(buf), arrived, limit)
		}
	})
	t.Run("a whole message is read exactly and reuses the buffer", func(t *testing.T) {
		msg := bytes.Repeat([]byte("0123456789abcdef"), (3*protoPresizeBytes)/16+1)
		buf, err := readDelimited(bytes.NewReader(msg), nil, len(msg))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf, msg) {
			t.Fatal("the message read back differs from the one sent")
		}
		again, err := readDelimited(bytes.NewReader(msg[:10]), buf, 10)
		if err != nil {
			t.Fatal(err)
		}
		if &again[0] != &buf[0] || string(again) != string(msg[:10]) {
			t.Fatal("a buffer already large enough was not reused for the next message")
		}
	})
}

// countingReader counts the bytes the scrape actually pulled from the body.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// An over-cap length prefix is refused on the PREFIX alone. The body is delivered in full
// to separate this from a truncation, which is also reason=body.
func TestProtoOverCapLengthPrefixIsRefused(t *testing.T) {
	s := New(Config{Node: "n1", Interval: time.Hour, Timeout: time.Hour, NativeHistograms: true,
		Targets: staticTargets{}, Exporter: &captureExporter{}, StartTime: time.Now()})
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	body := binary.AppendUvarint(nil, maxProtoMessageBytes+1)
	body = append(body, make([]byte, maxProtoMessageBytes+1)...)
	cr := &countingReader{r: bytes.NewReader(body)}
	_, err := s.scrapeProto(context.Background(), cr, cb, nil, "t", "t")
	if err == nil {
		t.Fatal("an over-cap message was accepted")
	}
	if !strings.Contains(err.Error(), "exceeds the") || !strings.Contains(err.Error(), strconv.Itoa(maxProtoMessageBytes)) {
		t.Fatalf("err = %v, want the over-cap refusal naming the %d-byte cap", err, maxProtoMessageBytes)
	}
	if got := failureReason(err); got != reasonBody {
		t.Fatalf("reason = %q, want %q", got, reasonBody)
	}
	// At most one bufio fill: the declared message was never read.
	if cr.n > 64<<10 {
		t.Fatalf("read %d bytes of a body refused on its prefix, want <= %d (one buffered read)", cr.n, 64<<10)
	}
}

// A native histogram has no `_bucket`/`_sum`/`_count` series, so the pipeline filter and a
// metricRelabelings `__name__` rule see its FAMILY name, as in Prometheus. A component-name
// rule does not reach it; a family-name rule keeps or drops the whole point.
func TestNativeHistogramIsFilteredByItsFamilyName(t *testing.T) {
	native := &dto.MetricFamily{
		Name: new("rpc_latency_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Histogram: &dto.Histogram{
				SampleCount:   new(uint64(4)),
				SampleSum:     new(1.5),
				Schema:        new(int32(3)),
				ZeroThreshold: new(1e-9),
				ZeroCount:     new(uint64(1)),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
				PositiveDelta: []int64{3},
			},
		}},
	}
	neighbour := &dto.MetricFamily{
		Name:   new("http_requests_total"),
		Type:   dto.MetricType_COUNTER.Enum(),
		Metric: []*dto.Metric{{Counter: &dto.Counter{Value: new(7.0)}}},
	}
	body := protoBody(t, native, neighbour)

	components := "rpc_latency_seconds_(bucket|sum|count)"
	for _, tc := range []struct {
		name       string
		filter     []FilterRule
		relabel    []kubemeta.RelabelRule
		wantNative bool
	}{
		{name: "filter on the component names", filter: []FilterRule{{Action: "drop", Metrics: components}}, wantNative: true},
		{name: "filter on the family name", filter: []FilterRule{{Action: "drop", Metrics: "rpc_latency_seconds"}}, wantNative: false},
		{name: "relabel on the component names", relabel: []kubemeta.RelabelRule{{Action: "drop", SourceLabels: []string{"__name__"}, Regex: components}}, wantNative: true},
		{name: "relabel on the family name", relabel: []kubemeta.RelabelRule{{Action: "drop", SourceLabels: []string{"__name__"}, Regex: "rpc_latency_seconds"}}, wantNative: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var filters *MetricFilters
			if tc.filter != nil {
				var err error
				if filters, err = NewMetricFilters(map[string][]FilterRule{"targets": tc.filter}); err != nil {
					t.Fatal(err)
				}
			}
			var relabel *relabelFilter
			if tc.relabel != nil {
				var c relabelCache
				var err error
				if relabel, _, err = c.session(tc.relabel); err != nil {
					t.Fatal(err)
				}
			}
			exp := &captureExporter{}
			s := New(Config{Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second, NativeHistograms: true,
				Filters: filters, Targets: staticTargets{}, Exporter: exp, StartTime: time.Now()})
			cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
			if _, err := s.scrapeProto(context.Background(), bytes.NewReader(body), cb, relabel, "t", "t"); err != nil {
				t.Fatal(err)
			}
			got := map[string]pmetric.Metric{}
			for _, md := range exp.batches {
				rms := md.ResourceMetrics()
				for i := range rms.Len() {
					ms := rms.At(i).ScopeMetrics().At(0).Metrics()
					for j := range ms.Len() {
						got[ms.At(j).Name()] = ms.At(j)
					}
				}
			}
			if _, ok := got["http_requests_total"]; !ok {
				t.Fatalf("the unfiltered neighbour is missing; exported %v", slices.Collect(maps.Keys(got)))
			}
			m, ok := got["rpc_latency_seconds"]
			if ok != tc.wantNative {
				t.Fatalf("native histogram exported = %v, want %v", ok, tc.wantNative)
			}
			if ok {
				if m.Type() != pmetric.MetricTypeExponentialHistogram || m.ExponentialHistogram().DataPoints().At(0).Count() != 4 {
					t.Fatalf("native point was altered: type %v", m.Type())
				}
			}
		})
	}
}
