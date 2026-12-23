// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// An aborted scrape must still export what was converted before the abort —
// every kind here is cumulative, so a partial scrape costs only the missing
// series, while discarding it loses a whole scrape's worth silently. The text
// path already salvaged (TestPartialScrapeExportedOnSampleLimit); the protobuf
// path returned on error without running the converter's finish or exporting
// the pending chunk, so with -scrape-native-histograms enabled every point
// parsed before the abort was thrown away.
func TestProtoPartialScrapeExportedOnSampleLimit(t *testing.T) {
	var fams []*dto.MetricFamily
	for i := range 50 {
		fams = append(fams, &dto.MetricFamily{
			Name: new(fmt.Sprintf("g%d", i)),
			Type: dto.MetricType_GAUGE.Enum(),
			Metric: []*dto.Metric{
				{Gauge: &dto.Gauge{Value: new(float64(i))}},
			},
		})
	}
	body := protoBody(t, fams...)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, MaxSamples: 10, BatchPoints: 10_000,
		Targets:   staticTargets{testTarget(srv.URL)},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	// 10 samples pass the limit check; the 11th aborts. Those 10 must ship.
	if got := exp.points(); got != 10 {
		t.Fatalf("got %d exported points, want the 10 converted before the sample-limit abort", got)
	}
}

// Same contract for a body that dies mid-message: the families already parsed
// must still be exported.
func TestProtoPartialScrapeExportedOnTruncatedBody(t *testing.T) {
	var fams []*dto.MetricFamily
	for i := range 20 {
		fams = append(fams, &dto.MetricFamily{
			Name: new(fmt.Sprintf("g%d", i)),
			Type: dto.MetricType_GAUGE.Enum(),
			Metric: []*dto.Metric{
				{Gauge: &dto.Gauge{Value: new(float64(i))}},
			},
		})
	}
	full := protoBody(t, fams...)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
		// Cut mid-message so the length prefix promises more than is delivered.
		_, _ = w.Write(full[:len(full)-6])
		w.(http.Flusher).Flush()
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, BatchPoints: 10_000,
		Targets:   staticTargets{testTarget(srv.URL)},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	if got := exp.points(); got == 0 {
		t.Fatal("a truncated protobuf body exported nothing; the families parsed before the cut were discarded")
	}
}

func TestSampleLimitBoundsNativeHistograms(t *testing.T) {
	const limit = 10
	var metrics []*dto.Metric
	for i := range 3 * limit {
		metrics = append(metrics, &dto.Metric{
			Label: []*dto.LabelPair{{Name: new("i"), Value: new(fmt.Sprint(i))}},
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(4)), SampleSum: new(1.5),
				Schema: new(int32(2)), ZeroThreshold: new(1e-9), ZeroCount: new(uint64(1)),
				PositiveSpan:  []*dto.BucketSpan{{Offset: new(int32(1)), Length: new(uint32(1))}},
				PositiveDelta: []int64{3},
			},
		})
	}
	body := protoBody(t, &dto.MetricFamily{
		Name: new("rpc_latency_seconds"), Type: dto.MetricType_HISTOGRAM.Enum(), Metric: metrics,
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; encoding=delimited")
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	exp := &captureExporter{}
	New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		NativeHistograms: true, MaxSamples: limit, BatchPoints: 10_000,
		Targets: staticTargets{testTarget(srv.URL)}, Exporter: exp, StartTime: time.Now(),
	}).cycle(context.Background())

	if got := exp.points(); got != limit {
		t.Errorf("exported %d native points, want %d", got, limit)
	}
}
