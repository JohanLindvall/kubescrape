// SPDX-License-Identifier: MIT

// Command nhexporter is an e2e fixture: a scrape target serving a native (sparse)
// Prometheus histogram for hack/e2e.sh. client_golang emits one only over the
// protobuf exposition, which promhttp negotiates from the scraper's Accept header.
//
// It also exposes a classic histogram, a counter with an exemplar, a gauge and a
// summary, so one target covers every family kind on the protobuf path.
//
// FORCE_PROTO=1 makes it answer protobuf whatever the scraper asked for, which the
// agent must refuse unless -scrape-native-histograms is on.
package main

import (
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	reg := prometheus.NewRegistry()
	factory := promauto.With(reg)

	// A bucket factor turns on sparse buckets.
	native := factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "e2e_native_latency_seconds",
		Help:                            "Native (sparse) histogram of request latency.",
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  160,
		NativeHistogramMinResetDuration: time.Hour,
		NativeHistogramZeroThreshold:    1e-6,
	}, []string{"route"})

	classic := factory.NewHistogram(prometheus.HistogramOpts{
		Name:    "e2e_classic_latency_seconds",
		Help:    "Classic bucketed histogram of request latency.",
		Buckets: []float64{0.01, 0.1, 0.5, 1, 5},
	})

	counter := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "e2e_native_requests_total",
		Help: "Requests observed by the native-histogram exporter.",
	}, []string{"code"})

	gauge := factory.NewGauge(prometheus.GaugeOpts{
		Name: "e2e_native_inflight",
		Help: "In-flight requests.",
	})

	summary := factory.NewSummary(prometheus.SummaryOpts{
		Name:       "e2e_native_size_bytes",
		Help:       "Summary of response sizes.",
		Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01},
	})

	// Unchecked on purpose: if a counter child ever stops being an ExemplarAdder,
	// the fixture must crash rather than stop emitting exemplars.
	ok200 := counter.WithLabelValues("200").(prometheus.ExemplarAdder)
	exemplar := prometheus.Labels{"trace_id": "abcdef0123456789abcdef0123456789"}

	go func() {
		r := rand.New(rand.NewSource(1))
		for i := 0; ; i++ {
			// A wide spread populates sparse buckets across several powers of two,
			// which makes the OTLP scale and offset non-trivial.
			v := math.Abs(r.NormFloat64())*0.15 + 0.001
			native.WithLabelValues("/api").Observe(v)
			native.WithLabelValues("/health").Observe(v / 10)
			classic.Observe(v)
			ok200.AddWithExemplar(1, exemplar)
			if i%17 == 0 {
				counter.WithLabelValues("500").Inc()
			}
			gauge.Set(float64(i % 7))
			summary.Observe(v * 1000)
			time.Sleep(50 * time.Millisecond)
		}
	}()

	inner := promhttp.HandlerFor(reg, promhttp.HandlerOpts{EnableOpenMetrics: true})
	if os.Getenv("FORCE_PROTO") == "1" {
		http.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("Accept", "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited")
			inner.ServeHTTP(w, r)
		}))
	} else {
		http.Handle("/metrics", inner)
	}
	log.Println("nhexporter listening on :9400/metrics")
	srv := &http.Server{Addr: ":9400", ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
