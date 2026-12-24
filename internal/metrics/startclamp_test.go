// SPDX-License-Identifier: MIT

package metrics

// A point's StartTimeUnixNano must be before its TimeUnixNano, or be omitted. An
// export reads its clock once, before the first snapshot, so a sample admitted after
// that carries a LATER start (see startOf, and cumagg's StartBefore).
//
// Every kind is pinned: a counter's start is backdated three minutes
// (counterBaselineSeconds), which hides the inversion. The window is reproduced by
// pinning the series clock AHEAD of the wall clock the exports read.

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// forEachPointStart visits (start, timestamp) of every data point of every kind.
func forEachPointStart(exp *capExporter, fn func(name string, start, ts pcommon.Timestamp)) {
	for _, md := range exp.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					switch m.Type() {
					case pmetric.MetricTypeSum:
						dps := m.Sum().DataPoints()
						for p := 0; p < dps.Len(); p++ {
							fn(m.Name(), dps.At(p).StartTimestamp(), dps.At(p).Timestamp())
						}
					case pmetric.MetricTypeGauge:
						dps := m.Gauge().DataPoints()
						for p := 0; p < dps.Len(); p++ {
							fn(m.Name(), dps.At(p).StartTimestamp(), dps.At(p).Timestamp())
						}
					case pmetric.MetricTypeHistogram:
						dps := m.Histogram().DataPoints()
						for p := 0; p < dps.Len(); p++ {
							fn(m.Name(), dps.At(p).StartTimestamp(), dps.At(p).Timestamp())
						}
					case pmetric.MetricTypeSummary:
						dps := m.Summary().DataPoints()
						for p := 0; p < dps.Len(); p++ {
							fn(m.Name(), dps.At(p).StartTimestamp(), dps.At(p).Timestamp())
						}
					}
				}
			}
		}
	}
}

// A consumer may reject a start after the point's time, and reads one equal to it as a
// reset. While the clock is stepped back, that would be a reset on every export.
func TestStartIsBeforeThePointTimestampOrOmitted(t *testing.T) {
	// The series clock runs an hour ahead of the wall clock Export reads.
	setTimeForTest(time.Now().Add(time.Hour))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{
		{Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"}},
		{Name: "live_gauge", Type: GaugeType, Value: "v", Match: []string{"m=1"}},
		{Name: "dur_hist", Type: HistogramType, Value: "v", Match: []string{"m=1"}, Buckets: []float64{1, 10}},
		{Name: "dur_summary", Type: SummaryType, Value: "v", Match: []string{"m=1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(valuesFrom(map[string]string{"v": "3"}), labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}

	points := 0
	forEachPointStart(exp, func(name string, start, ts pcommon.Timestamp) {
		points++
		if start >= ts {
			t.Errorf("%s: start %d is not before the point timestamp %d", name, start, ts)
		}
	})
	if points != 4 {
		t.Fatalf("points = %d, want one per metric: a baseline zero could precede the stream", points)
	}
}

// The self-metrics Registry renders through the same startOf and reads its clock in
// the same place.
func TestRegistryStartIsBeforeThePointTimestampOrOmitted(t *testing.T) {
	setTimeForTest(time.Now().Add(time.Hour))
	defer testEpoch.Store(0)

	r := NewRegistry()
	// A histogram, because a counter's three-minute backdate would hide the
	// inversion.
	h := r.HistogramVec("kubescrape_test_seconds", "help", []float64{1, 10}, "kind")
	h.WithLabelValues("x").Observe(2)
	g := r.Gauge("kubescrape_test_gauge", "help")
	g.Set(1)

	// A Registry series takes the coarse clock, so pin each one's directly.
	for _, s := range r.series {
		s.now = testNow
		s.mu.Lock()
		for _, samp := range s.db {
			samp.start = testNow()
			samp.when = testNow()
		}
		s.mu.Unlock()
	}

	exp := &capExporter{}
	if err := r.Export(context.Background(), exp, pcommon.NewResource()); err != nil {
		t.Fatal(err)
	}
	points := 0
	forEachPointStart(exp, func(name string, start, ts pcommon.Timestamp) {
		points++
		if start >= ts {
			t.Errorf("%s: self-metric start %d is not before the point timestamp %d", name, start, ts)
		}
	})
	if points == 0 {
		t.Fatal("no data points exported")
	}
}
