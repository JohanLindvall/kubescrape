// SPDX-License-Identifier: MIT

package obs_test

// The ways a kubescrape_* metric is touched in production:
//
//   Inc             a pre-bound handle, as every per-record site uses.
//   IncParallel     the same from concurrent goroutines, which shows a contended
//                   lock that the serial arm hides. Beside it, one vec's distinct
//                   label values (one shared series lock) and distinct metrics (one
//                   lock each).
//   WithLabelValues the per-call label resolution, for sites that cannot pre-bind.
//   Export/Dump     the two whole-registry renders, per interval: the OTLP push
//                   and the Prometheus scrape bridge.

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// benchReg is a private registry with enough series for Export and Dump to walk a
// realistic tree. obs.Registry's contents depend on which Register* hooks the test
// binary has run.
func benchReg(tb testing.TB, families, labelSets int) (*metrics.Registry, []*metrics.RegCounter) {
	tb.Helper()
	r := metrics.NewRegistry()
	var bound []*metrics.RegCounter
	for f := range families {
		v := r.CounterVec("kubescrape_bench_"+strconv.Itoa(f)+"_total", "bench", "outcome", "pipeline")
		for l := range labelSets {
			c := v.WithLabelValues("outcome"+strconv.Itoa(l), "logs")
			c.Add(float64(l + 1))
			bound = append(bound, c)
		}
	}
	return r, bound
}

type discardExporter struct{ points int }

func (d *discardExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	d.points += md.DataPointCount()
	return nil
}

func BenchmarkCounterInc(b *testing.B) {
	r := metrics.NewRegistry()
	c := r.Counter("kubescrape_bench_inc_total", "bench")
	b.ReportAllocs()
	for b.Loop() {
		c.Inc()
	}
}

// A series is one mutex plus one map, so contention shows here.
func BenchmarkCounterIncParallel(b *testing.B) {
	r := metrics.NewRegistry()
	c := r.Counter("kubescrape_bench_incpar_total", "bench")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Inc()
		}
	})
}

// Distinct label values of one vec still share one series and its mutex;
// BenchmarkCounterDistinctMetricsParallel is the isolated shape.
func BenchmarkCounterVecDistinctSeriesParallel(b *testing.B) {
	r := metrics.NewRegistry()
	v := r.CounterVec("kubescrape_bench_distinct_total", "bench", "outcome")
	var n atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		c := v.WithLabelValues("outcome" + strconv.FormatInt(n.Add(1), 10))
		for pb.Next() {
			c.Inc()
		}
	})
}

// Distinct metrics have distinct mutexes, so against the vec benchmark above this
// shows what a shared series costs.
func BenchmarkCounterDistinctMetricsParallel(b *testing.B) {
	r := metrics.NewRegistry()
	var n atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		c := r.Counter("kubescrape_bench_own_"+strconv.FormatInt(n.Add(1), 10)+"_total", "bench")
		for pb.Next() {
			c.Inc()
		}
	})
}

// One label keys on the value itself; two build a length-prefixed key in a stack
// buffer. Neither allocates on a hit.
func BenchmarkCounterWithLabelValues(b *testing.B) {
	r := metrics.NewRegistry()
	one := r.CounterVec("kubescrape_bench_wlv1_total", "bench", "outcome")
	two := r.CounterVec("kubescrape_bench_wlv2_total", "bench", "outcome", "pipeline")
	one.WithLabelValues("ok")
	two.WithLabelValues("ok", "logs")
	b.Run("1-label", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			one.WithLabelValues("ok").Inc()
		}
	})
	b.Run("2-label", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			two.WithLabelValues("ok", "logs").Inc()
		}
	})
}

// The OTLP push render, at the registry sizes both binaries reach.
func BenchmarkRegistryExport(b *testing.B) {
	for _, sz := range []struct {
		name             string
		families, labels int
	}{
		{"100-series", 20, 5},
		{"500-series", 50, 10},
		{"2000-series", 100, 20},
	} {
		b.Run(sz.name, func(b *testing.B) {
			r, _ := benchReg(b, sz.families, sz.labels)
			exp := &discardExporter{}
			res := pcommon.NewResource()
			res.Attributes().PutStr("service.name", "kubescrape-agent")
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				if err := r.Export(ctx, exp, res); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The Prometheus scrape bridge, which unlike Export mutates nothing.
func BenchmarkRegistryDump(b *testing.B) {
	for _, sz := range []struct {
		name             string
		families, labels int
	}{
		{"100-series", 20, 5},
		{"2000-series", 100, 20},
	} {
		b.Run(sz.name, func(b *testing.B) {
			r, _ := benchReg(b, sz.families, sz.labels)
			b.ReportAllocs()
			for b.Loop() {
				if got := r.Dump(); len(got) == 0 {
					b.Fatal("empty dump")
				}
			}
		})
	}
}

// GaugeFuncs are evaluated at export, so their providers' cost is paid once per
// interval.
func BenchmarkRegistryExportGaugeFuncs(b *testing.B) {
	r := metrics.NewRegistry()
	for f := range 20 {
		r.GaugeFunc("kubescrape_bench_gf_"+strconv.Itoa(f), "bench", func() float64 { return 42 })
	}
	for f := range 5 {
		vals := map[string]float64{}
		for l := range 10 {
			vals["v"+strconv.Itoa(l)] = float64(l)
		}
		r.GaugeFuncVec("kubescrape_bench_gfv_"+strconv.Itoa(f), "bench", "kind",
			func() map[string]float64 { return vals })
	}
	exp := &discardExporter{}
	res := pcommon.NewResource()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := r.Export(ctx, exp, res); err != nil {
			b.Fatal(err)
		}
	}
}
