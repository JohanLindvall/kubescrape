// SPDX-License-Identifier: MIT

package metrics

// The start timestamp of a cumulative point, and the instrumentation scope it ships
// under: wire contracts that tests of the values alone do not see.

import (
	"context"
	"testing"
	"time"

	"github.com/JohanLindvall/haste/xxh3"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// forEachNumberPoint visits every number data point of every exported payload.
func forEachNumberPoint(exp *capExporter, fn func(m pmetric.Metric, dp pmetric.NumberDataPoint)) {
	for _, md := range exp.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					var dps pmetric.NumberDataPointSlice
					switch m.Type() {
					case pmetric.MetricTypeSum:
						dps = m.Sum().DataPoints()
					case pmetric.MetricTypeGauge:
						dps = m.Gauge().DataPoints()
					default:
						continue
					}
					for p := 0; p < dps.Len(); p++ {
						fn(m, dps.At(p))
					}
				}
			}
		}
	}
}

// StartTimeUnixNano == TimeUnixNano encodes a point that RESET at that instant, and
// snapshot() does not reset counters. Stamping the export time on both would make a
// cumulative-to-delta consumer report the whole running total every interval, and
// Google Cloud Monitoring rejects such a point.
func TestCumulativeStartIsNotTheExportTime(t *testing.T) {
	setTimeForTest(time.Unix(1_700_700_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}

	points := 0
	forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		points++
		if dp.StartTimestamp() == 0 {
			t.Errorf("%s: no start timestamp at all", m.Name())
			return
		}
		if dp.StartTimestamp() >= dp.Timestamp() {
			t.Errorf("%s: start %d is not before end %d — that is the OTLP encoding for a reset, "+
				"and this counter has not reset", m.Name(), dp.StartTimestamp(), dp.Timestamp())
		}
	})
	if points == 0 {
		t.Fatal("no data points exported")
	}
}

// The start identifies one accumulation run, so it must be STABLE across exports.
func TestCumulativeStartIsStableAcrossExports(t *testing.T) {
	setTimeForTest(time.Unix(1_700_700_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	starts := map[pcommon.Timestamp]bool{}
	for round := range 3 {
		// A later export with another observation in between: nothing here is a reset.
		setTimeForTest(time.Unix(1_700_700_000+int64(round)*60, 0))
		set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")
		exp := &capExporter{}
		if err := set.Export(context.Background(), exp, 0); err != nil {
			t.Fatal(err)
		}
		forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
			if m.Type() == pmetric.MetricTypeSum {
				starts[dp.StartTimestamp()] = true
			}
		})
	}
	if len(starts) != 1 {
		t.Fatalf("counter reported %d distinct start timestamps across three exports, want 1: %v", len(starts), starts)
	}
}

// An idle CUMULATIVE series is not reset: past maxAge it stops being exported but
// keeps its value, count and start through the grace window, so a re-appearance
// continues the SAME stream. Zeroing it would show a counter running backwards and
// make increase()/rate() undercount by the old total.
func TestIdleCumulativeSeriesContinuesItsStreamThroughTheGraceWindow(t *testing.T) {
	base := int64(1_700_700_000)
	setTimeForTest(time.Unix(base, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
		MaxAge: "10s",
	}})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	first := &capExporter{}
	if err := set.Export(context.Background(), first, 0); err != nil {
		t.Fatal(err)
	}
	var firstStart pcommon.Timestamp
	forEachNumberPoint(first, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if m.Type() == pmetric.MetricTypeSum && dp.DoubleValue() > 0 {
			firstStart = dp.StartTimestamp()
		}
	})
	if firstStart == 0 {
		t.Fatal("no counter point in the first export")
	}

	// Idle past MaxAge, inside the grace window: nothing to send. Observing again
	// must CONTINUE the stream.
	setTimeForTest(time.Unix(base+60, 0))
	idle := &capExporter{}
	if err := set.Export(context.Background(), idle, 0); err != nil {
		t.Fatal(err)
	}
	forEachNumberPoint(idle, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		t.Errorf("an idle, already-exported counter was exported again: %v", dp.DoubleValue())
	})
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	after := &capExporter{}
	if err := set.Export(context.Background(), after, 0); err != nil {
		t.Fatal(err)
	}
	points := 0
	forEachNumberPoint(after, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if m.Type() != pmetric.MetricTypeSum {
			return
		}
		points++
		if dp.DoubleValue() != 2 {
			t.Errorf("value after the grace window = %v, want the cumulative 2 — the idle branch zeroed the counter", dp.DoubleValue())
		}
		if dp.StartTimestamp() != firstStart {
			t.Errorf("start after the grace window = %d, want the unchanged %d — the stream never reset", dp.StartTimestamp(), firstStart)
		}
	})
	if points != 1 {
		t.Fatalf("points after re-observation = %d, want exactly 1 (no fresh baseline zeros: nothing reset)", points)
	}
}

// A GAUGE is zeroed when it idles, and its new start is NOW: streamStart's backdate
// exists for a counter's baseline zeros, which a gauge never renders.
func TestIdleGaugeResetStartsItsNewStreamNow(t *testing.T) {
	t0 := int64(1_700_700_000)
	setTimeForTest(time.Unix(t0, 0))
	defer testEpoch.Store(0)

	s := newTestSeries(seriesSpec{name: "g", kind: kindGauge, action: actionInc, expiration: 10 * time.Second})
	s.observe(labels{}.set("k", "v"), 1, xxh3.Uint128{}, emptyResource, nil)
	if out := s.snapshot(time.Unix(testNow(), 0)); len(out) != 1 || out[0].value != 1 {
		t.Fatalf("first snapshot = %+v, want one sample of value 1", out)
	}

	setTimeForTest(time.Unix(t0+60, 0)) // idle past maxAge: the reset
	s.snapshot(time.Unix(testNow(), 0))
	for samp := range s.all() {
		if samp.value != 0 {
			t.Errorf("idle gauge kept value %v, want the reset to 0", samp.value)
		}
		if samp.start != t0+60 {
			t.Errorf("reset gauge's start = %d, want the reset instant %d", samp.start, t0+60)
		}
	}
}

// The two synthetic baseline zeros of a counter's first export give rate() a real
// second sample. They must carry the STREAM's start: their own timestamp would encode
// a reset, and a delta consumer would discard the baseline.
func TestSyntheticBaselineZerosCarryTheStreamStart(t *testing.T) {
	setTimeForTest(time.Unix(1_700_700_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}

	zeros, starts := 0, map[pcommon.Timestamp]bool{}
	forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if m.Type() != pmetric.MetricTypeSum {
			return
		}
		starts[dp.StartTimestamp()] = true
		if dp.DoubleValue() == 0 {
			zeros++
		}
		if dp.StartTimestamp() >= dp.Timestamp() {
			t.Errorf("baseline point at %d has start %d — not strictly before its own timestamp",
				dp.Timestamp(), dp.StartTimestamp())
		}
	})
	if zeros != 2 {
		t.Fatalf("synthetic baseline zeros = %d, want 2 (they are what gives rate() a second sample)", zeros)
	}
	if len(starts) != 1 {
		t.Fatalf("the baseline zeros and the real point disagree on the stream start: %v", starts)
	}
}

// Nothing may be stamped before the series existed. The identity survives a restart,
// so a new process's backdated start and baseline zeros could land BEFORE the old
// process's final samples: refused by a backend with no out-of-order window, or a
// fake reset that double counts increase().
func TestCounterBaselineNeverPrecedesTheSeriesCreation(t *testing.T) {
	// The series clock starts 30s before the wall clock the export reads.
	born := time.Now().Add(-30 * time.Second).Unix()
	setTimeForTest(time.Unix(born, 0))
	defer testEpoch.Store(0)
	floor := pcommon.Timestamp(time.Unix(born, 0).UnixNano())

	check := func(t *testing.T, exp *capExporter) {
		t.Helper()
		zeros, real := 0, 0
		forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
			if dp.StartTimestamp() < floor || dp.Timestamp() < floor {
				t.Errorf("%s: point at %d with start %d is stamped before the series existed (%d) — "+
					"it lands among the previous process's samples of the same series",
					m.Name(), dp.Timestamp(), dp.StartTimestamp(), floor)
			}
			if dp.StartTimestamp() >= dp.Timestamp() {
				t.Errorf("%s: start %d is not before the point at %d", m.Name(), dp.StartTimestamp(), dp.Timestamp())
			}
			if dp.DoubleValue() == 0 {
				zeros++
			} else {
				real++
			}
		})
		if real != 1 || zeros == 0 {
			t.Fatalf("points: %d real, %d baseline zeros — want the real point AND a baseline zero after the floor", real, zeros)
		}
	}

	t.Run("log-derived", func(t *testing.T) {
		set, err := newTestSet([]Dynamic{{Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"}}})
		if err != nil {
			t.Fatal(err)
		}
		set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")
		exp := &capExporter{}
		if err := set.Export(context.Background(), exp, 0); err != nil {
			t.Fatal(err)
		}
		check(t, exp)
	})

	t.Run("self-metric", func(t *testing.T) {
		r := NewRegistry()
		c := r.Counter("kubescrape_test_restart_total", "help")
		// A Registry series takes the coarse clock; pin it, and the construction
		// instant it floors against.
		for _, s := range r.series {
			s.now, s.created = testNow, born
		}
		c.Inc()
		exp := &capExporter{}
		if err := r.Export(context.Background(), exp, pcommon.NewResource()); err != nil {
			t.Fatal(err)
		}
		check(t, exp)
	})
}

// The floor binds only in a series' first minutes: a counter first observed long
// after its series was built keeps the full backdate and BOTH baseline zeros.
func TestCounterBaselineKeepsBothZerosAwayFromTheFloor(t *testing.T) {
	now := time.Now()
	setTimeForTest(now.Add(-time.Hour))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"}}})
	if err != nil {
		t.Fatal(err)
	}
	setTimeForTest(now.Add(-30 * time.Second)) // the first observation, long after construction
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")
	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}
	zeros := 0
	forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if dp.DoubleValue() == 0 {
			zeros++
		}
		if dp.StartTimestamp() >= dp.Timestamp() {
			t.Errorf("start %d is not before the point at %d", dp.StartTimestamp(), dp.Timestamp())
		}
	})
	if zeros != 2 {
		t.Fatalf("baseline zeros = %d, want 2 when the floor does not bind", zeros)
	}
}

// Log-derived metrics must ship under a NAMED instrumentation scope, or a consumer
// cannot attribute them to the code that produced them.
func TestExportedScopeIsNamed(t *testing.T) {
	setTimeForTest(time.Unix(1_700_700_000, 0))
	defer testEpoch.Store(0)
	SetScopeVersion("v9.9.9-test")
	defer SetScopeVersion("")

	set, err := newTestSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")

	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}
	scopes := 0
	for _, md := range exp.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				scopes++
				sc := sms.At(j).Scope()
				if sc.Name() != ScopeName {
					t.Errorf("scope name = %q, want %q", sc.Name(), ScopeName)
				}
				if sc.Version() != "v9.9.9-test" {
					t.Errorf("scope version = %q, want the build version", sc.Version())
				}
			}
		}
	}
	if scopes == 0 {
		t.Fatal("no ScopeMetrics exported")
	}
}

// The self-metrics Registry gives the same two guarantees: a versioned scope and a
// start that is not the export time.
func TestRegistryScopeAndStart(t *testing.T) {
	setTimeForTest(time.Unix(1_700_700_000, 0))
	defer testEpoch.Store(0)
	SetScopeVersion("v9.9.9-test")
	defer SetScopeVersion("")

	r := NewRegistry()
	c := r.Counter("kubescrape_test_total", "help")
	c.Inc()

	exp := &capExporter{}
	if err := r.Export(context.Background(), exp, pcommon.NewResource()); err != nil {
		t.Fatal(err)
	}
	if len(exp.md) != 1 {
		t.Fatalf("exports = %d, want 1", len(exp.md))
	}
	sc := exp.md[0].ResourceMetrics().At(0).ScopeMetrics().At(0).Scope()
	if sc.Name() != RegistryScopeName {
		t.Errorf("scope name = %q, want %q", sc.Name(), RegistryScopeName)
	}
	if sc.Version() != "v9.9.9-test" {
		t.Errorf("scope version = %q, want the build version", sc.Version())
	}
	forEachNumberPoint(exp, func(m pmetric.Metric, dp pmetric.NumberDataPoint) {
		if dp.StartTimestamp() >= dp.Timestamp() {
			t.Errorf("%s: self-metric start %d is not before end %d", m.Name(), dp.StartTimestamp(), dp.Timestamp())
		}
	})
}
