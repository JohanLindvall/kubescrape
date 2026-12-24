// SPDX-License-Identifier: MIT

package metrics

// A counter's baseline zeros across failed exports and outages. The tests run in a
// synctest bubble, so the series clock and the export's wall clock agree.

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

var errRejected = errors.New("rejected permanently")

// scriptedExporter fails with err while it is set, and captures otherwise.
type scriptedExporter struct {
	capExporter
	err error
}

func (e *scriptedExporter) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	if e.err != nil {
		return e.err
	}
	return e.capExporter.ExportMetrics(ctx, md)
}

// baselineFixture is a one-counter set whose series expires after 10s.
type baselineFixture struct {
	t   *testing.T
	set *DynamicMetricSet
	exp scriptedExporter
}

// newBaselineFixture must be called inside a synctest bubble. An hour passes after
// construction, so the start floor at the series' creation does not bind.
func newBaselineFixture(t *testing.T) *baselineFixture {
	t.Helper()
	set, err := NewDynamicMetricSet([]Dynamic{{
		Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"}, MaxAge: "10s",
	}}, withClock(func() int64 { return time.Now().Unix() }),
		WithPermanentClassifier(func(err error) bool { return errors.Is(err, errRejected) }))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Hour + 700*time.Millisecond) // exports fall between whole seconds
	return &baselineFixture{t: t, set: set}
}

func (f *baselineFixture) observe() {
	f.set.Add(nil, labelsFrom(map[string]string{"m": "1"}), noRes(), "")
}

// export runs one export that ends in err, and returns the points it delivered.
func (f *baselineFixture) export(err error) (points []baselinePoint) {
	f.t.Helper()
	f.exp.err, f.exp.md = err, nil
	if got := f.set.Export(context.Background(), &f.exp, 0); !errors.Is(got, err) {
		f.t.Fatalf("export error = %v, want %v", got, err)
	}
	forEachNumberPoint(&f.exp.capExporter, func(_ pmetric.Metric, dp pmetric.NumberDataPoint) {
		points = append(points, baselinePoint{dp.Timestamp(), dp.StartTimestamp(), dp.DoubleValue()})
	})
	return points
}

type baselinePoint struct {
	at, start pcommon.Timestamp
	value     float64
}

func pointValues(points []baselinePoint) []float64 {
	var vals []float64
	for _, p := range points {
		vals = append(vals, p.value)
	}
	return vals
}

// wantValues fails unless points carry exactly these values in order.
func (f *baselineFixture) wantValues(points []baselinePoint, want ...float64) {
	f.t.Helper()
	got := pointValues(points)
	if len(got) != len(want) {
		f.t.Fatalf("delivered values %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			f.t.Fatalf("delivered values %v, want %v", got, want)
		}
	}
}

// wantNewStreamAfter fails unless every point of a new stream, and its start, is later
// than the old stream's final point.
func (f *baselineFixture) wantNewStreamAfter(final pcommon.Timestamp, points []baselinePoint) {
	f.t.Helper()
	for _, p := range points {
		if p.at <= final || p.start <= final || p.start >= p.at {
			f.t.Errorf("point %v at %v with start %v, want start and time after the old stream's final point at %v, in that order",
				p.value, p.at.AsTime(), p.start.AsTime(), final.AsTime())
		}
	}
}

func TestPermanentRejectionGivesBackTheBaseline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBaselineFixture(t)
		f.observe()
		f.export(errRejected)
		f.wantValues(f.export(nil), 0, 0, 1)
	})
}

func TestQuietSeriesIsSentAfterAPermanentRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBaselineFixture(t)
		f.observe()
		f.export(errRejected)
		time.Sleep(time.Minute) // past maxAge, inside the grace period
		f.wantValues(f.export(nil), 0, 0, 1)
		f.wantValues(f.export(nil)) // once delivered, it goes quiet
	})
}

// The deletion after a long outage emits the final value at T; a counter seen again at
// once must not put its baseline zeros before it.
func TestCounterSeenAfterALongOutageStartsAfterItsFinalPoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBaselineFixture(t)
		f.observe()
		f.export(errors.New("collector unavailable"))
		time.Sleep(10 * time.Minute)
		old := f.export(nil) // the grace delete
		f.wantValues(old[len(old)-1:], 1)

		f.observe()
		time.Sleep(20 * time.Second)
		fresh := f.export(nil)
		f.wantNewStreamAfter(old[len(old)-1].at, fresh)
		f.wantValues(fresh, 0, 1)
	})
}

// The old stream's final point can also come from an export shortly BEFORE the deletion,
// when an outage ends inside the grace period.
func TestCounterSeenAfterAnOutageEndingInTheGracePeriodStartsAfterItsFinalPoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBaselineFixture(t)
		f.observe()
		f.export(errors.New("collector unavailable"))
		time.Sleep(4 * time.Minute)
		old := f.export(nil)
		f.wantValues(old[len(old)-1:], 1)
		time.Sleep(time.Minute)
		f.wantValues(f.export(nil)) // the grace delete has nothing left to send

		f.observe()
		time.Sleep(20 * time.Second)
		fresh := f.export(nil)
		f.wantNewStreamAfter(old[len(old)-1].at, fresh)
		f.wantValues(fresh, 0, 1)
	})
}

// Both together: the new stream's first export is rejected, and the baseline it gets
// back must still respect the old stream's final point.
func TestBaselineGivenBackAfterALongOutageStaysAfterTheFinalPoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBaselineFixture(t)
		f.observe()
		f.export(errRejected)
		time.Sleep(10 * time.Minute)
		old := f.export(nil)
		f.wantValues(old[len(old)-1:], 1)

		f.observe()
		time.Sleep(20 * time.Second)
		f.export(errRejected)
		time.Sleep(20 * time.Second)
		fresh := f.export(nil)
		f.wantNewStreamAfter(old[len(old)-1].at, fresh)
		f.wantValues(fresh, 0, 1)
	})
}

// While the clock is stepped back, a stream's start is later than its points and is
// omitted. Its values go out all the same, so no zero may follow them once the clock has
// caught up.
func TestNoBaselineAfterValuesSentWithoutAStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ahead := time.Hour
		set, err := NewDynamicMetricSet([]Dynamic{{
			Name: "lines_total", Type: CounterType, Value: "1", Match: []string{"m=1"},
		}}, withClock(func() int64 { return time.Now().Add(ahead).Unix() }))
		if err != nil {
			t.Fatal(err)
		}
		f := &baselineFixture{t: t, set: set}
		f.observe()
		ahead = 0 // the clock steps back
		for want := 1.0; want <= 3; want++ {
			time.Sleep(time.Minute)
			points := f.export(nil)
			f.wantValues(points, want)
			if points[0].start != 0 {
				t.Fatalf("start = %v, want it omitted", points[0].start.AsTime())
			}
			f.observe()
		}
		time.Sleep(time.Hour)
		points := f.export(nil)
		f.wantValues(points, 4)
		if points[0].start == 0 {
			t.Error("the start is still omitted after the clock caught up")
		}
	})
}
