// SPDX-License-Identifier: MIT

package metrics

import (
	"sync/atomic"
	"testing"
	"time"
)

// The clock the tests pin. Production reads its clock through an injectable field
// (series.now), so the override costs the per-line observe path nothing. Every
// construction helper below installs it.
var testEpoch atomic.Int64

// setTimeForTest pins the clock every set/series built through the helpers
// below reads.
func setTimeForTest(t time.Time) { testEpoch.Store(t.Unix()) }

// testNow is the injected clock.
func testNow() int64 { return testEpoch.Load() }

// newTestSet is NewDynamicMetricSet on the pinned clock.
func newTestSet(metrics []Dynamic, opts ...Option) (*DynamicMetricSet, error) {
	return NewDynamicMetricSet(metrics, append(opts, withClock(testNow))...)
}

// WithClock is withClock for the tests in package metrics_test.
var WithClock = withClock

// newTestSeries builds a bare series on the pinned clock.
func newTestSeries(spec seriesSpec) *series {
	spec.now = testNow
	return newSeries(spec)
}

// The production observe path must not read a test hook: a series built without an
// injected clock takes the package's coarse one.
func TestProductionSeriesTakesTheCoarseClock(t *testing.T) {
	setTimeForTest(time.Unix(1, 0))
	defer testEpoch.Store(0)
	s := newSeries(seriesSpec{name: "x", kind: kindCounter, maxSize: 10})
	if s.now != nil {
		t.Fatal("a series built without seriesSpec.now carries a clock")
	}
	if got := s.epoch(); got == 1 {
		t.Fatal("the production clock consulted the test override; the hot path is paying for the tests again")
	}
}
