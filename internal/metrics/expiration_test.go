// SPDX-License-Identifier: MIT

package metrics

import (
	"testing"
	"time"

	"github.com/JohanLindvall/haste/xxh3"
)

// Whole seconds are the storage, so a maxAge under one second has to round UP:
// truncated to 0 it means "expire on every export", not "no expiry".
func TestExpirationSecondsRoundsUp(t *testing.T) {
	for _, tc := range []struct {
		in   time.Duration
		want int64
	}{
		{0, 0},
		{time.Nanosecond, 1},
		{500 * time.Millisecond, 1},
		{time.Second, 1},
		{time.Second + time.Nanosecond, 2},
		{90 * time.Second, 90},
		{90*time.Second + time.Millisecond, 91},
	} {
		if got := expirationSeconds(tc.in); got != tc.want {
			t.Fatalf("expirationSeconds(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

// End to end: `maxAge: "500ms"` is a legal rule. Truncated, its series would be idle
// at every export, and a RUNNING gauge (action: inc) would be zeroed each time,
// reporting per-interval counts. A counter stays cumulative either way.
func TestSubSecondMaxAgeKeepsTheCounterCumulative(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   seriesKind
		action gaugeAction
	}{
		{"counter", kindCounter, actionSet},
		{"running gauge", kindGauge, actionInc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t0 := int64(1_700_600_000)
			setTimeForTest(time.Unix(t0, 0))
			defer testEpoch.Store(0)

			s := newTestSeries(seriesSpec{name: "c", kind: tc.kind, action: tc.action, expiration: 500 * time.Millisecond})
			s.observe(labels{}.set("k", "v"), 1, xxh3.Uint128{}, emptyResource, nil)

			setTimeForTest(time.Unix(t0+1, 0))
			first := s.snapshot(time.Unix(testNow(), 0))
			if len(first) != 1 || first[0].value != 1 {
				t.Fatalf("first export = %+v, want one sample of value 1", first)
			}

			s.observe(labels{}.set("k", "v"), 1, xxh3.Uint128{}, emptyResource, nil)
			setTimeForTest(time.Unix(t0+2, 0))
			second := s.snapshot(time.Unix(testNow(), 0))
			if len(second) != 1 || second[0].value != 2 {
				t.Fatalf("second export = %+v, want one sample of value 2: a sub-second maxAge must round up to one second, "+
					"not to zero — at zero the series is idle at every export and the running value reports deltas", second)
			}
		})
	}
}
