// SPDX-License-Identifier: MIT

package metrics

import (
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// valueRegexp both extracts a value AND filters. For inc/dec/count, which need no
// value, only the MATCH may gate the observation: gating on the extraction would make
// a pure content filter, or a non-numeric group, silently report nothing.
func TestValueRegexpFiltersWithoutRequiringANumber(t *testing.T) {
	setTimeForTest(time.Unix(1_700_500_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{
		// Numeric capture: extracts AND filters (2 of 4 lines match).
		{Name: "n_count", Type: GaugeType, Action: "count", ValueRegexp: `latency=(\d+)`, Match: []string{"m=1"}},
		// Pure content filter, no capture group at all.
		{Name: "n_inc", Type: GaugeType, Action: "inc", ValueRegexp: `ERROR`, Match: []string{"m=1"}},
		// Non-numeric capture group.
		{Name: "n_word", Type: GaugeType, Action: "count", ValueRegexp: `user=(\w+)`, Match: []string{"m=1"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	lookup := func(k string) string {
		if k == "m" {
			return "1"
		}
		return ""
	}
	lines := []string{
		"latency=10 ok",
		"no numbers here",
		"latency=20 ok",
		"ERROR something user=bob",
	}
	for _, ln := range lines {
		set.Add(nil, lookup, pcommon.NewMap(), ln)
	}

	want := map[string]float64{
		"n_count": 2, // two latency= lines
		"n_inc":   1, // one ERROR line, value ignored
		"n_word":  1, // one user= line, non-numeric capture ignored
	}
	for _, r := range set.rules {
		snap := r.series.snapshot(time.Unix(testNow(), 0))
		var v float64
		if len(snap) > 0 {
			v = snap[0].value
		}
		if w, ok := want[r.series.name]; ok && v != w {
			t.Errorf("%s = %v, want %v (a matching line must be recorded even when the capture is not a number)",
				r.series.name, v, w)
		}
	}
}
