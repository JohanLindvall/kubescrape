// SPDX-License-Identifier: MIT

package tracehash

import (
	"math"
	"testing"

	"github.com/JohanLindvall/haste/rapidhash"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Threshold must be bit-identical to both formulas below for every input: that
// the samplers nest rests on equal uint64s.
func TestThresholdMatchesBothOldSpellings(t *testing.T) {
	// tracesample's formula: p in (0,1], p == 1 is MaxUint64.
	for _, p := range []float64{1e-9, 0.0001, 0.1, 0.25, 1.0 / 3, 0.5, 0.75, 0.9999999999999999, 1} {
		var old uint64
		if p == 1 {
			old = math.MaxUint64
		} else {
			old = uint64(p * float64(math.MaxUint64))
		}
		if got := Threshold(p); got != old {
			t.Errorf("Threshold(%v) = %d, tracesample's old computation = %d", p, got, old)
		}
	}
	// tailsample's formula: pct in [0,100], pct >= 100 is MaxUint64. The caller
	// passes pct/100.
	for _, pct := range []float64{0, 1e-7, 0.01, 10, 100.0 / 3, 50, 99, 99.99999999999999, 100} {
		var old uint64
		if pct >= 100 {
			old = math.MaxUint64
		} else {
			old = uint64(pct / 100 * float64(math.MaxUint64))
		}
		if got := Threshold(pct / 100); got != old {
			t.Errorf("Threshold(%v/100) = %d, tailsample's old computation = %d", pct, got, old)
		}
	}
}

func TestThresholdSaturates(t *testing.T) {
	for _, f := range []float64{1, 1.0000000000000002, 2, math.Inf(1)} {
		if got := Threshold(f); got != math.MaxUint64 {
			t.Errorf("Threshold(%v) = %d, want MaxUint64", f, got)
		}
	}
}

// Without the keep-all guard, a trace whose hash is exactly MaxUint64 fails the
// strict comparison. No known trace id has that hash, so the test hands it to
// keepHash directly.
func TestKeepHashKeepsEveryHashAtTheKeepAllThreshold(t *testing.T) {
	for _, h := range []uint64{0, 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64} {
		if !keepHash(h, math.MaxUint64) {
			t.Errorf("keepHash(%#x, MaxUint64) = false: the keep-all threshold dropped a trace", h)
		}
	}
	// Below the keep-all threshold it is the strict comparison, including at
	// MaxUint64-1.
	for _, tc := range []struct {
		h, threshold uint64
		want         bool
	}{
		{0, 0, false}, // a zero threshold keeps nothing
		{math.MaxUint64, 0, false},
		{41, 42, true},
		{42, 42, false},
		{math.MaxUint64 - 2, math.MaxUint64 - 1, true},
		{math.MaxUint64 - 1, math.MaxUint64 - 1, false},
		{math.MaxUint64, math.MaxUint64 - 1, false},
	} {
		if got := keepHash(tc.h, tc.threshold); got != tc.want {
			t.Errorf("keepHash(%#x, %#x) = %v, want %v", tc.h, tc.threshold, got, tc.want)
		}
	}
}

// Pins Keep's early return and the zero threshold. It cannot see the keep-all guard,
// which TestKeepHashKeepsEveryHashAtTheKeepAllThreshold covers.
func TestKeepAtTheExtremeThresholds(t *testing.T) {
	for i := range 256 {
		var id pcommon.TraceID
		id[0], id[7], id[15] = byte(i), byte(i*13), byte(i^0xa5)
		if !Keep(id, math.MaxUint64) {
			t.Fatalf("Keep(%v, MaxUint64) = false; a keep-all threshold must keep every trace", id)
		}
		if Keep(id, 0) {
			t.Fatalf("Keep(%v, 0) = true; a zero threshold must keep nothing", id)
		}
	}
}

// Keep is the strict hash comparison for every non-saturated threshold.
func TestKeepIsTheHashComparison(t *testing.T) {
	thr := Threshold(0.5)
	for i := range 5000 {
		var id pcommon.TraceID
		for j := range id {
			id[j] = byte(i*7 + j*31)
		}
		if got, want := Keep(id, thr), rapidhash.Sum64(id[:]) < thr; got != want {
			t.Fatalf("Keep(%v) = %v, want %v (raw hash comparison)", id, got, want)
		}
	}
}
