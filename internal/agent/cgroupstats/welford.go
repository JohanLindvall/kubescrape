// SPDX-License-Identifier: MIT

package cgroupstats

import "math"

// window accumulates one export window's samples of one signal.
//
// It uses Welford's algorithm. The naive sqrt(sumsq/n - mean²) subtracts nearly
// equal numbers: with a steady mean it loses the variance, and on a constant window
// it can go negative and yield NaN (TestWelfordBeatsNaiveOnLargeMean).
type window struct {
	n    uint64
	mean float64
	m2   float64 // sum of squared deviations from the running mean
	min  float64
	max  float64
}

func (w *window) add(x float64) {
	w.n++
	if w.n == 1 {
		w.min, w.max = x, x
	} else {
		if x < w.min {
			w.min = x
		}
		if x > w.max {
			w.max = x
		}
	}
	delta := x - w.mean
	w.mean += delta / float64(w.n)
	// The second factor uses the UPDATED mean; that keeps m2 non-negative.
	w.m2 += delta * (x - w.mean)
}

// stddev is the POPULATION standard deviation (÷n): the window is the whole set,
// not a sample of a larger one.
func (w *window) stddev() float64 {
	if w.n == 0 {
		return 0
	}
	v := w.m2 / float64(w.n)
	if v <= 0 {
		// A negative rounding residue would make sqrt return NaN.
		return 0
	}
	return math.Sqrt(v)
}

func (w *window) reset() { *w = window{} }
