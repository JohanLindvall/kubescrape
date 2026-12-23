// SPDX-License-Identifier: MIT

package logscrub

import "testing"

// A byte missing from kvStart is a keyword the prefilter never sees, so its secret ships
// in clear.
func TestKvStartGateCoversEveryDispatchByte(t *testing.T) {
	for c := range 256 {
		lower := lowerASCII(byte(c))
		want := len(kvDispatch[lower]) > 0
		if got := kvStart[c]; got != want {
			t.Errorf("kvStart[%q] = %v, want %v (dispatch under %q)", byte(c), got, want, lower)
		}
	}
	// Every keyword's first byte, in both cases, passes the gate.
	for _, parts := range kvKeywords {
		for _, w := range kvExpand(parts) {
			for _, c := range []byte{lowerASCII(w[0]), upperASCII(w[0])} {
				if !kvStart[c] {
					t.Errorf("the gate rejects %q, the first byte of keyword %q", c, w)
				}
			}
		}
	}
}
