// SPDX-License-Identifier: MIT

package logscrub

import (
	"math/rand/v2"
	"strings"
	"testing"
)

// asciiIndexFold is the whole of the "bearer" and "basic-auth" prefilters: finding less
// than their regex would ship a secret in clear. It is checked against the naive walk that
// defines it.

// naiveIndexFold is the specification.
func naiveIndexFold(s, lowerSub string) int {
	n := len(lowerSub)
	if n == 0 {
		return 0
	}
	for i := 0; i+n <= len(s); i++ {
		k := 0
		for ; k < n; k++ {
			c := s[i+k]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lowerSub[k] {
				break
			}
		}
		if k == n {
			return i
		}
	}
	return -1
}

func TestAsciiIndexFoldMatchesTheNaiveWalk(t *testing.T) {
	needles := []string{"bearer", "basic", "b", "ab", "@k"}
	// Both cases of the needles' bytes, the punctuation next to the letters in ASCII ('['
	// is 'Z'+1, '`' is 'a'-1), which a sloppy fold gets wrong, and a filler.
	alphabet := []byte("bBaA@k[`x")
	var buf []byte
	var rec func(n int)
	rec = func(n int) {
		if n == 0 {
			s := string(buf)
			for _, needle := range needles {
				if got, want := asciiIndexFold(s, needle), naiveIndexFold(s, needle); got != want {
					t.Fatalf("asciiIndexFold(%q, %q) = %d, want %d", s, needle, got, want)
				}
			}
			return
		}
		for _, c := range alphabet {
			buf = append(buf, c)
			rec(n - 1)
			buf = buf[:len(buf)-1]
		}
	}
	for n := range 4 {
		rec(n)
	}
}

func FuzzAsciiIndexFold(f *testing.F) {
	f.Add("Authorization: BEARER abc", "bearer")
	f.Add("basicsomething", "basic")
	f.Add("BBBBBBBBBBBBBBBBb", "b")
	f.Add("", "bearer")
	f.Fuzz(func(t *testing.T, s, needle string) {
		lower := strings.ToLower(needle)
		if got, want := asciiIndexFold(s, lower), naiveIndexFold(s, lower); got != want {
			t.Fatalf("asciiIndexFold(%q, %q) = %d, want %d", s, lower, got, want)
		}
	})
}

// A line dense in one case of the needle's first byte, with the other only at the end, is
// quadratic if the scan restarts per candidate: this size would not finish.
func TestAsciiIndexFoldIsLinearOnACaseDenseLine(t *testing.T) {
	s := strings.Repeat("b", 1<<20) + "Bearer x"
	if got, want := asciiIndexFold(s, "bearer"), 1<<20; got != want {
		t.Fatalf("index = %d, want %d", got, want)
	}
	// The mirror image.
	s = strings.Repeat("B", 1<<20) + "bearer x"
	if got, want := asciiIndexFold(s, "bearer"), 1<<20; got != want {
		t.Fatalf("index = %d, want %d", got, want)
	}
}

// Must not index out of range.
func TestAsciiIndexFoldShortInputs(t *testing.T) {
	for _, tc := range []struct{ s, sub string }{
		{"", "bearer"}, {"b", "bearer"}, {"bearе", "bearer"}, {"bearer", "bearer"}, {"", ""}, {"x", ""},
	} {
		if got, want := asciiIndexFold(tc.s, tc.sub), naiveIndexFold(tc.s, tc.sub); got != want {
			t.Fatalf("asciiIndexFold(%q, %q) = %d, want %d", tc.s, tc.sub, got, want)
		}
	}
}

// Log-shaped bytes, beyond the exhaustive test's small alphabet.
func TestAsciiIndexFoldRandomDifferential(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 11))
	alphabet := []byte("bBaAsSiIcCeErR ={}\"'@/0189")
	for range 20000 {
		n := r.IntN(40)
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = alphabet[r.IntN(len(alphabet))]
		}
		s := string(buf)
		for _, needle := range []string{"bearer", "basic"} {
			if got, want := asciiIndexFold(s, needle), naiveIndexFold(s, needle); got != want {
				t.Fatalf("asciiIndexFold(%q, %q) = %d, want %d", s, needle, got, want)
			}
		}
	}
}
