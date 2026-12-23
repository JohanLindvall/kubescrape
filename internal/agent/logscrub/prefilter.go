// SPDX-License-Identifier: MIT

package logscrub

// Prefilter primitives, and asciiFold, the regex side of the same ASCII-only
// folding. The two must agree: a prefilter narrower than its regex ships a secret
// unredacted.

import (
	"regexp"
	"strings"
)

// asciiFold renders a literal keyword as a regex matching exactly its ASCII case
// variants ("key" -> "[Kk][Ee][Yy]"). Not (?i), which also folds U+017F to s and
// U+212A to k: the ASCII-only prefilters would reject such a line.
func asciiFold(word string) string {
	var b strings.Builder
	for i := 0; i < len(word); i++ {
		c := word[i]
		switch {
		case c >= 'a' && c <= 'z':
			b.WriteByte('[')
			b.WriteByte(c - 'a' + 'A')
			b.WriteByte(c)
			b.WriteByte(']')
		case c >= 'A' && c <= 'Z':
			b.WriteByte('[')
			b.WriteByte(c)
			b.WriteByte(c - 'A' + 'a')
			b.WriteByte(']')
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	return b.String()
}

func containsFold(sub string) func(string) bool {
	lower := strings.ToLower(sub)
	return func(s string) bool {
		return asciiIndexFold(s, lower) >= 0
	}
}

// asciiIndexFold returns the index of the first ASCII-case-insensitive occurrence
// of lowerSub (already lowercase) in s, or -1.
//
// It searches both cases of the first byte with the vectorised IndexByte. Each
// cursor resumes where it stopped, which keeps the scan linear: restarting both
// is quadratic on a hostile line dense in one case.
func asciiIndexFold(s, lowerSub string) int {
	n := len(lowerSub)
	if n == 0 {
		return 0
	}
	limit := len(s) - n // the last index at which a match can begin
	if limit < 0 {
		return -1
	}
	lo := lowerSub[0]
	up := upperASCII(lo)
	nextLo := indexByteFrom(s, lo, 0)
	nextUp := -1
	if up != lo {
		nextUp = indexByteFrom(s, up, 0)
	}
	for {
		k := nextLo
		if k < 0 || (nextUp >= 0 && nextUp < k) {
			k = nextUp
		}
		if k < 0 || k > limit {
			return -1
		}
		if hasPrefixFold(s[k:], lowerSub) {
			return k
		}
		// Advance only the cursor(s) that produced this candidate.
		if nextLo == k {
			nextLo = indexByteFrom(s, lo, k+1)
		}
		if nextUp == k {
			nextUp = indexByteFrom(s, up, k+1)
		}
	}
}

func indexByteFrom(s string, c byte, from int) int {
	if from >= len(s) {
		return -1
	}
	if i := strings.IndexByte(s[from:], c); i >= 0 {
		return from + i
	}
	return -1
}

// digitRun reports a run of >= n digits, ignoring single spaces/dashes inside.
func digitRun(n int) func(string) bool {
	return func(s string) bool {
		run := 0
		for i := 0; i < len(s); i++ {
			c := s[i]
			switch {
			case c >= '0' && c <= '9':
				run++
				if run >= n {
					return true
				}
			case (c == ' ' || c == '-') && run > 0:
				// separator inside a group: allowed, does not reset
			default:
				run = 0
			}
		}
		return false
	}
}

func upperASCII(c byte) byte {
	if 'a' <= c && c <= 'z' {
		c -= 'a' - 'A'
	}
	return c
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		c += 'a' - 'A'
	}
	return c
}

// hasPrefixFold reports whether s starts with the already lowercase word, ignoring
// ASCII case.
func hasPrefixFold(s, lowerWord string) bool {
	if len(s) < len(lowerWord) {
		return false
	}
	for i := 0; i < len(lowerWord); i++ {
		if lowerASCII(s[i]) != lowerWord[i] {
			return false
		}
	}
	return true
}
