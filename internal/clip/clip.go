// SPDX-License-Identifier: MIT

// Package clip cuts a string to a byte bound on a rune boundary, for log lines,
// error strings and diagnostic documents.
//
// Two hot paths keep their own cut: internal/metrics' truncLabelCut keeps invalid
// bytes when there is no rune boundary, and internal/agent/cumagg's Retain copies
// so that a label does not pin the string it was cut from.
package clip

import "unicode/utf8"

// Runes cuts s to at most n bytes, backing off to a rune boundary, so the result
// is valid UTF-8 whenever s is. A string within the bound is returned as is.
func Runes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Marked is Runes with mark appended when s was cut. The mark is not counted
// against n.
func Marked(s string, n int, mark string) string {
	if len(s) <= n {
		return s
	}
	return Runes(s, n) + mark
}

// Ellipsis is Marked with "…".
func Ellipsis(s string, n int) string { return Marked(s, n, "…") }
