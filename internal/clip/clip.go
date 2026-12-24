// SPDX-License-Identifier: MIT

// Package clip cuts a string to a byte bound on a rune boundary, for log lines,
// error strings, diagnostic documents and metric label values.
//
// Label is not Runes: when there is no rune boundary it keeps invalid bytes, because an
// empty label value would merge two series.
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

// LabelBytes bounds one metric label value. The cardinality caps count series, not
// bytes, and a value can be a whole log line or come from an unauthenticated sender.
const LabelBytes = 256

// Label cuts a label value to LabelBytes. The result keeps the whole of v alive; use
// RetainLabel for a value that is kept.
func Label(v string) string {
	if len(v) <= LabelBytes {
		return v
	}
	end := LabelBytes
	for end > 0 && !utf8.RuneStart(v[end]) {
		end--
	}
	if end == 0 {
		end = LabelBytes
	}
	return v[:end]
}

// RetainLabel is Label, with a copy when v is cut, so that the result does not pin v.
func RetainLabel(v string) string {
	if len(v) <= LabelBytes {
		return v
	}
	return string([]byte(Label(v))) // strings.Clone would exceed the inlining budget
}
