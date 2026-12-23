// SPDX-License-Identifier: MIT

package logline

import (
	"math"
	"testing"
)

func TestLineFilter(t *testing.T) {
	t.Parallel()
	f, err := NewLineFilter([]LineRule{
		{Action: "keep", MatchRegexp: []string{"__line__=KEEPME"}},
		{Action: "drop", Match: []string{"__severity__=debug"}},
		{Action: "drop", MatchRegexp: []string{"level=(debug|trace)"}}, // via line fields
	})
	if err != nil {
		t.Fatal(err)
	}
	sev := func(s string) func(string) string {
		return func(k string) string {
			if k == "__severity__" {
				return s
			}
			return ""
		}
	}
	if f.Keep(sev("debug"), "something") {
		t.Error("debug severity must drop")
	}
	if !f.Keep(sev("debug"), "KEEPME anyway") {
		t.Error("earlier keep rule must win over the drop")
	}
	if !f.Keep(sev("info"), "fine") {
		t.Error("no match must keep")
	}
	if f.Keep(nil, `{"level":"trace","msg":"x"}`) {
		t.Error("line-field selector must drop")
	}
	if !f.Keep(nil, `{"level":"warn","msg":"x"}`) {
		t.Error("non-matching line-field must keep")
	}

	var nilf *LineFilter
	if !nilf.Keep(nil, "x") {
		t.Error("nil filter must keep")
	}
}

func TestLineFilterSample(t *testing.T) {
	t.Parallel()
	f, err := NewLineFilter([]LineRule{
		{Action: "keep", MatchRegexp: []string{"__line__=noisy"}, Sample: 0.25},
	})
	if err != nil {
		t.Fatal(err)
	}
	kept := 0
	for range 100 {
		if f.Keep(nil, "noisy line") {
			kept++
		}
	}
	if kept != 25 {
		t.Errorf("kept = %d, want 25 (deterministic 1-in-4)", kept)
	}
	if !f.Keep(nil, "quiet line") {
		t.Error("non-matching line must keep")
	}
}

// sample is an exact fraction, not rounded to every Nth line. A reciprocal keeps the first
// line and then every Nth.
func TestLineFilterSampleKeepsExactlyTheFraction(t *testing.T) {
	t.Parallel()
	const lines = 10_000
	run := func(t *testing.T, sample float64) []bool {
		t.Helper()
		f, err := NewLineFilter([]LineRule{{Action: "keep", MatchRegexp: []string{"__line__=noisy"}, Sample: sample}})
		if err != nil {
			t.Fatal(err)
		}
		kept := make([]bool, lines)
		for i := range kept {
			kept[i] = f.Keep(nil, "noisy line")
		}
		return kept
	}
	for _, sample := range []float64{0.1, 0.25, 0.4, 0.5, 0.6, 0.66, 0.7, 0.75, 0.9, 0.999, 1} {
		kept := run(t, sample)
		n := 0
		for _, k := range kept {
			if k {
				n++
			}
		}
		if want := int(math.Round(sample * lines)); n != want {
			t.Errorf("sample %v kept %d of %d lines, want %d", sample, n, lines, want)
		}
		// Spread evenly: every window of 100 lines holds the fraction to within one line.
		for start := 0; start+100 <= lines; start += 100 {
			w := 0
			for _, k := range kept[start : start+100] {
				if k {
					w++
				}
			}
			if d := float64(w) - sample*100; d < -1 || d > 1 {
				t.Fatalf("sample %v kept %d of lines [%d, %d)", sample, w, start, start+100)
			}
		}
	}
	// Reciprocals keep the first line, then every Nth.
	for _, every := range []int{2, 4, 5, 10, 100} {
		kept := run(t, 1/float64(every))
		for i, k := range kept {
			if k != (i%every == 0) {
				t.Fatalf("sample 1/%d: line %d kept=%v, the old rule kept=%v", every, i, k, i%every == 0)
			}
		}
	}
}

func TestLineFilterValidation(t *testing.T) {
	t.Parallel()
	if _, err := NewLineFilter([]LineRule{{Action: "nope", Match: []string{"a=b"}}}); err == nil {
		t.Error("bad action must error")
	}
	if _, err := NewLineFilter([]LineRule{{Action: "drop"}}); err == nil {
		t.Error("empty match must error")
	}
	if _, err := NewLineFilter([]LineRule{{Action: "drop", Match: []string{"a=b"}, Sample: 0.5}}); err == nil {
		t.Error("sample on drop must error")
	}
	if _, err := NewLineFilter([]LineRule{{Action: "keep", Match: []string{"a=b"}, Sample: 1.5}}); err == nil {
		t.Error("sample > 1 must error")
	}
	if f, err := NewLineFilter(nil); err != nil || f != nil {
		t.Errorf("empty rules = %v, %v; want nil, nil", f, err)
	}
}

// The severity resolves only through the caller's lookup: a `__severity__` in a tenant's
// line must not answer an operator's rule.
func TestSeverityIsNeverResolvedFromTheLine(t *testing.T) {
	t.Parallel()
	f, err := NewLineFilter([]LineRule{
		{Action: "drop", Match: []string{SeverityKey + "=debug"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// No severity on the record, and the line must not supply one.
	for _, line := range []string{
		`{"` + SeverityKey + `":"debug","msg":"hi"}`,
		SeverityKey + `=debug msg=hi`,
	} {
		if !f.Keep(nil, line) {
			t.Errorf("line %q must keep: the body cannot forge a severity", line)
		}
	}
	sev := func(k string) string {
		if k == SeverityKey {
			return "debug"
		}
		return ""
	}
	if f.Keep(sev, `{"msg":"hi"}`) {
		t.Error("a record whose severity IS debug must drop")
	}
	// A non-matching severity is not overridden by the body.
	info := func(k string) string {
		if k == SeverityKey {
			return "info"
		}
		return ""
	}
	if !f.Keep(info, `{"`+SeverityKey+`":"debug","msg":"hi"}`) {
		t.Error("the record's own severity must win over the body")
	}
	// A rule set selecting only on the severity never parses the line.
	if !f.keys.Empty() {
		t.Errorf("KeyIndex = %v, want empty: %s is not a line field", f.keys.keys, SeverityKey)
	}
}
