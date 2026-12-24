// SPDX-License-Identifier: MIT

package logline

import (
	"fmt"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func TestParseSelectors(t *testing.T) {
	t.Parallel()
	lookup := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	set, err := ParseSelectors(
		[]string{"level=error", "env!=dev"},
		[]string{"msg=timeout"},
	)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		vals map[string]string
		want bool
	}{
		{"all match", map[string]string{"level": "error", "env": "prod", "msg": "read timeout"}, true},
		{"exact miss", map[string]string{"level": "info", "env": "prod", "msg": "read timeout"}, false},
		{"negation excludes", map[string]string{"level": "error", "env": "dev", "msg": "timeout"}, false},
		{"regex miss", map[string]string{"level": "error", "env": "prod", "msg": "ok"}, false},
	}
	for _, c := range cases {
		var ctx MatchContext
		if got := set.Match(lookup(c.vals), &ctx); got != c.want {
			t.Errorf("%s: match = %v, want %v", c.name, got, c.want)
		}
	}

	if _, err := ParseSelectors([]string{"bogus"}, nil); err == nil {
		t.Error("selector without operator: want error")
	}
}

func TestEmptySelectorsMatchAll(t *testing.T) {
	t.Parallel()
	set, err := ParseSelectors(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ctx MatchContext
	if !set.Match(func(string) string { return "" }, &ctx) {
		t.Error("empty selector set should match everything")
	}
}

// Leniency here is silent misbehaviour: "=" (empty label) would match every line, so a
// drop rule would discard the whole log stream; "!" would never match; "a!b" would read as
// a != "b".
func TestParseSelectorRejectsMalformedGrammar(t *testing.T) {
	t.Parallel()
	for _, in := range []string{"=", "!", "=x", "!=x", "a!b", "!x=y"} {
		if _, err := ParseSelectors([]string{in}, nil); err == nil {
			t.Errorf("exact selector %q: want error", in)
		}
		if _, err := ParseSelectors(nil, []string{in}); err == nil {
			t.Errorf("regex selector %q: want error", in)
		}
	}
	// An empty value is legal: it matches an absent or empty label.
	if _, err := ParseSelectors([]string{"level="}, nil); err != nil {
		t.Errorf("empty value: %v", err)
	}
}

// Regex patterns are RE2 passed verbatim: unescaping `C:\\data` first would turn the
// literal into a digit class, `\d`.
func TestRegexSelectorsAreVerbatim(t *testing.T) {
	t.Parallel()
	set, err := ParseSelectors(nil, []string{`path=C:\\data`})
	if err != nil {
		t.Fatal(err)
	}
	match := func(v string) bool {
		var ctx MatchContext
		return set.Match(func(string) string { return v }, &ctx)
	}
	if !match(`C:\data`) {
		t.Error(`C:\\data must match the literal C:\data`)
	}
	if match("C:5ata") {
		t.Error(`C:\\data must not behave as a digit class`)
	}
}

// Unescaping is one left-to-right pass: in two passes the first can produce a \" that the
// second consumes.
func TestExactSelectorUnescapeSinglePass(t *testing.T) {
	t.Parallel()
	set, err := ParseSelectors([]string{`msg=a\\"b`}, nil)
	if err != nil {
		t.Fatal(err)
	}
	match := func(v string) bool {
		var ctx MatchContext
		return set.Match(func(string) string { return v }, &ctx)
	}
	if !match(`a\"b`) {
		t.Error(`a\\"b must decode to a\"b (backslash escape consumed, bare quote verbatim)`)
	}
	if match(`a"b`) {
		t.Error(`a\\"b must not double-decode to a"b`)
	}
}

// Hashes sharing their low bits (the index) must not shadow each other, and Reset must
// forget everything, including when the per-line stamp wraps.
func TestMatchContextMemoizesEveryHashUntilReset(t *testing.T) {
	t.Parallel()
	cached := func(c *MatchContext, hash uint64) (result, known bool) {
		s, known := c.slot(hash)
		return known && s.hit, known
	}
	store := func(c *MatchContext, hash uint64, result bool) {
		s, known := c.slot(hash)
		if !known {
			c.claim(s, hash)
		}
		s.hit = result
	}
	var c MatchContext
	c.Reset()
	const n = 1000
	// All hashes share their low 16 bits, so they probe from one slot.
	hash := func(i int) uint64 { return uint64(i+1)<<16 | 0x5a5a }
	for i := range n {
		if _, known := cached(&c, hash(i)); known {
			t.Fatalf("hash %d known before it was stored", i)
		}
		store(&c, hash(i), i%3 == 0)
	}
	for i := range n {
		got, known := cached(&c, hash(i))
		if !known || got != (i%3 == 0) {
			t.Fatalf("hash %d: (%v, %v), want (%v, true)", i, got, known, i%3 == 0)
		}
	}
	c.Reset()
	for i := range n {
		if _, known := cached(&c, hash(i)); known {
			t.Fatalf("hash %d survived Reset", i)
		}
	}
	// An entry written before the wrap must not read as current after it.
	var w MatchContext
	w.Reset() // stamp 1
	store(&w, hash(7), true)
	w.gen = ^uint32(0)
	w.Reset() // wraps back to stamp 1
	store(&w, hash(9), false)
	if _, known := cached(&w, hash(7)); known {
		t.Fatal("an entry from before the stamp's wrap reads as current")
	}
	if got, known := cached(&w, hash(9)); got || !known {
		t.Fatalf("hash 9 after the wrap: (%v, %v), want (false, true)", got, known)
	}
	// A context used without a Reset still memoizes.
	var fresh MatchContext
	store(&fresh, 0, true)
	if got, known := cached(&fresh, 0); !got || !known {
		t.Fatalf("un-Reset context: (%v, %v), want (true, true)", got, known)
	}
}

// memoRules builds n rule sets sharing a true first selector, each with its own false
// second one: n outcomes stored per line, and the shared one looked up n times.
func memoRules(tb testing.TB, n int) []*Selectors {
	tb.Helper()
	rules := make([]*Selectors, n)
	for i := range rules {
		s, err := ParseSelectors([]string{"ns=prod", fmt.Sprintf("app=a%d", i)}, nil)
		if err != nil {
			tb.Fatal(err)
		}
		rules[i] = s
	}
	return rules
}

func memoLookup(k string) string {
	if k == "ns" {
		return "prod"
	}
	return "other"
}

// The table grows only past the largest line it has seen.
func TestMatchContextIsAllocationFreeWhenWarm(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds allocations")
	}
	rules := memoRules(t, 200)
	var c MatchContext
	line := func() {
		c.Reset()
		for _, r := range rules {
			if r.Match(memoLookup, &c) {
				t.Fatal("no rule should match")
			}
		}
	}
	if got := testing.AllocsPerRun(100, line); got != 0 {
		t.Fatalf("allocs per line = %v, want 0", got)
	}
}

// The cost per rule must stay flat as the rule count grows.
func BenchmarkSelectorMemo(b *testing.B) {
	for _, n := range []int{10, 50, 200} {
		b.Run(fmt.Sprintf("rules=%d", n), func(b *testing.B) {
			rules := memoRules(b, n)
			var c MatchContext
			b.ReportAllocs()
			for b.Loop() {
				c.Reset()
				for _, r := range rules {
					r.Match(memoLookup, &c)
				}
			}
		})
	}
}
