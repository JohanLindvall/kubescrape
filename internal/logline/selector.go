// SPDX-License-Identifier: MIT

// Package logline is the log-line matching and field-extraction DSL shared by the
// log-metrics engine (internal/metrics) and the keep/drop log rules: label
// selectors, the LineFilter, and single-pass JSON/logfmt extraction of exactly the
// keys the rules reference.
package logline

import (
	"fmt"
	"math/bits"
	"regexp"
	"strings"

	"github.com/JohanLindvall/haste/rapidhash"
)

// Selectors matches a line against a conjunction of label selectors: exact
// (key=value / key!=value) or a regex against the value. Both are spelled the same
// and told apart by the input list; there is no =~ operator, so "key=~re" compiles
// to a pattern beginning with '~'.
type Selectors struct {
	exact []exactSelector
	regex []regexSelector
}

type exactSelector struct {
	label, value string
	hash         uint64
	want         bool // false for a negated (!=) selector
}

type regexSelector struct {
	label string
	re    *regexp.Regexp
	hash  uint64
	want  bool
}

// MatchContext memoizes selector outcomes for one line, so metrics sharing a
// selector evaluate it once. Reset it per line.
//
// It is an open-addressed table keyed by selector hash: a linear search would be
// quadratic in the selectors per line. Slots carry the generation that wrote them,
// so Reset is one increment, and a pooled context stops allocating once warm.
type MatchContext struct {
	slots []memoSlot // power-of-two length; nil until the first Store
	gen   uint32     // this line's stamp; a slot stamped otherwise is empty
	n     int        // slots stamped with gen
}

type memoSlot struct {
	hash uint64
	gen  uint32
	hit  bool
}

const minMemoSlots = 16

func (c *MatchContext) Reset() {
	c.n = 0
	c.gen++
	if c.gen == 0 {
		// After a wrap, a slot stamped 2^32 lines ago would read as current.
		clear(c.slots)
		c.gen = 1
	}
}

// Cached returns the memoized result for hash, if known. Two calls with Store,
// rather than one taking a func, to avoid a closure per selector per line.
func (c *MatchContext) Cached(hash uint64) (result, known bool) {
	if c.n == 0 {
		return false, false
	}
	// At most half full, so the probe always reaches an empty slot.
	mask := uint64(len(c.slots) - 1)
	for i := hash & mask; ; i = (i + 1) & mask {
		s := &c.slots[i]
		if s.gen != c.gen {
			return false, false
		}
		if s.hash == hash {
			return s.hit, true
		}
	}
}

// Store records a selector's result under its hash for the rest of the line.
func (c *MatchContext) Store(hash uint64, result bool) {
	s, known := c.slot(hash)
	if !known {
		c.claim(s, hash)
	}
	s.hit = result
}

// slot returns the slot holding hash or, with known false, the empty slot it
// belongs in, which the caller must claim before the next slot call. It grows the
// table first, so the pointer stays valid for that insertion.
func (c *MatchContext) slot(hash uint64) (s *memoSlot, known bool) {
	if c.gen == 0 {
		c.gen = 1 // used without a Reset; 0 marks an empty slot
	}
	if 2*(c.n+1) > len(c.slots) {
		c.grow()
	}
	// pairHash ends in an avalanche, so the low bits need no further mix.
	mask := uint64(len(c.slots) - 1)
	for i := hash & mask; ; i = (i + 1) & mask {
		s = &c.slots[i]
		if s.gen != c.gen {
			return s, false
		}
		if s.hash == hash {
			return s, true
		}
	}
}

// claim stamps the empty slot slot returned for hash as this line's.
func (c *MatchContext) claim(s *memoSlot, hash uint64) {
	s.hash, s.gen = hash, c.gen
	c.n++
}

func (c *MatchContext) grow() {
	old := c.slots
	c.slots = make([]memoSlot, max(minMemoSlots, 2*len(old)))
	mask := uint64(len(c.slots) - 1)
	for _, s := range old {
		if s.gen != c.gen {
			continue
		}
		i := s.hash & mask
		for c.slots[i].gen == c.gen {
			i = (i + 1) & mask
		}
		c.slots[i] = s
	}
}

// LabelKeys returns the label names the selectors read, repeats included.
func (s *Selectors) LabelKeys() []string {
	keys := make([]string, 0, len(s.exact)+len(s.regex))
	for _, sel := range s.exact {
		keys = append(keys, sel.label)
	}
	for _, sel := range s.regex {
		keys = append(keys, sel.label)
	}
	return keys
}

// Match reports whether every selector holds for the given label lookup.
func (s *Selectors) Match(lookup func(string) string, ctx *MatchContext) bool {
	for i := range s.exact {
		sel := &s.exact[i]
		m, known := ctx.slot(sel.hash)
		if !known {
			ctx.claim(m, sel.hash)
			m.hit = lookup(sel.label) == sel.value
		}
		if m.hit != sel.want {
			return false
		}
	}
	for i := range s.regex {
		sel := &s.regex[i]
		m, known := ctx.slot(sel.hash)
		if !known {
			ctx.claim(m, sel.hash)
			m.hit = sel.re.MatchString(lookup(sel.label))
		}
		if m.hit != sel.want {
			return false
		}
	}
	return true
}

// ParseSelectors compiles exact and regex selector strings ("label=value" or
// "label!=value") into a Selectors. Empty inputs match everything.
//
// An exact value may spell a backslash or double quote as \\ and \". A regex value
// goes to RE2 untouched: unescaping would turn `C:\\data` into `C:\data`, where \d
// is a digit class.
func ParseSelectors(exact, regex []string) (*Selectors, error) {
	set := &Selectors{}
	for _, in := range exact {
		label, expr, want, hash, err := parseSelector(in, false)
		if err != nil {
			return nil, err
		}
		set.exact = append(set.exact, exactSelector{label: label, value: expr, want: want, hash: hash})
	}
	for _, in := range regex {
		label, expr, want, hash, err := parseSelector(in, true)
		if err != nil {
			return nil, err
		}
		re, err := regexp.Compile(expr)
		if err != nil {
			return nil, fmt.Errorf("invalid regex selector %q: %w", in, err)
		}
		// The same text as exact and as regex tests different things, so the two
		// must not share a memo slot.
		hash = pairHash(hash, regexSelectorKind)
		set.regex = append(set.regex, regexSelector{label: label, re: re, want: want, hash: hash})
	}
	return set, nil
}

// parseSelector splits a selector into its parts; want is false when negated.
//
// It refuses an empty label, which would resolve to "" and could match every line
// (a drop rule would then discard the whole stream), and a '!' without '='.
func parseSelector(in string, regex bool) (label, expr string, want bool, hash uint64, err error) {
	i := strings.IndexAny(in, "!=")
	if i <= 0 {
		return "", "", false, 0, fmt.Errorf("invalid selector %q (want label=value or label!=value)", in)
	}
	label = in[:i]
	want = in[i] == '='
	rest := in[i+1:]
	if !want {
		var found bool
		if rest, found = strings.CutPrefix(rest, "="); !found {
			return "", "", false, 0, fmt.Errorf("invalid selector %q ('!' must be followed by '=')", in)
		}
	}
	expr = rest
	if !regex {
		expr = unescapeSelector(rest)
	}
	// Hash separately: joined text would let "a\nb"="c" and "a"="b\nc" share a
	// memo slot.
	hash = pairHash(rapidhash.Sum64String(label), rapidhash.Sum64String(expr))
	return label, expr, want, hash, nil
}

const regexSelectorKind = 0x9e3779b97f4a7c15

// unescapeSelector decodes \\ and \" in one left-to-right pass; two sequential
// replacements would decode `\\"` to `"`. Any other escape is verbatim.
func unescapeSelector(s string) string {
	i := strings.IndexByte(s, '\\')
	if i < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	b.WriteString(s[:i])
	for ; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && (s[i+1] == '\\' || s[i+1] == '"') {
			i++
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// pairHash folds two hashes into a memo key with an avalanche finish. It is
// independent of internal/metrics' series hash.
func pairHash(h1, h2 uint64) uint64 {
	const (
		prime1 uint64 = 11400714785074694791
		prime2 uint64 = 14029467366897019727
		prime5 uint64 = 2870177450012600261
	)
	h := prime5 + h1*prime1 + bits.RotateLeft64(h2, 29)*prime2
	h ^= h >> 33
	h *= prime2
	h ^= h >> 29
	h *= prime1
	h ^= h >> 32
	return h
}
