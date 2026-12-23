// SPDX-License-Identifier: MIT

package kubemeta

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"
	"unicode/utf8"
)

// CompileRelabelRegex compiles a relabel rule's regex with Prometheus
// semantics: FULLY ANCHORED, and the empty regex meaning Prometheus' default
// "(.*)".
//
// It is the one spelling of that wrap for the two doors that must agree on it:
// the metadata service validates a monitor's keep/drop rules at the parse door
// (internal/servicemonitors) and the agent compiles the same RelabelRule it is
// served (internal/agent/promscrape). The wrap is not cosmetic — "a)|(b" does
// not compile on its own and DOES compile as "^(?:a)|(b)$" — so a door that
// checked the bare regex would admit a rule the other door refuses, or the
// reverse.
//
// It refuses a regex over MaxRelabelRegexCost BEFORE compiling it (see
// RelabelRegexCost), with an error wrapping ErrRelabelRegexTooLarge: the
// parse door's validation is exactly RelabelRegexCost, so the two doors also
// agree on what is too large, and the agent never pays the compile the
// metadata service refused to serve.
func CompileRelabelRegex(regex string) (*regexp.Regexp, error) {
	if _, err := RelabelRegexCost(regex); err != nil {
		return nil, err
	}
	return regexp.Compile(anchoredRelabelRegex(regex))
}

func anchoredRelabelRegex(regex string) string {
	if regex == "" {
		regex = "(.*)"
	}
	return "^(?:" + regex + ")$"
}

// MaxRelabelRegexCost bounds what ONE relabel regex may cost, in the units
// RelabelRegexCost measures. It is twice what an 8 KiB metric-name allowlist —
// the legitimately-large shape, one `keep` with a long alternation — measures
// (~8k), so the bound binds on the shapes whose cost is NOT proportional to
// their text and on nothing an operator writes on purpose. At the bound a
// compile costs a few milliseconds and a few megabytes allocated; the refused
// shapes cost seconds and hundreds of megabytes (see RelabelRegexCost).
const MaxRelabelRegexCost = 16 << 10

// ErrRelabelRegexTooLarge is wrapped by the error RelabelRegexCost and
// CompileRelabelRegex return for a regex over MaxRelabelRegexCost, so a caller
// can tell "too large" (shrink it) from "not a regex" (fix it).
var ErrRelabelRegexTooLarge = errors.New("relabel regex is too large to compile")

// RelabelRegexCost reports what compiling and holding a relabel regex would
// cost, WITHOUT compiling it: the same anchored wrap and the same flags as
// CompileRelabelRegex, and — since a parse is where every regexp.Compile error
// comes from (syntax.Compile cannot fail) — the same verdict on whether it is
// a regex at all. A regex over MaxRelabelRegexCost returns an error wrapping
// ErrRelabelRegexTooLarge.
//
// The bound exists because a regex's cost is not proportional to its text, and
// its text is all a byte ceiling can see. Go's regexp spends it in three places,
// each measured on an 8 KiB regex (inside every byte ceiling a relabel chain
// has), and the unit — roughly one compiled instruction, or one rune-range
// step of the parser — charges each:
//
//   - COMPILE, through counted repetition: `a{1000}` repeated 1170 times
//     compiles to ~1.17M instructions — ~0.5-0.9 s, ~350 MB allocated and
//     ~52 MB RETAINED per compiled regex. Measured after the parse, by walking
//     the tree the way the compiler's own size check does (repetition
//     multiplies, nothing is expanded).
//   - PARSE, through case-folded class ranges: under (?i) every rune of a
//     class range is folded one at a time, so 500 copies of the 13-byte
//     `[B-\x{1E942}]` cost ~2.5 s.
//   - PARSE, through Unicode classes: each \p or \P appends a whole Unicode
//     table, so one class holding 2700 of them costs ~250 ms and ~80 MB.
//
// parseCost estimates the last two from the text, so such a regex is refused
// without being parsed.
func RelabelRegexCost(regex string) (int, error) {
	src := anchoredRelabelRegex(regex)
	cost := parseCost(src)
	if cost > MaxRelabelRegexCost {
		return cost, fmt.Errorf("%w (limit %d)", ErrRelabelRegexTooLarge, MaxRelabelRegexCost)
	}
	re, err := syntax.Parse(src, syntax.Perl)
	if err != nil {
		return 0, err
	}
	var ranges int
	size := progCost(re, MaxRelabelRegexCost, &ranges)
	cost = max(cost, size+ranges)
	if cost > MaxRelabelRegexCost {
		return cost, fmt.Errorf("%w (limit %d)", ErrRelabelRegexTooLarge, MaxRelabelRegexCost)
	}
	return cost, nil
}

const (
	// unicodeClassCharge is at least the ranges the parser appends for any \p
	// class; TestUnicodeClassChargeCoversEveryTable holds it there.
	unicodeClassCharge = 2048
	// The runes the parser folds one at a time (regexp/syntax minFold, maxFold).
	minFold = 0x0041
	maxFold = 0x1e943
)

// parseCost estimates from src's text what parsing it costs. It ignores
// context, so it can refuse an unusual valid regex but never misses a wide
// folded range: one needs an upper bound, right after a '-', that is a
// non-ASCII rune or a \x escape. Narrower ranges are bounded by the text's size.
func parseCost(src string) int {
	cost := len(src) + unicodeClassCharge*(strings.Count(src, `\p`)+strings.Count(src, `\P`))
	class := strings.IndexByte(src, '[')
	if class < 0 || !mayFoldCase(src) {
		return cost
	}
	for _, hi := range strings.Split(src[class:], "-")[1:] {
		if strings.HasPrefix(hi, `\x`) {
			cost += maxFold
		} else if r, _ := utf8.DecodeRuneInString(hi); r >= utf8.RuneSelf {
			cost += int(min(r, maxFold)) - minFold
		}
	}
	return cost
}

// mayFoldCase reports whether any `(?flags` group turns on case folding (i).
// Deliberately context-free — an `(?i` inside a class or a \Q…\E quote counts
// too — because over-charging is the safe direction.
func mayFoldCase(src string) bool {
	for i := 0; ; {
		j := strings.Index(src[i:], "(?")
		if j < 0 {
			return false
		}
		i += j + 2
		for ; i < len(src) && strings.IndexByte("imsU-", src[i]) >= 0; i++ {
			if src[i] == 'i' {
				return true
			}
		}
	}
}

// progCost is the size of the program re compiles to, by the arithmetic of
// regexp/syntax's own size check (calcSize): repetition MULTIPLIES its
// operand's size rather than being expanded, so the walk is linear in the tree
// however large the program. It saturates just past limit so no product can
// overflow. Every character class's range count is added to ranges — once per
// class NODE, since the compiled copies of a repeated class share its ranges.
func progCost(re *syntax.Regexp, limit int, ranges *int) int {
	sat := func(n int) int { return min(n, limit+1) }
	var size int
	switch re.Op {
	case syntax.OpLiteral:
		size = len(re.Rune)
	case syntax.OpCharClass:
		*ranges = sat(*ranges + len(re.Rune)/2)
		size = 1
	case syntax.OpCapture, syntax.OpStar:
		size = 2 + progCost(re.Sub[0], limit, ranges)
	case syntax.OpPlus, syntax.OpQuest:
		size = 1 + progCost(re.Sub[0], limit, ranges)
	case syntax.OpConcat, syntax.OpAlternate:
		for _, sub := range re.Sub {
			size = sat(size + progCost(sub, limit, ranges))
		}
		if re.Op == syntax.OpAlternate && len(re.Sub) > 1 {
			size += len(re.Sub) - 1
		}
	case syntax.OpRepeat:
		sub := progCost(re.Sub[0], limit, ranges)
		switch {
		case re.Max == -1 && re.Min == 0:
			size = 2 + sub
		case re.Max == -1:
			size = 1 + re.Min*sub
		default:
			size = re.Max*sub + re.Max - re.Min
		}
	}
	return sat(max(1, size))
}
