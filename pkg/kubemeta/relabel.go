// SPDX-License-Identifier: MIT

package kubemeta

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"unicode/utf8"

	"github.com/JohanLindvall/kubescrape/pkg/regexcost"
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
	src := anchoredRelabelRegex(regex)
	tree, _, err := parseRelabelRegex(src)
	if err != nil {
		return nil, err
	}
	re, _, err := regexcost.Compile(src, tree)
	return re, err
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

var errOverRelabelCost = fmt.Errorf("%w (limit %d)", ErrRelabelRegexTooLarge, MaxRelabelRegexCost)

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
//     `[B-\x{1E942}]` cost ~2.5 s. Ranges that end in ASCII are not charged:
//     they hold few letters, so the text's size bounds them.
//   - PARSE, through Unicode classes: each \p or \P appends a whole Unicode
//     table, so one class holding 2700 of them costs ~250 ms and ~80 MB.
//
// regexcost.ParseCostFrom estimates the last two from the text, so such a regex
// is refused without being parsed.
//
// Go's one-pass program, which copies a class's ranges into every instruction,
// is not charged: regexcost.Compile avoids it when it would be large.
func RelabelRegexCost(regex string) (int, error) {
	_, cost, err := parseRelabelRegex(anchoredRelabelRegex(regex))
	return cost, err
}

func parseRelabelRegex(src string) (*syntax.Regexp, int, error) {
	parseCost := regexcost.ParseCostFrom(src, utf8.RuneSelf)
	if parseCost > MaxRelabelRegexCost {
		return nil, parseCost, errOverRelabelCost
	}
	tree, err := syntax.Parse(src, syntax.Perl)
	if err != nil {
		return nil, 0, err
	}
	cost := max(parseCost, regexcost.ProgramSize(tree, MaxRelabelRegexCost)+regexcost.ClassRanges(tree))
	if cost > MaxRelabelRegexCost {
		return nil, cost, errOverRelabelCost
	}
	return tree, cost, nil
}
