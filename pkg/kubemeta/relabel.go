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
// semantics: fully anchored, with the empty regex meaning "(.*)".
//
// Validate a rule with this or RelabelRegexCost, never with the bare regex:
// "a)|(b" does not compile on its own but does once anchored. A regex over
// MaxRelabelRegexCost is refused BEFORE compiling, with an error wrapping
// ErrRelabelRegexTooLarge.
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

// MaxRelabelRegexCost bounds what one relabel regex may cost, in
// RelabelRegexCost's units. It is twice what an 8 KiB metric-name allowlist,
// the legitimately large shape, measures.
const MaxRelabelRegexCost = 16 << 10

// ErrRelabelRegexTooLarge is wrapped by the error RelabelRegexCost and
// CompileRelabelRegex return for a regex over MaxRelabelRegexCost, to tell "too
// large" from "not a regex".
var ErrRelabelRegexTooLarge = errors.New("relabel regex is too large to compile")

var errOverRelabelCost = fmt.Errorf("%w (limit %d)", ErrRelabelRegexTooLarge, MaxRelabelRegexCost)

// RelabelRegexCost reports what compiling and holding a relabel regex would
// cost, WITHOUT compiling it, and gives the same verdict as CompileRelabelRegex
// on whether it is valid. A regex over MaxRelabelRegexCost returns an error
// wrapping ErrRelabelRegexTooLarge.
//
// A regex's cost does not follow from its length. The unit is roughly one
// compiled instruction or one rune-range step of the parser, and three things
// are charged:
//
//   - Counted repetition, which multiplies the compiled program: 8 KiB of
//     `a{1000}` compiles to ~1.17M instructions.
//   - Case-folded class ranges, which the parser folds rune by rune. Ranges
//     ending in ASCII are not charged.
//   - Unicode classes (\p, \P), each of which appends a whole table.
//
// The last two are estimated from the text, so that such a regex is refused
// without being parsed. Go's one-pass program is not charged, so compile with
// CompileRelabelRegex, which avoids a large one.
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
