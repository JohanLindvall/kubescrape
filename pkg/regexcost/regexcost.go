// SPDX-License-Identifier: MIT

// Package regexcost bounds what a regular expression from an untrusted source
// may cost to parse, compile and retain, before that cost is paid.
//
// Call Parse, compare Insts with a limit of your own, then call Compile.
package regexcost

import (
	"regexp"
	"regexp/syntax"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// MaxParseCost is the most ParseCost that Parse accepts. Folded ranges that
	// reach it parse in about 10 ms. Text alone can take longer: 256 KB of
	// groups or operators about 50 ms, and of \w in one case-folded class about
	// 150 ms.
	MaxParseCost = 1 << 18

	// unicodeClassCharge is at least the ranges the parser appends for any \p
	// class; TestUnicodeClassChargeCoversEveryTable checks it.
	unicodeClassCharge = 2048
	// The runes the parser folds one at a time (regexp/syntax minFold, maxFold).
	minFold = 0x0041
	maxFold = 0x1e943
	// rangesPerInst is how many rune ranges weigh as much as one instruction.
	rangesPerInst = 4
	// maxOnePassRanges is the most rune ranges Compile lets a one-pass program
	// hold. The worst pattern measured just under it retains 210 KiB in all
	// (TestLargestKeptOnePassProgramRetainsLittle).
	maxOnePassRanges = 8 << 10
)

// Parse parses pattern with the flags regexp.Compile uses. A pattern over
// MaxParseCost is refused unparsed, with a *syntax.Error of code ErrLarge.
func Parse(pattern string) (*syntax.Regexp, error) {
	if ParseCost(pattern) > MaxParseCost {
		return nil, &syntax.Error{Code: syntax.ErrLarge, Expr: pattern}
	}
	return syntax.Parse(pattern, syntax.Perl)
}

// Compile compiles pattern, whose Parse result is tree. For an anchored pattern
// Go may also build a one-pass program, which matches faster but copies rune
// ranges into its instructions. Over maxOnePassRanges of them an empty group
// goes before the pattern, since Go builds that program only when the first
// instruction is ^.
//
// source is pattern as re retains it, so that a cache keyed by it holds the text
// once.
func Compile(pattern string, tree *syntax.Regexp) (re *regexp.Regexp, source string, err error) {
	text := pattern
	if startsAnchored(tree) && onePassRanges(tree) > maxOnePassRanges {
		// Not (?:)(?:pattern): an unterminated \Q would swallow the parenthesis.
		text = "(?:)" + pattern
	}
	if re, err = regexp.Compile(text); err != nil {
		return nil, "", err
	}
	return re, text[len(text)-len(pattern):], nil
}

func startsAnchored(re *syntax.Regexp) bool {
	for len(re.Sub) > 0 {
		re = re.Sub[0]
	}
	return re.Op == syntax.OpBeginText
}

// onePassRanges estimates how many rune ranges Go's one-pass program for re
// holds (regexp/onepass.go, makeOnePass).
func onePassRanges(re *syntax.Regexp) int {
	return onePass(re).total
}

// onePassSize describes the one-pass instructions of one subexpression. A rune
// instruction holds its own ranges. Every other instruction holds the ranges
// that may come next, which for the last ones are those of whatever follows.
type onePassSize struct {
	first    int  // ranges that may come first
	total    int  // ranges held, without those of whatever follows
	copies   int  // instructions that also hold the ranges of whatever follows
	nullable bool // matches the empty string
}

func onePass(re *syntax.Regexp) onePassSize {
	switch re.Op {
	case syntax.OpLiteral:
		perRune := 1
		if re.Flags&syntax.FoldCase != 0 {
			perRune = 4 // no rune has more case variants
		}
		return onePassSize{first: perRune, total: perRune * len(re.Rune)}
	case syntax.OpCharClass:
		return onePassSize{first: len(re.Rune) / 2, total: len(re.Rune) / 2}
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		return onePassSize{first: 2, total: 2}
	case syntax.OpCapture:
		s := onePass(re.Sub[0])
		s.total += s.first
		s.copies += 1 + oneIf(s.nullable)
		return s
	case syntax.OpConcat:
		s := onePassSize{nullable: true}
		for _, sub := range re.Sub {
			s = s.then(onePass(sub))
		}
		return s
	case syntax.OpAlternate:
		s := onePass(re.Sub[0])
		for _, sub := range re.Sub[1:] {
			next := onePass(sub)
			s.first += next.first
			s.total += next.total + s.first
			s.nullable = s.nullable || next.nullable
			s.copies += next.copies + oneIf(s.nullable)
		}
		return s
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest:
		s := onePass(re.Sub[0]).choice()
		s.nullable = s.nullable || re.Op != syntax.OpPlus
		return s
	case syntax.OpRepeat:
		if re.Max == 0 {
			return onePassSize{copies: 1, nullable: true}
		}
		s := onePass(re.Sub[0])
		n := max(re.Min, re.Max, 1)
		if re.Min != re.Max {
			s = s.choice() // each optional copy, or the final loop
			s.nullable = s.nullable || re.Min == 0
			s.total *= n
			s.copies *= n
			return s
		}
		s.total = n*s.total + (n-1)*s.copies*s.first
		if s.nullable {
			s.copies *= n
		}
		return s
	default: // empty-width
		return onePassSize{copies: 1, nullable: true}
	}
}

// then is s followed by next.
func (s onePassSize) then(next onePassSize) onePassSize {
	s.total += next.total + s.copies*next.first
	if s.nullable {
		s.first += next.first
	}
	if next.nullable {
		s.copies += next.copies
	} else {
		s.copies = next.copies
	}
	s.nullable = s.nullable && next.nullable
	return s
}

// choice is s behind one instruction that enters, repeats or skips it.
func (s onePassSize) choice() onePassSize {
	s.total += s.first + s.copies*s.first
	s.copies++
	return s
}

func oneIf(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ParseCost estimates from pattern's text what parsing it costs, in steps of
// roughly one rune range each (about 40 ns). Two shapes cost far more than their
// text: a \p class appends a whole Unicode table, and under (?i) every rune of a
// class range is folded on its own.
//
// It does not track groups or the end of a class, so it can charge for text the
// parser reads as a literal.
func ParseCost(pattern string) int {
	return ParseCostFrom(pattern, 0)
}

// ParseCostFrom is ParseCost without the charge for folded ranges that end
// below minHi. With utf8.RuneSelf that leaves out at most 63 runes per range,
// for a caller that bounds the text's length instead.
func ParseCostFrom(pattern string, minHi rune) int {
	cost := len(pattern)
	folds := mayFoldCase(pattern)
	inClass := false
	var beforePrev, prev rune
	prevIsDash := false
	for len(pattern) > 0 {
		r, n := nextRune(pattern)
		token := pattern[:n]
		pattern = pattern[n:]
		switch token {
		case `\p`, `\P`:
			cost += unicodeClassCharge
		case "[":
			inClass = true
		}
		if folds && inClass && prevIsDash && r >= minHi {
			cost += foldedRunes(beforePrev, r)
		}
		beforePrev, prev, prevIsDash = prev, r, token == "-"
	}
	return cost
}

// foldedRunes is how many runes of lo-hi the parser folds one at a time.
func foldedRunes(lo, hi rune) int {
	if lo <= minFold && hi >= maxFold {
		return 0 // the parser takes such a range whole
	}
	return max(0, int(min(hi, maxFold)-max(lo, minFold))+1)
}

// nextRune reads the rune at the start of s, which may be escaped, and its
// length. An escape without a numeric value reads as the character after the
// backslash.
func nextRune(s string) (rune, int) {
	if s[0] != '\\' || len(s) == 1 {
		return utf8.DecodeRuneInString(s)
	}
	// The parser rejects \b in a class, the only place a bound matters.
	const fromBell = "abtnvfr"
	switch c := s[1]; {
	case c >= '0' && c <= '7':
		r, n := number(s[1:], 8, 3)
		return r, 1 + n
	case strings.IndexByte(fromBell, c) >= 0:
		return '\a' + rune(strings.IndexByte(fromBell, c)), 2
	case c == 'x' && len(s) > 2 && s[2] == '{':
		if r, n := number(s[3:], 16, len(s)); n > 0 && 3+n < len(s) && s[3+n] == '}' {
			return r, 3 + n + 1
		}
	case c == 'x':
		if r, n := number(s[2:], 16, 2); n == 2 {
			return r, 2 + n
		}
	}
	r, n := utf8.DecodeRuneInString(s[1:])
	return r, 1 + n
}

// number reads up to maxDigits leading digits of s, and how many there were.
// The value stops growing past unicode.MaxRune, which the parser refuses.
func number(s string, base rune, maxDigits int) (value rune, n int) {
	for n < len(s) && n < maxDigits {
		d := digit(s[n])
		if d >= base {
			break
		}
		value = min(value*base+d, unicode.MaxRune+1)
		n++
	}
	return value, n
}

func digit(c byte) rune {
	switch {
	case c >= '0' && c <= '9':
		return rune(c - '0')
	case c >= 'a' && c <= 'f':
		return rune(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return rune(c-'A') + 10
	}
	return unicode.MaxRune
}

// mayFoldCase reports whether any `(?flags` group turns on case folding. It
// ignores context, so an `(?i` inside a class or a quote counts too.
func mayFoldCase(s string) bool {
	for i := 0; i+1 < len(s); i++ {
		if s[i] != '(' || s[i+1] != '?' {
			continue
		}
		for i += 2; i < len(s); i++ {
			switch s[i] {
			case 'i':
				return true
			case 'm', 's', 'U', '-':
				continue
			}
			i-- // the outer loop looks at this byte again
			break
		}
	}
	return false
}

// Insts estimates the size of re's compiled program, in instructions, without
// expanding anything: its ProgramSize, plus each character class's rune ranges
// at a quarter of an instruction. The result saturates at limit+1.
func Insts(re *syntax.Regexp, limit int) int {
	return min(ProgramSize(re, limit)+classRanges(re, rangesPerInst), limit+1)
}

// ClassRanges is how many rune ranges re's character classes hold. A repeated
// class counts once: the copies a repeat makes share its ranges.
func ClassRanges(re *syntax.Regexp) int {
	return classRanges(re, 1)
}

func classRanges(re *syntax.Regexp, perUnit int) int {
	if re.Op == syntax.OpCharClass {
		return len(re.Rune) / 2 / perUnit
	}
	n := 0
	for _, sub := range re.Sub {
		n += classRanges(sub, perUnit)
	}
	return n
}

// ProgramSize estimates how many instructions re compiles to, by the arithmetic
// of regexp/syntax's own size check.
//
// The result saturates at limit+1. limit must be far below math.MaxInt/1000,
// since a repeat multiplies by up to 1000 before the result is cut.
func ProgramSize(re *syntax.Regexp, limit int) int {
	var size int
	switch re.Op {
	case syntax.OpLiteral:
		size = len(re.Rune)
	case syntax.OpCapture, syntax.OpStar:
		size = 2 + ProgramSize(re.Sub[0], limit)
	case syntax.OpPlus, syntax.OpQuest:
		size = 1 + ProgramSize(re.Sub[0], limit)
	case syntax.OpConcat, syntax.OpAlternate:
		for _, sub := range re.Sub {
			if size += ProgramSize(sub, limit); size > limit {
				return limit + 1
			}
		}
		if re.Op == syntax.OpAlternate && len(re.Sub) > 1 {
			size += len(re.Sub) - 1
		}
	case syntax.OpRepeat:
		sub := ProgramSize(re.Sub[0], limit)
		if sub > limit {
			return limit + 1
		}
		switch {
		case re.Max == -1 && re.Min == 0:
			size = 2 + sub // x*
		case re.Max == -1:
			size = 1 + re.Min*sub // xxx+
		default:
			size = re.Max*sub + (re.Max - re.Min) // x{2,5} = xx(x(x(x)?)?)?
		}
	}
	return min(max(1, size), limit+1)
}
