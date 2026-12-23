// SPDX-License-Identifier: MIT

package logline

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
)

// LineRule is one ordered keep/drop rule over log lines (the `rules` list of the
// logs config). Selector keys resolve against the caller's lookup (attributes and
// `__severity__`), then the line's own JSON/logfmt fields; `__line__` is the whole
// raw line.
type LineRule struct {
	// Action is "keep" or "drop".
	Action string `json:"action"`
	// Match (exact) and MatchRegexp selectors must all hold; key!=value
	// negates. For escaping see ParseSelectors.
	Match       []string `json:"match,omitempty"`
	MatchRegexp []string `json:"matchRegexp,omitempty"`
	// Sample, on a keep rule, keeps this fraction of the matching lines, evenly
	// spread, with a resolution of 1e-9. 0.75 keeps three of every four; 0.1
	// the first and every tenth after it.
	Sample float64 `json:"sample,omitempty"`
}

// LineFilter is an ordered first-match-wins line filter; lines matching no rule
// are kept.
type LineFilter struct {
	rules []lineFilterRule
	keys  KeyIndex
	pool  sync.Pool
}

type lineFilterRule struct {
	match *Selectors
	drop  bool
	// keep is Sample in units of sampleDen; 0 = no sampling.
	keep   uint64
	picked atomic.Uint64
}

// sampleDen is the resolution of Sample. k*keep stays below 1e18, inside uint64.
const sampleDen = 1_000_000_000

// sampled reports whether the rule's next matching line is kept: of every
// sampleDen lines exactly r.keep are, evenly spaced. Rounding to every Nth line
// instead would be right only for reciprocals.
func (r *lineFilterRule) sampled() bool {
	k := (r.picked.Add(1) - 1) % sampleDen
	return k*r.keep%sampleDen < r.keep
}

// filterCtx is the pooled per-line state; fn is bound once so evaluation allocates
// nothing.
type filterCtx struct {
	ctx    MatchContext
	line   Fields
	filter *LineFilter
	lookup func(string) string
	raw    string
	fn     func(string) string
}

func (fc *filterCtx) resolve(key string) string {
	return ResolveKey(key, fc.raw, fc.lookup, &fc.filter.keys, &fc.line)
}

// NewLineFilter compiles rules; empty input yields a nil filter (keep all).
func NewLineFilter(rules []LineRule) (*LineFilter, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	f := &LineFilter{keys: NewKeyIndex()}
	f.rules = make([]lineFilterRule, len(rules))
	for i := range rules {
		r := &rules[i]
		cr := &f.rules[i]
		switch r.Action {
		case "keep":
		case "drop":
			cr.drop = true
		default:
			return nil, fmt.Errorf("logs rule %d: action %q (want keep or drop)", i, r.Action)
		}
		if r.Sample != 0 {
			if cr.drop {
				return nil, fmt.Errorf("logs rule %d: sample is only valid on keep rules", i)
			}
			// Finer than sampleDen would round to keeping nothing.
			if r.Sample < 1e-9 || r.Sample > 1 {
				return nil, fmt.Errorf("logs rule %d: sample %v (want 1e-9 <= sample <= 1)", i, r.Sample)
			}
			if keep := uint64(math.Round(r.Sample * sampleDen)); keep < sampleDen {
				cr.keep = max(keep, 1) // 1 keeps everything
			}
		}
		if len(r.Match) == 0 && len(r.MatchRegexp) == 0 {
			return nil, fmt.Errorf("logs rule %d: empty match would apply to every line; use an explicit __line__ selector instead", i)
		}
		match, err := ParseSelectors(r.Match, r.MatchRegexp)
		if err != nil {
			return nil, fmt.Errorf("logs rule %d: %w", i, err)
		}
		cr.match = match
		for _, key := range match.LabelKeys() {
			f.keys.Add(key)
		}
	}
	f.pool = sync.Pool{New: func() any {
		fc := &filterCtx{filter: f}
		fc.fn = fc.resolve
		return fc
	}}
	return f, nil
}

// Keep reports whether the line should be exported. lookup resolves attribute keys
// (nil allowed); line is the raw body. A nil receiver keeps; safe for concurrent
// use.
func (f *LineFilter) Keep(lookup func(string) string, line string) bool {
	if f == nil {
		return true
	}
	fc := f.pool.Get().(*filterCtx)
	fc.ctx.Reset()
	fc.line.Reset(line)
	fc.lookup, fc.raw = lookup, line

	keep := true
	for i := range f.rules {
		r := &f.rules[i]
		if !r.match.Match(fc.fn, &fc.ctx) {
			continue
		}
		keep = !r.drop
		if keep && r.keep > 0 {
			keep = r.sampled()
		}
		break
	}
	fc.lookup, fc.raw = nil, ""
	fc.line.Release()
	f.pool.Put(fc)
	return keep
}
