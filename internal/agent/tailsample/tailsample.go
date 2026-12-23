// SPDX-License-Identifier: MIT

// Package tailsample is the policy engine of tail sampling: it decides whether to
// keep an assembled trace, and names the policy that decided. It holds no traces;
// the assembling layer (agent/tailbuffer) calls Decide and acts on the verdict.
//
// # Vocabulary
//
// Policy types and semantics are those of the OpenTelemetry Collector's
// tailsamplingprocessor, except as described below. Names are camelCase like the
// rest of the agent config, so a snake_case key fails the strict decode.
// Durations are strings because the config decoder cannot parse "500ms" into a
// time.Duration.
//
// # Aggregation: first match wins
//
// Policies are evaluated in configured order, and the first with an opinion ends
// the evaluation:
//
//   - a policy that matches samples the trace;
//   - an inverted policy that matches vetoes it (dropped);
//   - a policy that does not match abstains, and the next one is consulted;
//   - no opinion at all means not sampled, with an empty Decision.Policy.
//
// This differs from the Collector, which ORs all policies. Here exactly one policy
// is named, which the metric label needs. An inverted policy that does not match
// abstains, where the Collector samples the trace: that reading would keep
// everything an exclusion does not name and make later policies unreachable.
//
// Everything that can fail does so in New. A policy that cannot form an opinion (a
// missing attribute, a wrongly typed value, no timestamps) abstains.
//
// # Incomplete traces
//
// All policies but probabilistic and alwaysSample judge the spans present, so an
// incomplete trace skews them:
//
//   - latency is a lower bound, so slow traces can be missed;
//   - statusCode and the attribute policies under-match, and an inverted
//     stringAttribute can miss the span that would have vetoed;
//   - rateLimiting and composite under-charge. Trace.Charged stops a trace that is
//     decided twice from being charged twice.
//
// # Bounds and concurrency
//
// No state may grow with trace or attribute cardinality: the only state is a
// bounded regex-result cache and token buckets. Decide is safe for concurrent use
// and allocates nothing for the built-in policies.
//
// This package counts nothing: the layer that acts on the verdict knows the spans
// and bytes it costs, and uses Evaluator.Names to create the label values up front.
package tailsample

import (
	"errors"
	"fmt"
	"math"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/config"
)

// Policy type names. A type value is also the key its body lives under, so these
// must match the json tags on PolicyConfig.
const (
	TypeAlwaysSample     = "alwaysSample"
	TypeLatency          = "latency"
	TypeStatusCode       = "statusCode"
	TypeStringAttribute  = "stringAttribute"
	TypeNumericAttribute = "numericAttribute"
	TypeBooleanAttribute = "booleanAttribute"
	TypeProbabilistic    = "probabilistic"
	TypeRateLimiting     = "rateLimiting"
	TypeAnd              = "and"
	TypeComposite        = "composite"
	// TypeScript is the injected Starlark policy, the transforms file's sample:
	// section. Not a Collector type.
	TypeScript = "script"
)

// Config is the policy list.
type Config struct {
	// Policies are evaluated in order, first match wins. An empty list means the
	// feature is off (see Enabled), but New refuses it.
	Policies []PolicyConfig `json:"policies"`

	// Script is the `type: script` policy body, injected by the wiring from the
	// transforms file's sample: section. Script errors must surface as abstain, so
	// a broken hot-reloaded script falls through to the next policy. nil with a
	// `type: script` policy is a config error.
	Script func(Trace) (sample, abstain bool) `json:"-"`
}

// Enabled reports whether any policy is configured.
func (c *Config) Enabled() bool { return c != nil && len(c.Policies) > 0 }

// Validate reports a malformed policy list, acquiring nothing. It compiles and
// discards, so -check-config cannot disagree with a real start.
func (c *Config) Validate() error {
	if !c.Enabled() {
		return nil
	}
	var alloc bucketAlloc
	// The script body is not injected yet when -check-config runs. The agent's
	// validateConfig checks that the sample: section exists (UsesScript).
	alloc.script = func(Trace) (bool, bool) { return false, true }
	_, _, err := compilePolicies(c.Policies, false, &alloc)
	return err
}

// UsesScript reports whether any policy, nested ones included, is `type: script`,
// so config validation can require the transforms file's sample: section.
func (c *Config) UsesScript() bool {
	if c == nil {
		return false
	}
	var uses func(pcs []PolicyConfig) bool
	uses = func(pcs []PolicyConfig) bool {
		for _, pc := range pcs {
			if pc.Type == TypeScript {
				return true
			}
			if pc.And != nil && uses(pc.And.SubPolicies) {
				return true
			}
			if pc.Composite != nil && uses(pc.Composite.SubPolicies) {
				return true
			}
		}
		return false
	}
	return uses(c.Policies)
}

// PolicyConfig is one entry of the list; its body lives under a key named after
// the type.
type PolicyConfig struct {
	// Name identifies the policy in Decision.Policy, and so in a metric label.
	// Required and unique within its list.
	Name string `json:"name"`
	// Type selects the body below. That body must be present, and any other body
	// is an error.
	Type string `json:"type"`

	Latency          *LatencyConfig          `json:"latency,omitempty"`
	StatusCode       *StatusCodeConfig       `json:"statusCode,omitempty"`
	StringAttribute  *StringAttributeConfig  `json:"stringAttribute,omitempty"`
	NumericAttribute *NumericAttributeConfig `json:"numericAttribute,omitempty"`
	BooleanAttribute *BooleanAttributeConfig `json:"booleanAttribute,omitempty"`
	Probabilistic    *ProbabilisticConfig    `json:"probabilistic,omitempty"`
	RateLimiting     *RateLimitingConfig     `json:"rateLimiting,omitempty"`
	And              *AndConfig              `json:"and,omitempty"`
	Composite        *CompositeConfig        `json:"composite,omitempty"`
}

// LatencyConfig keeps traces whose duration falls in [threshold, upper].
type LatencyConfig struct {
	// Threshold is the inclusive lower bound, a Go duration such as "500ms"; empty
	// means no lower bound.
	Threshold string `json:"threshold,omitempty"`
	// Upper is the inclusive upper bound; empty or zero means unbounded. A window
	// lets several latency policies sample different bands at different rates.
	Upper string `json:"upper,omitempty"`
}

// threshold parses Threshold; empty is zero (no lower bound).
func (c *LatencyConfig) threshold() (time.Duration, error) {
	return config.Duration("latency.threshold", c.Threshold, 0, config.ZeroDisables())
}

// upper parses Upper; empty or zero is unbounded.
func (c *LatencyConfig) upper() (time.Duration, error) {
	return config.Duration("latency.upper", c.Upper, 0, config.ZeroDisables())
}

// StatusCodeConfig keeps traces where ANY span carries one of the listed codes.
type StatusCodeConfig struct {
	// StatusCodes are ERROR, OK and/or UNSET (case-insensitive). OK is not "no
	// error": an SDK that never sets a status leaves UNSET.
	StatusCodes []string `json:"statusCodes"`
}

// StringAttributeConfig matches a string attribute on any span of the trace.
type StringAttributeConfig struct {
	// Key is looked up on each span first, then on its resource: a span's own
	// value overrides the process default. The Collector ORs the two. Scope
	// attributes are not consulted.
	Key string `json:"key"`
	// Values are matched exactly, or as regexes with EnabledRegexMatching. Only
	// string attributes are considered; rendering others would allocate per span.
	Values []string `json:"values"`
	// EnabledRegexMatching switches Values from exact to regexp (RE2,
	// unanchored, i.e. a substring match unless the pattern anchors itself).
	EnabledRegexMatching bool `json:"enabledRegexMatching,omitempty"`
	// CacheMaxSize bounds the regex-result cache; 0 takes the default. There is no
	// "unbounded", because the sender chooses the cache's keys.
	CacheMaxSize int `json:"cacheMaxSize,omitempty"`
	// InvertMatch turns the policy into an exclusion: a match vetoes the trace, no
	// match abstains. The Collector differs; see the package doc.
	InvertMatch bool `json:"invertMatch,omitempty"`
}

// NumericAttributeConfig matches an integer (or float) attribute in a range.
type NumericAttributeConfig struct {
	// Key resolves span-then-resource, as StringAttributeConfig.Key does.
	Key string `json:"key"`
	// MinValue and MaxValue are inclusive bounds; either may be omitted. Pointers,
	// so that an omitted bound does not mean 0.
	MinValue *int64 `json:"minValue,omitempty"`
	MaxValue *int64 `json:"maxValue,omitempty"`
}

// BooleanAttributeConfig matches a bool attribute.
type BooleanAttributeConfig struct {
	// Key resolves span-then-resource, as StringAttributeConfig.Key does.
	Key string `json:"key"`
	// Value is required; a pointer, so that an omitted value does not mean false.
	Value *bool `json:"value"`
}

// ProbabilisticConfig keeps a consistent fraction of traces by trace id.
type ProbabilisticConfig struct {
	// SamplingPercentage is a percentage: 50 is half. traceSampling.probability in
	// the same file is a fraction, and mixing up the two cannot be detected.
	SamplingPercentage float64 `json:"samplingPercentage"`
}

// RateLimitingConfig admits traces while a spans/second budget lasts.
type RateLimitingConfig struct {
	// SpansPerSecond is the sustained budget. A trace is charged its whole span
	// count and admitted all-or-nothing: half a trace is worth less than none.
	SpansPerSecond float64 `json:"spansPerSecond"`
}

// AndConfig requires every sub-policy to sample.
type AndConfig struct {
	// SubPolicies must all match for the AND to sample; a veto from any of them
	// propagates. They must be leaf types, which bounds evaluation depth at two.
	SubPolicies []PolicyConfig `json:"andSubPolicy"`
}

// CompositeConfig runs ordered sub-policies against per-policy rate budgets.
type CompositeConfig struct {
	// MaxTotalSpansPerSecond is the budget shared out by RateAllocation. Required
	// and positive: zero would never sample anything.
	MaxTotalSpansPerSecond float64 `json:"maxTotalSpansPerSecond"`
	// PolicyOrder is the evaluation order. Empty means declaration order; otherwise
	// it must be a permutation of the sub-policy names.
	PolicyOrder []string `json:"policyOrder,omitempty"`
	// SubPolicies are the leaf policies (no and/composite nesting).
	SubPolicies []PolicyConfig `json:"compositeSubPolicy"`
	// RateAllocation splits MaxTotalSpansPerSecond. Sub-policies without an entry
	// share the leftover evenly; having no leftover for them is an error.
	RateAllocation []RateAllocationConfig `json:"rateAllocation,omitempty"`
}

// RateAllocationConfig gives one composite sub-policy a share of the budget.
type RateAllocationConfig struct {
	Policy  string  `json:"policy"`
	Percent float64 `json:"percent"`
}

// Span is one span of an assembled trace with the resource attributes it arrived
// under. Both fields are pdata handles, so building this view copies nothing.
type Span struct {
	// Span is read-only here: the assembler may still own it.
	Span ptrace.Span
	// Resource is the ResourceSpans attributes, not a copy. A zero Map is
	// tolerated and reads as empty.
	Resource pcommon.Map
}

// Trace is one trace's id and the spans collected for it so far. The evaluator
// neither retains nor mutates it, so the caller may reuse the slice.
type Trace struct {
	// TraceID drives the probabilistic policy. All zero ids decide identically, so
	// an assembler must not key by the zero id, or it merges unrelated spans.
	TraceID pcommon.TraceID
	// Spans may be empty: every span-based policy then abstains.
	Spans []Span

	// Charged is the earlier decision's Decision.Charged when a trace is decided
	// again (a straggler past the assembler's verdict TTL): a bucket whose bit is
	// set is checked, not spent again, and any other is still spent. It must not
	// merely mean "decided before": a trace the budget refused paid nothing and
	// would then be admitted free.
	//
	// The verdict can still differ from the first, since the bucket may have
	// emptied.
	Charged ChargedMask
}

// ChargedMask records which rate buckets an evaluation spent, one bit per bucket
// in compile order (bucketAlloc). Buckets past the width share the last bit.
type ChargedMask uint64

// NoPolicyLabel is the metric label value for a Decision with an empty Policy;
// Prometheus cannot tell an empty label from an absent one. It is also a reserved
// policy name (compilePolicies), so no policy can share those counters.
const NoPolicyLabel = "none"

// Decision is the verdict plus its author.
type Decision struct {
	// Sampled is the verdict: keep the trace.
	Sampled bool
	// Policy names the policy that decided, or "<composite>/<sub-policy>"; empty
	// when none had an opinion. It is a metric label, so it must only ever come
	// from the config.
	Policy string
	// Charged reports which rate buckets this evaluation spent, to feed back as
	// Trace.Charged. It cannot be derived from the other fields: a refused trace
	// spends nothing, and a policy can charge without deciding.
	Charged ChargedMask
}

// Evaluator applies a compiled policy list. Safe for concurrent use.
type Evaluator struct {
	policies []namedPolicy

	// needClock is set when some policy holds a token bucket. Decide then reads the
	// clock once per trace, so every bucket sees the same instant.
	needClock bool
	now       func() time.Time // injectable for tests
}

// New compiles cfg. Everything fallible happens here; Decide cannot fail.
func New(cfg Config) (*Evaluator, error) {
	if len(cfg.Policies) == 0 {
		return nil, errors.New("tail sampling: no policies configured (an evaluator with no policies drops every trace)")
	}
	var alloc bucketAlloc
	alloc.script = cfg.Script
	ps, needClock, err := compilePolicies(cfg.Policies, false, &alloc)
	if err != nil {
		return nil, err
	}
	return &Evaluator{policies: ps, needClock: needClock, now: time.Now}, nil
}

// Decide evaluates the policy list against t: first match wins, in configured
// order. Rate budgets can make a second decision of the same trace differ; set
// Trace.Charged so that it does not pay twice.
func (e *Evaluator) Decide(t Trace) Decision {
	var now time.Time
	if e.needClock {
		now = e.now()
	}
	// Accumulated across the whole list: a policy can charge and then abstain.
	spent := ChargedMask(0)
	for i := range e.policies {
		p := &e.policies[i]
		v, sub, s := p.p.eval(t, now)
		spent |= s
		if v == verdictAbstain {
			continue
		}
		name := p.name
		if sub != "" { // composite: the sub-policy that actually decided
			name = sub
		}
		return Decision{Sampled: v == verdictSample, Policy: name, Charged: spent}
	}
	return Decision{Charged: spent}
}

// Names returns the policy names, in order, including the qualified
// "<composite>/<sub>" names a Decision can carry. Callers pre-create counters from
// it, so that "policy X kept nothing" is visible as a zero.
func (e *Evaluator) Names() []string {
	out := make([]string, 0, len(e.policies))
	for i := range e.policies {
		out = append(out, e.policies[i].names()...)
	}
	return out
}

// traceDuration is earliest start to latest end across the spans present, and
// whether any span had a usable start. A malformed span must not make the trace
// look slower than it was, nor a slow trace negative:
//
//   - no start timestamp, or a span too long for a time.Duration: skipped;
//   - an end before its start: treated as instantaneous.
//
// The total is saturated, not wrapped. A nonzero but wrong start cannot be
// detected.
func traceDuration(t Trace) (time.Duration, bool) {
	var minStart, maxEnd pcommon.Timestamp
	found := false
	for i := range t.Spans {
		sp := t.Spans[i].Span
		start := sp.StartTimestamp()
		if start == 0 {
			continue
		}
		end := max(sp.EndTimestamp(), start)
		if uint64(end-start) > math.MaxInt64 {
			continue
		}
		if !found || start < minStart {
			minStart = start
		}
		if !found || end > maxEnd {
			maxEnd = end
		}
		found = true
	}
	if !found {
		return 0, false
	}
	if d := uint64(maxEnd - minStart); d <= math.MaxInt64 {
		return time.Duration(d), true
	}
	return time.Duration(math.MaxInt64), true
}

// valueMatcher is the per-value test of the three attribute policies.
type valueMatcher interface {
	matchValue(v pcommon.Value) bool
}

// anySpanMatches reports whether key resolves, on any span, to a value m accepts. A
// span that carries the key decides on its own value; its resource is then not
// consulted.
//
// A resource that did not match is remembered by handle, so spans sharing it do
// not rescan it: this runs under the buffer's mutex.
func anySpanMatches(t Trace, key string, m valueMatcher) bool {
	var noMatch pcommon.Map // the last resource evaluated, which did not match
	have := false
	for i := range t.Spans {
		s := &t.Spans[i]
		if v, ok := s.Span.Attributes().Get(key); ok {
			if m.matchValue(v) {
				return true
			}
			continue
		}
		if have && s.Resource == noMatch {
			continue
		}
		if resourceMatches(s.Resource, key, m) {
			return true
		}
		noMatch, have = s.Resource, true
	}
	return false
}

func resourceMatches(res pcommon.Map, key string, m valueMatcher) bool {
	if res == (pcommon.Map{}) {
		// A zero-value Map panics on access.
		return false
	}
	v, ok := res.Get(key)
	return ok && m.matchValue(v)
}

// errPolicy formats a config error that names the offending policy. The format is
// applied in two steps so that %w stays wrapped and go vet still checks the verbs
// at every call site; concatenating the prefix onto format would lose the latter.
func errPolicy(where, format string, args ...any) error {
	return fmt.Errorf("%s: %w", where, fmt.Errorf(format, args...))
}
