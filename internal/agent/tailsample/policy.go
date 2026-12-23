// SPDX-License-Identifier: MIT

package tailsample

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tracehash"
)

const (
	// defaultRegexCacheSize bounds a stringAttribute regex cache by default.
	defaultRegexCacheSize = 1000
	// maxRegexCacheKeyBytes: longer values are matched but never cached. The
	// keys come off the wire, so an entry count alone does not bound memory.
	maxRegexCacheKeyBytes = 256
)

// verdict is one policy's opinion.
type verdict uint8

const (
	// verdictAbstain: no match, or no way to tell; the next policy decides.
	verdictAbstain verdict = iota
	// verdictSample: keep the trace, stop evaluating.
	verdictSample
	// verdictVeto: drop the trace, stop evaluating. Only an inverted policy or
	// a script returning False produces one, possibly through and/composite.
	verdictVeto
)

// policy is one compiled entry of the list.
type policy interface {
	// eval returns its verdict, the qualified name of the sub-policy that decided
	// ("" means this policy itself), and the rate buckets it spent. The spend must
	// be reported even with an abstain; a refused charge spends nothing.
	//
	// now is the decision's single clock reading, zero when no policy needs one.
	eval(t Trace, now time.Time) (v verdict, sub string, spent ChargedMask)
}

// namedPolicy pairs a compiled policy with the name a Decision reports.
type namedPolicy struct {
	name string
	p    policy
}

// names lists every name this entry can put in a Decision — its own, or a
// composite's qualified sub-names.
func (n namedPolicy) names() []string {
	if s, ok := n.p.(interface{ subNames() []string }); ok {
		return s.subNames()
	}
	return []string{n.name}
}

// compilePolicies compiles a list and reports whether any policy in it needs a
// clock. sub marks a nested list (and/composite), where and/composite are
// themselves refused.
func compilePolicies(list []PolicyConfig, sub bool, alloc *bucketAlloc) ([]namedPolicy, bool, error) {
	out := make([]namedPolicy, 0, len(list))
	seen := make(map[string]struct{}, len(list))
	needClock := false
	for i, pc := range list {
		where := policyWhere(sub, i, pc.Name)
		if pc.Name == "" {
			return nil, false, errPolicy(where, "name is required (it is what a Decision and its metric label report)")
		}
		// It would share its counters with the unattributed default drop.
		if pc.Name == NoPolicyLabel {
			return nil, false, errPolicy(where, "%q is reserved (it is the metric label for the unattributed default drop); pick another name", NoPolicyLabel)
		}
		// It would collide with a composite's "<composite>/<sub>" metric label
		// and merge the two policies' counters.
		if strings.Contains(pc.Name, "/") {
			return nil, false, errPolicy(where, "a policy name may not contain '/': it is the separator for a composite's sub-policy metric label (\"<composite>/<sub>\"), so such a name can collide with one and merge their counters")
		}
		if _, dup := seen[pc.Name]; dup {
			return nil, false, errPolicy(where, "duplicate policy name %q", pc.Name)
		}
		seen[pc.Name] = struct{}{}
		p, clock, err := compilePolicy(pc, where, sub, alloc)
		if err != nil {
			return nil, false, err
		}
		needClock = needClock || clock
		out = append(out, namedPolicy{name: pc.Name, p: p})
	}
	return out, needClock, nil
}

// policyWhere locates a policy for an error message.
func policyWhere(sub bool, i int, name string) string {
	kind := "policies"
	if sub {
		kind = "sub-policies"
	}
	if name == "" {
		return fmt.Sprintf("%s[%d]", kind, i)
	}
	return fmt.Sprintf("%s[%d] %q", kind, i, name)
}

func compilePolicy(pc PolicyConfig, where string, sub bool, alloc *bucketAlloc) (policy, bool, error) {
	if pc.Type == "" {
		return nil, false, errPolicy(where, "type is required (one of %s)", strings.Join(allTypes(), ", "))
	}
	if !knownType(pc.Type) {
		// Checked before the body, so a typo'd type is reported as such.
		return nil, false, errPolicy(where, "unknown type %q (want one of %s)", pc.Type, strings.Join(allTypes(), ", "))
	}
	if err := checkBody(pc, where); err != nil {
		return nil, false, err
	}
	switch pc.Type {
	case TypeAlwaysSample:
		return alwaysPolicy{}, false, nil
	case TypeScript:
		if alloc.script == nil {
			return nil, false, errPolicy(where, "type script requires a transforms file (-transforms-file) with a sample: section defining decide(trace)")
		}
		return scriptPolicy{fn: alloc.script}, false, nil
	case TypeLatency:
		p, err := compileLatency(where, pc.Latency)
		return p, false, err
	case TypeStatusCode:
		p, err := compileStatusCode(where, pc.StatusCode)
		return p, false, err
	case TypeStringAttribute:
		p, err := compileStringAttribute(where, pc.StringAttribute)
		return p, false, err
	case TypeNumericAttribute:
		p, err := compileNumericAttribute(where, pc.NumericAttribute)
		return p, false, err
	case TypeBooleanAttribute:
		p, err := compileBooleanAttribute(where, pc.BooleanAttribute)
		return p, false, err
	case TypeProbabilistic:
		p, err := compileProbabilistic(where, pc.Probabilistic)
		return p, false, err
	case TypeRateLimiting:
		p, err := compileRateLimiting(where, pc.RateLimiting, alloc)
		return p, true, err
	case TypeAnd:
		if sub {
			return nil, false, errPolicy(where, "%s may not be nested inside and/composite (sub-policies must be leaf types)", TypeAnd)
		}
		return compileAnd(where, pc.And, alloc)
	case TypeComposite:
		if sub {
			return nil, false, errPolicy(where, "%s may not be nested inside and/composite (sub-policies must be leaf types)", TypeComposite)
		}
		p, err := compileComposite(pc.Name, where, pc.Composite, alloc)
		return p, true, err
	default:
		// Unreachable; catches a type added without a case here.
		return nil, false, errPolicy(where, "type %q has no compiler", pc.Type)
	}
}

func allTypes() []string {
	return []string{
		TypeAlwaysSample, TypeLatency, TypeStatusCode, TypeStringAttribute,
		TypeNumericAttribute, TypeBooleanAttribute, TypeProbabilistic,
		TypeRateLimiting, TypeAnd, TypeComposite, TypeScript,
	}
}

func knownType(t string) bool {
	return slices.Contains(allTypes(), t)
}

// checkBody requires the body matching pc.Type and refuses any other: a stray body
// is a half-finished edit, and ignoring it would apply a rule nobody wrote.
func checkBody(pc PolicyConfig, where string) error {
	bodies := [...]struct {
		typ     string
		present bool
	}{
		{TypeLatency, pc.Latency != nil},
		{TypeStatusCode, pc.StatusCode != nil},
		{TypeStringAttribute, pc.StringAttribute != nil},
		{TypeNumericAttribute, pc.NumericAttribute != nil},
		{TypeBooleanAttribute, pc.BooleanAttribute != nil},
		{TypeProbabilistic, pc.Probabilistic != nil},
		{TypeRateLimiting, pc.RateLimiting != nil},
		{TypeAnd, pc.And != nil},
		{TypeComposite, pc.Composite != nil},
	}
	own := false
	for _, b := range bodies {
		if b.typ == pc.Type {
			own = b.present
			continue
		}
		if b.present {
			return errPolicy(where, "type is %q but a %q body is also set", pc.Type, b.typ)
		}
	}
	if pc.Type == TypeAlwaysSample || pc.Type == TypeScript {
		return nil
	}
	if !own {
		return errPolicy(where, "type is %q but no %q body is set", pc.Type, pc.Type)
	}
	return nil
}

// --- alwaysSample -----------------------------------------------------------

type alwaysPolicy struct{}

func (alwaysPolicy) eval(Trace, time.Time) (verdict, string, ChargedMask) {
	return verdictSample, "", 0
}

// --- latency ----------------------------------------------------------------

// latencyPolicy keeps traces whose duration falls in [min,max].
type latencyPolicy struct{ min, max time.Duration }

func compileLatency(where string, cfg *LatencyConfig) (policy, error) {
	lower, err := cfg.threshold()
	if err != nil {
		return nil, errPolicy(where, "%w", err)
	}
	upper, err := cfg.upper()
	if err != nil {
		return nil, errPolicy(where, "%w", err)
	}
	if upper > 0 && upper < lower {
		return nil, errPolicy(where, "latency.upper %q is below threshold %q (the window is empty)", cfg.Upper, cfg.Threshold)
	}
	p := &latencyPolicy{min: lower, max: math.MaxInt64}
	if upper > 0 {
		p.max = upper
	}
	return p, nil
}

// eval abstains on a trace with no usable timestamp: "cannot tell" is not "fast".
func (p *latencyPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	d, ok := traceDuration(t)
	if !ok {
		return verdictAbstain, "", 0
	}
	if d >= p.min && d <= p.max {
		return verdictSample, "", 0
	}
	return verdictAbstain, "", 0
}

// --- statusCode -------------------------------------------------------------

// statusPolicy keeps traces where any span carries one of the wanted codes, held
// as a bitmask over ptrace.StatusCode.
type statusPolicy struct{ mask uint8 }

func compileStatusCode(where string, cfg *StatusCodeConfig) (policy, error) {
	if len(cfg.StatusCodes) == 0 {
		return nil, errPolicy(where, "statusCode.statusCodes is empty")
	}
	var mask uint8
	for _, s := range cfg.StatusCodes {
		code, err := parseStatusCode(s)
		if err != nil {
			return nil, errPolicy(where, "statusCode.statusCodes: %w", err)
		}
		mask |= 1 << uint(code)
	}
	return &statusPolicy{mask: mask}, nil
}

func parseStatusCode(s string) (ptrace.StatusCode, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "UNSET":
		return ptrace.StatusCodeUnset, nil
	case "OK":
		return ptrace.StatusCodeOk, nil
	case "ERROR":
		return ptrace.StatusCodeError, nil
	}
	return 0, fmt.Errorf("unknown status code %q (want ERROR, OK or UNSET)", s)
}

func (p *statusPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	for i := range t.Spans {
		if p.mask&(1<<uint(t.Spans[i].Span.Status().Code())) != 0 {
			return verdictSample, "", 0
		}
	}
	return verdictAbstain, "", 0
}

// --- stringAttribute --------------------------------------------------------

// stringAttrPolicy matches a string attribute on any span.
type stringAttrPolicy struct {
	key string
	// exact is the non-regex value set.
	exact map[string]struct{}
	res   []*regexp.Regexp
	cache *regexCache
	// invert turns a match into a veto; no match still abstains.
	invert bool
}

func compileStringAttribute(where string, cfg *StringAttributeConfig) (policy, error) {
	if cfg.Key == "" {
		return nil, errPolicy(where, "stringAttribute.key is required")
	}
	if len(cfg.Values) == 0 {
		return nil, errPolicy(where, "stringAttribute.values is empty")
	}
	if cfg.CacheMaxSize < 0 {
		return nil, errPolicy(where, "stringAttribute.cacheMaxSize %d is negative", cfg.CacheMaxSize)
	}
	if !cfg.EnabledRegexMatching && cfg.CacheMaxSize > 0 {
		return nil, errPolicy(where, "stringAttribute.cacheMaxSize is set without enabledRegexMatching (exact matching has nothing to cache)")
	}
	p := &stringAttrPolicy{key: cfg.Key, invert: cfg.InvertMatch}
	if cfg.EnabledRegexMatching {
		p.res = make([]*regexp.Regexp, 0, len(cfg.Values))
		for i, v := range cfg.Values {
			re, err := regexp.Compile(v)
			if err != nil {
				return nil, errPolicy(where, "stringAttribute.values[%d] %q: %w", i, v, err)
			}
			p.res = append(p.res, re)
		}
		size := cfg.CacheMaxSize
		if size == 0 {
			size = defaultRegexCacheSize
		}
		p.cache = newRegexCache(size)
		return p, nil
	}
	p.exact = make(map[string]struct{}, len(cfg.Values))
	for _, v := range cfg.Values {
		p.exact[v] = struct{}{}
	}
	return p, nil
}

func (p *stringAttrPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	if !anySpanMatches(t, p.key, p) {
		return verdictAbstain, "", 0
	}
	if p.invert {
		return verdictVeto, "", 0
	}
	return verdictSample, "", 0
}

func (p *stringAttrPolicy) matchValue(v pcommon.Value) bool {
	return v.Type() == pcommon.ValueTypeStr && p.match(v.Str())
}

func (p *stringAttrPolicy) match(s string) bool {
	if p.exact != nil {
		_, ok := p.exact[s]
		return ok
	}
	if v, ok := p.cache.get(s); ok {
		return v
	}
	m := false
	for _, re := range p.res {
		if re.MatchString(s) {
			m = true
			break
		}
	}
	p.cache.put(s, m)
	return m
}

// regexCache memoizes regex results by attribute value. It is bounded by clearing
// it when full: an LRU would add work to every hit, under the lock, for little gain.
type regexCache struct {
	mu  sync.Mutex
	max int
	m   map[string]bool
}

func newRegexCache(limit int) *regexCache {
	return &regexCache{max: limit, m: make(map[string]bool, min(limit, 64))}
}

func (c *regexCache) get(s string) (bool, bool) {
	c.mu.Lock()
	v, ok := c.m[s]
	c.mu.Unlock()
	return v, ok
}

func (c *regexCache) put(s string, v bool) {
	if len(s) > maxRegexCacheKeyBytes {
		return
	}
	c.mu.Lock()
	if len(c.m) >= c.max {
		clear(c.m)
	}
	c.m[s] = v
	c.mu.Unlock()
}

// --- numericAttribute -------------------------------------------------------

// numericPolicy matches an int or double attribute within inclusive bounds. An
// unset bound is the type's extreme, which for doubles must be an infinity:
// float64(math.MaxInt64) would refuse larger doubles.
type numericPolicy struct {
	key        string
	min, max   int64
	minF, maxF float64
}

func compileNumericAttribute(where string, cfg *NumericAttributeConfig) (policy, error) {
	if cfg.Key == "" {
		return nil, errPolicy(where, "numericAttribute.key is required")
	}
	if cfg.MinValue == nil && cfg.MaxValue == nil {
		return nil, errPolicy(where, "numericAttribute needs minValue and/or maxValue")
	}
	p := &numericPolicy{key: cfg.Key, min: math.MinInt64, max: math.MaxInt64,
		minF: math.Inf(-1), maxF: math.Inf(1)}
	if cfg.MinValue != nil {
		p.min = *cfg.MinValue
		p.minF = float64(*cfg.MinValue)
	}
	if cfg.MaxValue != nil {
		p.max = *cfg.MaxValue
		p.maxF = float64(*cfg.MaxValue)
	}
	if p.min > p.max {
		return nil, errPolicy(where, "numericAttribute.minValue %d is above maxValue %d (the range is empty)", p.min, p.max)
	}
	return p, nil
}

func (p *numericPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	if anySpanMatches(t, p.key, p) {
		return verdictSample, "", 0
	}
	return verdictAbstain, "", 0
}

// matchValue also accepts doubles, which the Collector does not: an SDK recording
// a size as a float would otherwise never match.
func (p *numericPolicy) matchValue(v pcommon.Value) bool {
	switch v.Type() {
	case pcommon.ValueTypeInt:
		n := v.Int()
		return n >= p.min && n <= p.max
	case pcommon.ValueTypeDouble:
		// NaN compares false both ways, so it matches nothing.
		d := v.Double()
		return d >= p.minF && d <= p.maxF
	}
	return false
}

// --- booleanAttribute -------------------------------------------------------

type boolPolicy struct {
	key  string
	want bool
}

func compileBooleanAttribute(where string, cfg *BooleanAttributeConfig) (policy, error) {
	if cfg.Key == "" {
		return nil, errPolicy(where, "booleanAttribute.key is required")
	}
	if cfg.Value == nil {
		return nil, errPolicy(where, "booleanAttribute.value is required (omitting it would silently mean false)")
	}
	return &boolPolicy{key: cfg.Key, want: *cfg.Value}, nil
}

func (p *boolPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	if anySpanMatches(t, p.key, p) {
		return verdictSample, "", 0
	}
	return verdictAbstain, "", 0
}

func (p *boolPolicy) matchValue(v pcommon.Value) bool {
	return v.Type() == pcommon.ValueTypeBool && v.Bool() == p.want
}

// --- probabilistic ----------------------------------------------------------

// probPolicy keeps a fraction of traces, chosen by hashing the trace id.
type probPolicy struct{ threshold uint64 }

func compileProbabilistic(where string, cfg *ProbabilisticConfig) (policy, error) {
	pct := cfg.SamplingPercentage
	if pct < 0 || pct > 100 {
		return nil, errPolicy(where, "probabilistic.samplingPercentage %v is not in [0,100] (this is a percentage: half is 50, not 0.5)", pct)
	}
	// Must be pct/100: tracehash.Threshold needs the same rounding as
	// tracesample's probability for the two stages to nest.
	return &probPolicy{threshold: tracehash.Threshold(pct / 100)}, nil
}

// eval must share tracehash.Keep with agent/tracesample; see tracehash's nesting
// contract.
func (p *probPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	if tracehash.Keep(t.TraceID, p.threshold) {
		return verdictSample, "", 0
	}
	return verdictAbstain, "", 0
}

// bucketAlloc hands each rate bucket its ChargedMask bit, in compile order, and
// carries the script body to nested policies. Buckets past the mask's width share
// the last bit.
type bucketAlloc struct {
	bits   int
	script func(Trace) (sample, abstain bool)
}

func (a *bucketAlloc) next() ChargedMask {
	i := a.bits
	a.bits++
	if i > 63 {
		i = 63
	}
	return ChargedMask(1) << i
}

// scriptPolicy delegates to the injected decide(trace): True samples, False drops,
// None or a script error abstains.
type scriptPolicy struct {
	fn func(Trace) (sample, abstain bool)
}

func (p scriptPolicy) eval(t Trace, _ time.Time) (verdict, string, ChargedMask) {
	s, abstain := p.fn(t)
	switch {
	case abstain:
		return verdictAbstain, "", 0
	case s:
		return verdictSample, "", 0
	default:
		return verdictVeto, "", 0
	}
}

// --- rateLimiting -----------------------------------------------------------

type ratePolicy struct {
	b *tracehash.Bucket
	// bit is this bucket's ChargedMask bit.
	bit ChargedMask
}

func compileRateLimiting(where string, cfg *RateLimitingConfig, alloc *bucketAlloc) (policy, error) {
	if cfg.SpansPerSecond <= 0 {
		return nil, errPolicy(where, "rateLimiting.spansPerSecond must be > 0 (got %v, which would sample nothing)", cfg.SpansPerSecond)
	}
	return &ratePolicy{b: tracehash.NewBucket(cfg.SpansPerSecond), bit: alloc.next()}, nil
}

// eval charges the whole trace, all or nothing: half a trace is worth less than
// none. Only a trace that reaches this policy is charged.
func (p *ratePolicy) eval(t Trace, now time.Time) (verdict, string, ChargedMask) {
	admitted, spent := charge(p.b, p.bit, float64(len(t.Spans)), now, t.Charged)
	if admitted {
		return verdictSample, "", spent
	}
	return verdictAbstain, "", spent
}

// charge spends n against b, or only checks that it fits when this bucket's bit
// is already set (Trace.Charged). spent must stay zero on a refusal, or the
// assembler would remember the trace as billed and never bill it.
func charge(b *tracehash.Bucket, bit ChargedMask, n float64, now time.Time, already ChargedMask) (admitted bool, spent ChargedMask) {
	if already&bit != 0 {
		return b.Peek(n, now), 0
	}
	if b.AdmitDebt(n, now) {
		return true, bit
	}
	return false, 0
}

// --- and --------------------------------------------------------------------

// andPolicy samples only when every sub-policy does.
type andPolicy struct{ subs []policy }

func compileAnd(where string, cfg *AndConfig, alloc *bucketAlloc) (policy, bool, error) {
	if len(cfg.SubPolicies) == 0 {
		return nil, false, errPolicy(where, "and.andSubPolicy is empty")
	}
	subs, needClock, err := compilePolicies(cfg.SubPolicies, true, alloc)
	if err != nil {
		return nil, false, err
	}
	ps := make([]policy, len(subs))
	for i := range subs {
		ps[i] = subs[i].p
	}
	return &andPolicy{subs: ps}, needClock, nil
}

// eval propagates a veto rather than merely failing the conjunction: an exclusion
// nested in an AND is still an exclusion. It stops at the first sub-policy that
// does not sample, so a rateLimiting sub-policy placed last charges only traces
// the others accepted.
func (p *andPolicy) eval(t Trace, now time.Time) (verdict, string, ChargedMask) {
	spent := ChargedMask(0)
	for _, sub := range p.subs {
		v, _, s := sub.eval(t, now)
		spent |= s
		switch v {
		case verdictVeto:
			return verdictVeto, "", spent
		case verdictAbstain:
			return verdictAbstain, "", spent
		}
	}
	return verdictSample, "", spent
}

// --- composite --------------------------------------------------------------

// compositePolicy runs ordered sub-policies, each against its own share of a
// spans/second budget.
type compositePolicy struct{ subs []compositeSub }

type compositeSub struct {
	// name is the qualified "<composite>/<sub>" string, built once because
	// concatenating it per decision would allocate.
	name string
	p    policy
	b    *tracehash.Bucket
	// bit is b's ChargedMask bit.
	bit ChargedMask
}

func compileComposite(name, where string, cfg *CompositeConfig, alloc *bucketAlloc) (policy, error) {
	if cfg.MaxTotalSpansPerSecond <= 0 {
		return nil, errPolicy(where, "composite.maxTotalSpansPerSecond must be > 0 (got %v, which allocates nothing to any sub-policy)", cfg.MaxTotalSpansPerSecond)
	}
	if len(cfg.SubPolicies) == 0 {
		return nil, errPolicy(where, "composite.compositeSubPolicy is empty")
	}
	subs, _, err := compilePolicies(cfg.SubPolicies, true, alloc)
	if err != nil {
		return nil, err
	}
	order, err := compositeOrder(where, cfg, subs)
	if err != nil {
		return nil, err
	}
	shares, err := compositeShares(where, cfg, subs)
	if err != nil {
		return nil, err
	}

	out := &compositePolicy{subs: make([]compositeSub, 0, len(subs))}
	for _, idx := range order {
		s := subs[idx]
		rate := cfg.MaxTotalSpansPerSecond * shares[s.name] / 100
		out.subs = append(out.subs, compositeSub{
			name: name + "/" + s.name,
			p:    s.p,
			b:    tracehash.NewBucket(rate),
			bit:  alloc.next(),
		})
	}
	return out, nil
}

// compositeOrder resolves policyOrder to indices into subs.
func compositeOrder(where string, cfg *CompositeConfig, subs []namedPolicy) ([]int, error) {
	if len(cfg.PolicyOrder) == 0 {
		order := make([]int, len(subs))
		for i := range order {
			order[i] = i
		}
		return order, nil
	}
	byName := make(map[string]int, len(subs))
	for i, s := range subs {
		byName[s.name] = i
	}
	order := make([]int, 0, len(cfg.PolicyOrder))
	used := make(map[string]struct{}, len(cfg.PolicyOrder))
	for _, n := range cfg.PolicyOrder {
		i, ok := byName[n]
		if !ok {
			return nil, errPolicy(where, "composite.policyOrder names %q, which is not a compositeSubPolicy", n)
		}
		if _, dup := used[n]; dup {
			return nil, errPolicy(where, "composite.policyOrder names %q twice", n)
		}
		used[n] = struct{}{}
		order = append(order, i)
	}
	if len(order) != len(subs) {
		var missing []string
		for _, s := range subs {
			if _, ok := used[s.name]; !ok {
				missing = append(missing, s.name)
			}
		}
		slices.Sort(missing)
		return nil, errPolicy(where, "composite.policyOrder omits %s (it must list every compositeSubPolicy)", strings.Join(missing, ", "))
	}
	return order, nil
}

// compositeShares resolves rateAllocation to a percentage per sub-policy, splitting
// the leftover evenly among those without an entry.
func compositeShares(where string, cfg *CompositeConfig, subs []namedPolicy) (map[string]float64, error) {
	shares := make(map[string]float64, len(subs))
	known := make(map[string]struct{}, len(subs))
	for _, s := range subs {
		known[s.name] = struct{}{}
	}
	total := 0.0
	for _, ra := range cfg.RateAllocation {
		if _, ok := known[ra.Policy]; !ok {
			return nil, errPolicy(where, "composite.rateAllocation names %q, which is not a compositeSubPolicy", ra.Policy)
		}
		if _, dup := shares[ra.Policy]; dup {
			return nil, errPolicy(where, "composite.rateAllocation names %q twice", ra.Policy)
		}
		if ra.Percent <= 0 || ra.Percent > 100 {
			return nil, errPolicy(where, "composite.rateAllocation[%q].percent %v is not in (0,100]", ra.Policy, ra.Percent)
		}
		shares[ra.Policy] = ra.Percent
		total += ra.Percent
	}
	// Allow for float summation: 33.33+33.33+33.34 is just over 100.
	if total > 100+1e-9 {
		return nil, errPolicy(where, "composite.rateAllocation sums to %v%% (more than the whole budget)", total)
	}
	rest := len(subs) - len(shares)
	if rest == 0 {
		return shares, nil
	}
	leftover := 100 - total
	if leftover <= 0 {
		return nil, errPolicy(where, "composite.rateAllocation leaves 0%% for %d unallocated sub-policies (they could never sample)", rest)
	}
	each := leftover / float64(rest)
	for _, s := range subs {
		if _, ok := shares[s.name]; !ok {
			shares[s.name] = each
		}
	}
	return shares, nil
}

// eval lets the first sub-policy that matches and fits its own budget decide. One
// that is over budget does not end the evaluation, so it cannot block those below
// it. A veto propagates, as in andPolicy.
func (p *compositePolicy) eval(t Trace, now time.Time) (verdict, string, ChargedMask) {
	n := float64(len(t.Spans))
	spent := ChargedMask(0)
	for i := range p.subs {
		sub := &p.subs[i]
		v, _, s := sub.p.eval(t, now)
		spent |= s
		switch v {
		case verdictVeto:
			return verdictVeto, sub.name, spent
		case verdictSample:
			admitted, s := charge(sub.b, sub.bit, n, now, t.Charged)
			spent |= s
			if admitted {
				return verdictSample, sub.name, spent
			}
		}
	}
	return verdictAbstain, "", spent
}

// subNames reports the qualified names a composite can put in a Decision; its own
// name never appears in one.
func (p *compositePolicy) subNames() []string {
	out := make([]string, 0, len(p.subs))
	for i := range p.subs {
		out = append(out, p.subs[i].name)
	}
	return out
}
