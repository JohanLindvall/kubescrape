// SPDX-License-Identifier: MIT

package tailsample

import (
	"encoding/binary"
	"errors"
	"math"
	"regexp/syntax"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// --- helpers ----------------------------------------------------------------

// tsBase is the wall clock all span timestamps are millisecond offsets from.
const tsBase int64 = 1_760_000_000_000

const unset int64 = -1

func ts(ms int64) pcommon.Timestamp {
	if ms == unset {
		return 0
	}
	return pcommon.Timestamp(uint64(tsBase+ms) * uint64(time.Millisecond))
}

type spanDef struct {
	start, end int64 // ms offsets from tsBase, or unset
	status     ptrace.StatusCode
	attrs      map[string]any
}

// mkTrace assembles a trace as the buffering layer does: pdata handles into one
// payload, no copies. All spans share one resource.
func mkTrace(id byte, res map[string]any, defs ...spanDef) Trace {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	putAttrs(rs.Resource().Attributes(), res)
	ss := rs.ScopeSpans().AppendEmpty()
	var tid pcommon.TraceID
	tid[15] = id
	t := Trace{TraceID: tid, Spans: make([]Span, 0, len(defs))}
	for _, d := range defs {
		sp := ss.Spans().AppendEmpty()
		sp.SetTraceID(tid)
		sp.SetStartTimestamp(ts(d.start))
		sp.SetEndTimestamp(ts(d.end))
		sp.Status().SetCode(d.status)
		putAttrs(sp.Attributes(), d.attrs)
		t.Spans = append(t.Spans, Span{Span: sp, Resource: rs.Resource().Attributes()})
	}
	return t
}

func putAttrs(m pcommon.Map, kv map[string]any) {
	for k, v := range kv {
		switch t := v.(type) {
		case string:
			m.PutStr(k, t)
		case int:
			m.PutInt(k, int64(t))
		case int64:
			m.PutInt(k, t)
		case float64:
			m.PutDouble(k, t)
		case bool:
			m.PutBool(k, t)
		default:
			panic("unsupported attribute type in test helper")
		}
	}
}

func traceID(n uint64) pcommon.TraceID {
	var id pcommon.TraceID
	binary.BigEndian.PutUint64(id[0:8], n*0x9E3779B97F4A7C15)
	binary.BigEndian.PutUint64(id[8:16], n)
	return id
}

func mustNew(t testing.TB, policies ...PolicyConfig) *Evaluator {
	t.Helper()
	e, err := New(Config{Policies: policies})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e
}

func fixedClock(e *Evaluator, now *time.Time) { e.now = func() time.Time { return *now } }

func pol(name, typ string) PolicyConfig {
	return PolicyConfig{Name: name, Type: typ}
}

// latCfg takes the duration strings the config carries (empty = omitted), so every
// latency test exercises the compile-time parse.
func latCfg(threshold, upper string) PolicyConfig {
	p := pol("slow", TypeLatency)
	p.Latency = &LatencyConfig{Threshold: threshold, Upper: upper}
	return p
}

// --- alwaysSample -----------------------------------------------------------

func TestAlwaysSample(t *testing.T) {
	t.Parallel()
	e := mustNew(t, pol("all", TypeAlwaysSample))
	// Including a trace with no spans: alwaysSample does not depend on the span set.
	for _, tr := range []Trace{mkTrace(1, nil, spanDef{start: 0, end: 1}), {TraceID: traceID(7)}} {
		if got := e.Decide(tr); !got.Sampled || got.Policy != "all" {
			t.Fatalf("Decide = %+v, want sampled by \"all\"", got)
		}
	}
}

// --- latency ----------------------------------------------------------------

func TestLatencyPolicy(t *testing.T) {
	t.Parallel()
	lat := latCfg
	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want bool
	}{
		{"below threshold", lat("500ms", ""), mkTrace(1, nil, spanDef{start: 0, end: 499}), false},
		{"exactly at threshold is kept", lat("500ms", ""), mkTrace(1, nil, spanDef{start: 0, end: 500}), true},
		{"above threshold", lat("500ms", ""), mkTrace(1, nil, spanDef{start: 0, end: 5000}), true},
		{"exactly at upper is kept", lat("500ms", "1s"), mkTrace(1, nil, spanDef{start: 0, end: 1000}), true},
		{"above upper is left to a later policy", lat("500ms", "1s"), mkTrace(1, nil, spanDef{start: 0, end: 1001}), false},
		{"a compound duration reads the same", lat("1s500ms", ""), mkTrace(1, nil, spanDef{start: 0, end: 1500}), true},
		{"sub-millisecond precision survives", lat("500us", ""), mkTrace(1, nil, spanDef{start: 0, end: 1}), true},
		// Earliest start to latest end across spans: no single span is slow.
		{"spans the whole trace, not one span", lat("500ms", ""),
			mkTrace(1, nil,
				spanDef{start: 0, end: 10},
				spanDef{start: 300, end: 310},
				spanDef{start: 590, end: 600}), true},
		// Not the root span's duration, which an incomplete assembly may lack.
		{"latest end wins even without a root", lat("500ms", ""),
			mkTrace(1, nil, spanDef{start: 100, end: 700}), true},
		{"no timestamps abstains rather than counting as zero", lat("", ""),
			mkTrace(1, nil, spanDef{start: unset, end: unset}), false},
		{"a start with no end is instantaneous", lat("1ms", ""),
			mkTrace(1, nil, spanDef{start: 100, end: unset}), false},
		{"an end before its start never lengthens the trace", lat("50ms", ""),
			mkTrace(1, nil, spanDef{start: 100, end: 40}, spanDef{start: 100, end: 120}), false},
		// An omitted threshold is no lower bound; an omitted or zero upper is
		// unbounded.
		{"an omitted threshold keeps anything with a timestamp", lat("", ""),
			mkTrace(1, nil, spanDef{start: 100, end: 100}), true},
		{"an explicit zero upper is unbounded, not an empty window", lat("500ms", "0s"),
			mkTrace(1, nil, spanDef{start: 0, end: 100_000}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mustNew(t, tc.cfg).Decide(tc.tr)
			if got.Sampled != tc.want {
				t.Fatalf("Sampled = %v, want %v", got.Sampled, tc.want)
			}
			if got.Sampled && got.Policy != "slow" {
				t.Fatalf("Policy = %q, want \"slow\"", got.Policy)
			}
		})
	}
}

// An end more than a time.Duration past its start is garbage. Converted unchecked
// it would turn the trace's duration negative and fail every latency window.
func TestLatencyIgnoresASpanLongerThanADurationCanHold(t *testing.T) {
	t.Parallel()
	slowWithGarbage := func() Trace {
		tr := mkTrace(1, nil, spanDef{start: 0, end: 10_000}) // a genuinely slow 10s trace
		// A real start, an end at the top of the uint64 range.
		sp := ptrace.NewSpan()
		sp.SetStartTimestamp(ts(5))
		sp.SetEndTimestamp(pcommon.Timestamp(math.MaxUint64))
		tr.Spans = append(tr.Spans, Span{Span: sp, Resource: tr.Spans[0].Resource})
		return tr
	}
	for _, tc := range []struct {
		name      string
		threshold string
	}{
		{"a 1s threshold still sees the 10s trace", "1s"},
		{"threshold 0 still qualifies a trace with a usable timestamp", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, latCfg(tc.threshold, "")).Decide(slowWithGarbage()); !got.Sampled {
				t.Fatalf("Decide = %+v: the garbage-end span turned the trace's duration negative", got)
			}
		})
	}
	// On its own, the garbage span leaves nothing usable.
	tr := mkTrace(1, nil)
	sp := ptrace.NewSpan()
	sp.SetStartTimestamp(ts(5))
	sp.SetEndTimestamp(pcommon.Timestamp(math.MaxUint64))
	tr.Spans = append(tr.Spans, Span{Span: sp})
	if d, ok := traceDuration(tr); ok {
		t.Fatalf("traceDuration = %v, true for a trace whose only span is unmeasurable; want abstain", d)
	}
}

// Two sane spans further apart than a Duration can hold saturate: the trace reads
// as very slow, never as negative.
func TestTraceDurationSaturatesInsteadOfWrapping(t *testing.T) {
	t.Parallel()
	a, b := ptrace.NewSpan(), ptrace.NewSpan()
	a.SetStartTimestamp(1)
	a.SetEndTimestamp(2)
	b.SetStartTimestamp(pcommon.Timestamp(uint64(math.MaxInt64) + 10))
	b.SetEndTimestamp(pcommon.Timestamp(uint64(math.MaxInt64) + 20))
	d, ok := traceDuration(Trace{Spans: []Span{{Span: a}, {Span: b}}})
	if !ok || d != time.Duration(math.MaxInt64) {
		t.Fatalf("traceDuration = %v, %v; want the saturated maximum", d, ok)
	}
}

// --- statusCode -------------------------------------------------------------

func TestStatusCodePolicy(t *testing.T) {
	t.Parallel()
	sc := func(codes ...string) PolicyConfig {
		p := pol("status", TypeStatusCode)
		p.StatusCode = &StatusCodeConfig{StatusCodes: codes}
		return p
	}
	errSpan := spanDef{start: 0, end: 1, status: ptrace.StatusCodeError}
	okSpan := spanDef{start: 0, end: 1, status: ptrace.StatusCodeOk}
	unsetSpan := spanDef{start: 0, end: 1}

	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want bool
	}{
		{"any span matching is enough", sc("ERROR"), mkTrace(1, nil, okSpan, unsetSpan, errSpan), true},
		{"no span matching", sc("ERROR"), mkTrace(1, nil, okSpan, unsetSpan), false},
		{"OK is not 'no error'", sc("OK"), mkTrace(1, nil, unsetSpan), false},
		{"UNSET is a code like any other", sc("UNSET"), mkTrace(1, nil, unsetSpan), true},
		{"several codes", sc("ERROR", "OK"), mkTrace(1, nil, okSpan), true},
		{"case insensitive", sc("error"), mkTrace(1, nil, errSpan), true},
		{"empty trace", sc("ERROR"), Trace{TraceID: traceID(1)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, tc.cfg).Decide(tc.tr); got.Sampled != tc.want {
				t.Fatalf("Sampled = %v, want %v", got.Sampled, tc.want)
			}
		})
	}
}

// --- stringAttribute --------------------------------------------------------

func TestStringAttributePolicy(t *testing.T) {
	t.Parallel()
	sa := func(cfg StringAttributeConfig) PolicyConfig {
		p := pol("attr", TypeStringAttribute)
		p.StringAttribute = &cfg
		return p
	}
	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want Decision
	}{
		{"span attribute matches",
			sa(StringAttributeConfig{Key: "http.route", Values: []string{"/checkout"}}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"http.route": "/checkout"}}),
			Decision{Sampled: true, Policy: "attr"}},
		{"resource attribute matches when no span carries the key",
			sa(StringAttributeConfig{Key: "service.name", Values: []string{"checkout"}}),
			mkTrace(1, map[string]any{"service.name": "checkout"}, spanDef{}),
			Decision{Sampled: true, Policy: "attr"}},
		// When both carry the key, the resource's value is not consulted.
		{"span overrides resource",
			sa(StringAttributeConfig{Key: "tenant", Values: []string{"acme"}}),
			mkTrace(1, map[string]any{"tenant": "acme"}, spanDef{attrs: map[string]any{"tenant": "globex"}}),
			Decision{}},
		{"span overrides resource, the other way",
			sa(StringAttributeConfig{Key: "tenant", Values: []string{"globex"}}),
			mkTrace(1, map[string]any{"tenant": "acme"}, spanDef{attrs: map[string]any{"tenant": "globex"}}),
			Decision{Sampled: true, Policy: "attr"}},
		{"any span matching is enough",
			sa(StringAttributeConfig{Key: "k", Values: []string{"v"}}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "other"}}, spanDef{attrs: map[string]any{"k": "v"}}),
			Decision{Sampled: true, Policy: "attr"}},
		{"missing key",
			sa(StringAttributeConfig{Key: "k", Values: []string{"v"}}),
			mkTrace(1, nil, spanDef{}), Decision{}},
		// No coercion: an int attribute is not rendered to text to be matched.
		{"a non-string value never matches",
			sa(StringAttributeConfig{Key: "k", Values: []string{"7"}}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 7}}), Decision{}},
		{"exact matching is exact, not a prefix",
			sa(StringAttributeConfig{Key: "k", Values: []string{"/api"}}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "/api/v1"}}), Decision{}},
		{"regex matching is unanchored",
			sa(StringAttributeConfig{Key: "k", Values: []string{"api"}, EnabledRegexMatching: true}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "/api/v1"}}),
			Decision{Sampled: true, Policy: "attr"}},
		{"regex can anchor itself",
			sa(StringAttributeConfig{Key: "k", Values: []string{"^/api$"}, EnabledRegexMatching: true}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "/api/v1"}}), Decision{}},
		{"one of several regexes",
			sa(StringAttributeConfig{Key: "k", Values: []string{"^/healthz$", "^/metrics$"}, EnabledRegexMatching: true}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "/metrics"}}),
			Decision{Sampled: true, Policy: "attr"}},
		// Inverted: a match is a veto, and the policy is named.
		{"invertMatch vetoes on a match",
			sa(StringAttributeConfig{Key: "http.route", Values: []string{"/healthz"}, InvertMatch: true}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"http.route": "/healthz"}}),
			Decision{Sampled: false, Policy: "attr"}},
		// No match abstains rather than sampling everything else, unlike the
		// Collector.
		{"invertMatch abstains when nothing matches",
			sa(StringAttributeConfig{Key: "http.route", Values: []string{"/healthz"}, InvertMatch: true}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"http.route": "/checkout"}}),
			Decision{}},
		{"invertMatch with the key absent abstains",
			sa(StringAttributeConfig{Key: "http.route", Values: []string{"/healthz"}, InvertMatch: true}),
			mkTrace(1, nil, spanDef{}), Decision{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, tc.cfg).Decide(tc.tr); got != tc.want {
				t.Fatalf("Decide = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// The regex cache is keyed by attribute values from the wire, so it must be bounded
// and keep answering correctly at the bound.
func TestStringAttributeRegexCacheIsBounded(t *testing.T) {
	t.Parallel()
	p := pol("attr", TypeStringAttribute)
	p.StringAttribute = &StringAttributeConfig{
		Key: "k", Values: []string{"^/api/"}, EnabledRegexMatching: true, CacheMaxSize: 16,
	}
	e := mustNew(t, p)
	sp := e.policies[0].p.(*stringAttrPolicy)

	for i := range 1000 {
		val := "/api/" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + string(rune('0'+i%10))
		if !sp.match(val) {
			t.Fatalf("%q should match ^/api/", val)
		}
		if sp.match("/other/" + val) { // anchored pattern, and a cached miss
			t.Fatalf("%q must not match ^/api/", "/other/"+val)
		}
		sp.cache.mu.Lock()
		n := len(sp.cache.m)
		sp.cache.mu.Unlock()
		if n > 16 {
			t.Fatalf("cache holds %d entries, cap is 16", n)
		}
	}
	// A long value is matched but never stored: the count bound alone does not
	// bound bytes.
	long := "/api/" + strings.Repeat("y", maxRegexCacheKeyBytes+1)
	if !sp.match(long) {
		t.Fatal("a long value must still match")
	}
	sp.cache.mu.Lock()
	_, cached := sp.cache.m[long]
	sp.cache.mu.Unlock()
	if cached {
		t.Fatalf("a %d-byte key was cached; the cache is bounded in entries only", len(long))
	}
}

// --- numericAttribute -------------------------------------------------------

func TestNumericAttributePolicy(t *testing.T) {
	t.Parallel()
	na := func(cfg NumericAttributeConfig) PolicyConfig {
		p := pol("num", TypeNumericAttribute)
		p.NumericAttribute = &cfg
		return p
	}
	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want bool
	}{
		{"in range", na(NumericAttributeConfig{Key: "http.status_code", MinValue: new(int64(500)), MaxValue: new(int64(599))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"http.status_code": 503}}), true},
		{"min is inclusive", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(500)), MaxValue: new(int64(599))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 500}}), true},
		{"max is inclusive", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(500)), MaxValue: new(int64(599))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 599}}), true},
		{"just below", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(500)), MaxValue: new(int64(599))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 499}}), false},
		{"just above", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(500)), MaxValue: new(int64(599))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 600}}), false},
		{"min only leaves the top open", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(500))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 1 << 40}}), true},
		{"max only leaves the bottom open", na(NumericAttributeConfig{Key: "k", MaxValue: new(int64(0))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": -5}}), true},
		{"a double is compared, not ignored", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1)), MaxValue: new(int64(2))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 1.5}}), true},
		{"a double outside the range", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1)), MaxValue: new(int64(2))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 2.5}}), false},
		{"a string value is not parsed", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1)), MaxValue: new(int64(2))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "1"}}), false},
		{"resource attributes count too", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1))}),
			mkTrace(1, map[string]any{"k": 7}, spanDef{}), true},
		{"missing key", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1))}),
			mkTrace(1, nil, spanDef{}), false},
		// An omitted side is open to infinity for doubles, not closed at ±2^63.
		{"min only: a double past 2^63 matches", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1000))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": 1e19}}), true},
		{"min only: +Inf matches", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1000))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": math.Inf(1)}}), true},
		{"max only: a double below -2^63 matches", na(NumericAttributeConfig{Key: "k", MaxValue: new(int64(0))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": -1e19}}), true},
		{"max only: -Inf matches", na(NumericAttributeConfig{Key: "k", MaxValue: new(int64(0))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": math.Inf(-1)}}), true},
		{"a SET bound still closes its side for doubles", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(1000))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": math.Inf(-1)}}), false},
		{"NaN matches nothing", na(NumericAttributeConfig{Key: "k", MinValue: new(int64(0))}),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": math.NaN()}}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, tc.cfg).Decide(tc.tr); got.Sampled != tc.want {
				t.Fatalf("Sampled = %v, want %v", got.Sampled, tc.want)
			}
		})
	}
}

// --- booleanAttribute -------------------------------------------------------

func TestBooleanAttributePolicy(t *testing.T) {
	t.Parallel()
	ba := func(key string, want bool) PolicyConfig {
		p := pol("bool", TypeBooleanAttribute)
		p.BooleanAttribute = &BooleanAttributeConfig{Key: key, Value: new(want)}
		return p
	}
	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want bool
	}{
		{"true matches true", ba("sampled.hint", true),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"sampled.hint": true}}), true},
		{"true does not match false", ba("k", true),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": false}}), false},
		{"false matches false", ba("k", false),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": false}}), true},
		{"a string 'true' is not a bool", ba("k", true),
			mkTrace(1, nil, spanDef{attrs: map[string]any{"k": "true"}}), false},
		{"resource attributes count too", ba("k", true),
			mkTrace(1, map[string]any{"k": true}, spanDef{}), true},
		{"missing key", ba("k", false), mkTrace(1, nil, spanDef{}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, tc.cfg).Decide(tc.tr); got.Sampled != tc.want {
				t.Fatalf("Sampled = %v, want %v", got.Sampled, tc.want)
			}
		})
	}
}

// --- probabilistic ----------------------------------------------------------

func probPol(pct float64) PolicyConfig {
	p := pol("prob", TypeProbabilistic)
	p.Probabilistic = &ProbabilisticConfig{SamplingPercentage: pct}
	return p
}

// The keep rate tracks the percentage, and the same trace id decides identically in
// another evaluator, so nodes, restarts and re-assembled traces agree.
func TestProbabilisticIsProportionalAndConsistent(t *testing.T) {
	t.Parallel()
	const n = 100_000
	for _, pct := range []float64{0, 1, 10, 50, 99, 100} {
		a := mustNew(t, probPol(pct))
		b := mustNew(t, probPol(pct))
		kept := 0
		for i := range uint64(n) {
			tr := Trace{TraceID: traceID(i)}
			da, db := a.Decide(tr), b.Decide(tr)
			if da != db {
				t.Fatalf("id %d decided %+v in one evaluator and %+v in another", i, da, db)
			}
			if da.Sampled {
				kept++
			}
		}
		want := pct / 100 * n
		// A three-sigma binomial band; the 0% and 100% ends are exact.
		sigma := 3 * (0.5 * float64(n) / 100) // ~1.5% of n, comfortably wide
		if pct == 0 || pct == 100 {
			sigma = 0
		}
		if float64(kept) < want-sigma || float64(kept) > want+sigma {
			t.Errorf("at %v%%: kept %d of %d, want %v +/- %v", pct, kept, n, want, sigma)
		}
	}
}

// Sampling depends on the trace id only, so a partially assembled trace is judged
// the same as a complete one.
func TestProbabilisticIgnoresTheSpanSet(t *testing.T) {
	t.Parallel()
	e := mustNew(t, probPol(50))
	for i := range uint64(1000) {
		id := traceID(i)
		bare := Trace{TraceID: id}
		full := mkTrace(1, map[string]any{"service.name": "x"},
			spanDef{start: 0, end: 100, status: ptrace.StatusCodeError},
			spanDef{start: 5, end: 90})
		full.TraceID = id
		if a, b := e.Decide(bare), e.Decide(full); a != b {
			t.Fatalf("id %d: bare %+v vs assembled %+v", i, a, b)
		}
	}
}

// --- rateLimiting -----------------------------------------------------------

func ratePol(sps float64) PolicyConfig {
	p := pol("rate", TypeRateLimiting)
	p.RateLimiting = &RateLimitingConfig{SpansPerSecond: sps}
	return p
}

func TestRateLimitingBoundsAndRefills(t *testing.T) {
	t.Parallel()
	e := mustNew(t, ratePol(10))
	now := time.Unix(0, 0)
	fixedClock(e, &now)

	tr := mkTrace(1, nil, spanDef{start: 0, end: 1}, spanDef{start: 0, end: 1}) // 2 spans
	kept := 0
	for range 20 { // 40 spans offered in one instant against a 10-span burst
		if e.Decide(tr).Sampled {
			kept++
		}
	}
	if kept != 5 {
		t.Fatalf("kept %d traces (%d spans) against a 10-span burst, want 5", kept, kept*2)
	}
	now = now.Add(500 * time.Millisecond) // refills 5 tokens
	kept = 0
	for range 20 {
		if e.Decide(tr).Sampled {
			kept++
		}
	}
	if kept != 2 {
		t.Fatalf("kept %d traces after a half-second refill of 5 spans, want 2", kept)
	}
}

// A trace larger than the whole budget must not be refused forever: it is admitted
// from a full bucket and the overspend is carried as debt.
func TestRateLimitingAdmitsOversizedTracesAndCarriesTheDebt(t *testing.T) {
	t.Parallel()
	e := mustNew(t, ratePol(10))
	now := time.Unix(0, 0)
	fixedClock(e, &now)

	defs := make([]spanDef, 50)
	big := mkTrace(1, nil, defs...)
	if !e.Decide(big).Sampled {
		t.Fatal("a 50-span trace against a 10 spans/second budget was refused from a full bucket; that policy would never sample this workload again")
	}
	// 40 spans of debt: nothing is admitted until it is paid off.
	small := mkTrace(2, nil, spanDef{})
	for s := 1; s <= 4; s++ {
		now = now.Add(time.Second)
		if e.Decide(small).Sampled {
			t.Fatalf("admitted at t+%ds while %d spans of debt were outstanding", s, 40-10*s)
		}
	}
	now = now.Add(time.Second)
	if !e.Decide(small).Sampled {
		t.Fatal("still refusing after the debt was paid off")
	}
}

// --- and --------------------------------------------------------------------

func TestAndPolicy(t *testing.T) {
	t.Parallel()
	and := func(subs ...PolicyConfig) PolicyConfig {
		p := pol("and", TypeAnd)
		p.And = &AndConfig{SubPolicies: subs}
		return p
	}
	errStatus := func(name string) PolicyConfig {
		p := pol(name, TypeStatusCode)
		p.StatusCode = &StatusCodeConfig{StatusCodes: []string{"ERROR"}}
		return p
	}
	tenant := func(name, value string, invert bool) PolicyConfig {
		p := pol(name, TypeStringAttribute)
		p.StringAttribute = &StringAttributeConfig{Key: "tenant", Values: []string{value}, InvertMatch: invert}
		return p
	}

	errAcme := mkTrace(1, map[string]any{"tenant": "acme"}, spanDef{start: 0, end: 1, status: ptrace.StatusCodeError})
	okAcme := mkTrace(2, map[string]any{"tenant": "acme"}, spanDef{start: 0, end: 1})
	errGlobex := mkTrace(3, map[string]any{"tenant": "globex"}, spanDef{start: 0, end: 1, status: ptrace.StatusCodeError})

	for _, tc := range []struct {
		name string
		cfg  PolicyConfig
		tr   Trace
		want Decision
	}{
		{"both match", and(errStatus("errors"), tenant("acme", "acme", false)), errAcme,
			Decision{Sampled: true, Policy: "and"}},
		{"one fails", and(errStatus("errors"), tenant("acme", "acme", false)), okAcme, Decision{}},
		{"the other fails", and(errStatus("errors"), tenant("acme", "acme", false)), errGlobex, Decision{}},
		// A veto inside an AND ends the evaluation rather than merely failing the
		// conjunction, which would let a later policy sample the trace.
		{"a nested veto propagates", and(errStatus("errors"), tenant("not-globex", "globex", true)), errGlobex,
			Decision{Sampled: false, Policy: "and"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustNew(t, tc.cfg).Decide(tc.tr); got != tc.want {
				t.Fatalf("Decide = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A veto from inside an AND must stop the whole list.
func TestAndVetoStopsTheOuterList(t *testing.T) {
	t.Parallel()
	nested := pol("exclude-globex", TypeStringAttribute)
	nested.StringAttribute = &StringAttributeConfig{Key: "tenant", Values: []string{"globex"}, InvertMatch: true}
	andCfg := pol("and", TypeAnd)
	andCfg.And = &AndConfig{SubPolicies: []PolicyConfig{nested}}

	e := mustNew(t, andCfg, pol("catch-all", TypeAlwaysSample))
	tr := mkTrace(1, map[string]any{"tenant": "globex"}, spanDef{start: 0, end: 1})
	if got := e.Decide(tr); got.Sampled || got.Policy != "and" {
		t.Fatalf("Decide = %+v, want a veto from \"and\" (alwaysSample must not run)", got)
	}
}

// --- composite --------------------------------------------------------------

func compositeCfg(total float64, order []string, alloc []RateAllocationConfig, subs ...PolicyConfig) PolicyConfig {
	p := pol("composite", TypeComposite)
	p.Composite = &CompositeConfig{
		MaxTotalSpansPerSecond: total,
		PolicyOrder:            order,
		SubPolicies:            subs,
		RateAllocation:         alloc,
	}
	return p
}

// Each sub-policy has its own slice of the budget, and one that is over budget
// yields to the next instead of blocking it.
func TestCompositeAllocatesPerSubPolicyBudgets(t *testing.T) {
	t.Parallel()
	errs := pol("errors", TypeStatusCode)
	errs.StatusCode = &StatusCodeConfig{StatusCodes: []string{"ERROR"}}
	rest := pol("rest", TypeAlwaysSample)

	e := mustNew(t, compositeCfg(10, nil, []RateAllocationConfig{{Policy: "errors", Percent: 50}}, errs, rest))
	now := time.Unix(0, 0)
	fixedClock(e, &now)

	// errors: 5 spans/s, rest: the leftover 50% = 5 spans/s. One-span traces.
	errTrace := mkTrace(1, nil, spanDef{start: 0, end: 1, status: ptrace.StatusCodeError})
	okTrace := mkTrace(2, nil, spanDef{start: 0, end: 1})

	byPolicy := map[string]int{}
	for range 20 {
		if d := e.Decide(errTrace); d.Sampled {
			byPolicy[d.Policy]++
		}
	}
	if byPolicy["composite/errors"] != 5 {
		t.Fatalf("errors sub-policy admitted %d, want its 5-span allocation (%v)", byPolicy["composite/errors"], byPolicy)
	}
	// Over-budget error traces still match the first sub-policy, and must fall
	// through to "rest".
	if byPolicy["composite/rest"] != 5 {
		t.Fatalf("over-budget error traces did not fall through to \"rest\" (%v)", byPolicy)
	}
	if d := e.Decide(okTrace); d.Sampled {
		t.Fatalf("admitted %+v with both allocations exhausted", d)
	}
	now = now.Add(time.Second)
	if d := e.Decide(okTrace); !d.Sampled || d.Policy != "composite/rest" {
		t.Fatalf("after a refill: %+v, want composite/rest", d)
	}
}

// policyOrder decides which sub-policy gets first refusal, and the Decision names
// the sub-policy, since "why was this kept" must resolve to a rule.
func TestCompositeOrderAndAttribution(t *testing.T) {
	t.Parallel()
	a := pol("a", TypeAlwaysSample)
	b := pol("b", TypeAlwaysSample)
	tr := mkTrace(1, nil, spanDef{start: 0, end: 1})

	for _, tc := range []struct {
		order []string
		want  string
	}{
		{nil, "composite/a"},
		{[]string{"a", "b"}, "composite/a"},
		{[]string{"b", "a"}, "composite/b"},
	} {
		e := mustNew(t, compositeCfg(100, tc.order, nil, a, b))
		now := time.Unix(0, 0)
		fixedClock(e, &now)
		if got := e.Decide(tr); !got.Sampled || got.Policy != tc.want {
			t.Fatalf("order %v: Decide = %+v, want %q", tc.order, got, tc.want)
		}
	}
}

func TestCompositeVetoPropagates(t *testing.T) {
	t.Parallel()
	excl := pol("exclude", TypeStringAttribute)
	excl.StringAttribute = &StringAttributeConfig{Key: "tenant", Values: []string{"globex"}, InvertMatch: true}
	all := pol("rest", TypeAlwaysSample)

	e := mustNew(t, compositeCfg(100, nil, nil, excl, all), pol("catch-all", TypeAlwaysSample))
	now := time.Unix(0, 0)
	fixedClock(e, &now)
	tr := mkTrace(1, map[string]any{"tenant": "globex"}, spanDef{start: 0, end: 1})
	if got := e.Decide(tr); got.Sampled || got.Policy != "composite/exclude" {
		t.Fatalf("Decide = %+v, want a veto named composite/exclude", got)
	}
}

// A caller must be able to reach the wrapped error with errors.As, while the text
// names the offending policy.
func TestCompileErrorsWrapTheirCause(t *testing.T) {
	t.Parallel()
	t.Run("regexp", func(t *testing.T) {
		p := pol("route", TypeStringAttribute)
		p.StringAttribute = &StringAttributeConfig{
			Key: "http.route", Values: []string{"(unclosed"}, EnabledRegexMatching: true,
		}
		_, err := New(Config{Policies: []PolicyConfig{p}})
		if err == nil {
			t.Fatal("an unparseable regex compiled")
		}
		if _, ok := errors.AsType[*syntax.Error](err); !ok {
			t.Fatalf("errors.As cannot reach regexp's *syntax.Error through the policy compiler: %v", err)
		}
		if !strings.Contains(err.Error(), `"route"`) {
			t.Errorf("the error no longer names the offending policy: %v", err)
		}
	})

	t.Run("duration", func(t *testing.T) {
		p := pol("slow", TypeLatency)
		p.Latency = &LatencyConfig{Threshold: "10 seconds"} // not a Go duration
		_, err := New(Config{Policies: []PolicyConfig{p}})
		if err == nil {
			t.Fatal("an unparseable duration compiled")
		}
		// Unwrap to the leaf rather than counting hops: how many wrappers
		// errPolicy adds is its own business.
		if errors.Unwrap(err) == nil {
			t.Fatalf("errPolicy did not wrap its cause: %v", err)
		}
		leaf := err
		for next := errors.Unwrap(leaf); next != nil; next = errors.Unwrap(leaf) {
			leaf = next
		}
		_, want := time.ParseDuration("10 seconds")
		if leaf.Error() != want.Error() {
			t.Errorf("leaf = %v, want time.ParseDuration's %v", leaf, want)
		}
		if !strings.Contains(err.Error(), `"slow"`) {
			t.Errorf("the error no longer names the offending policy: %v", err)
		}
	})

	t.Run("status-code", func(t *testing.T) {
		p := pol("errors", TypeStatusCode)
		p.StatusCode = &StatusCodeConfig{StatusCodes: []string{"BOOM"}}
		_, err := New(Config{Policies: []PolicyConfig{p}})
		if err == nil {
			t.Fatal("an unknown status code compiled")
		}
		if errors.Unwrap(err) == nil {
			t.Fatalf("errPolicy did not wrap its cause: %v", err)
		}
	})
}

// --- span-then-resource resolution across resources ------------------------

type resGroup struct {
	res  map[string]any
	defs []spanDef
}

// mkMultiResTrace assembles a trace as the buffer does: a group's spans share one
// attributes handle.
func mkMultiResTrace(id byte, groups ...resGroup) Trace {
	td := ptrace.NewTraces()
	var tid pcommon.TraceID
	tid[15] = id
	t := Trace{TraceID: tid}
	for _, g := range groups {
		rs := td.ResourceSpans().AppendEmpty()
		putAttrs(rs.Resource().Attributes(), g.res)
		ss := rs.ScopeSpans().AppendEmpty()
		for _, d := range g.defs {
			sp := ss.Spans().AppendEmpty()
			sp.SetTraceID(tid)
			sp.SetStartTimestamp(ts(d.start))
			sp.SetEndTimestamp(ts(d.end))
			putAttrs(sp.Attributes(), d.attrs)
			t.Spans = append(t.Spans, Span{Span: sp, Resource: rs.Resource().Attributes()})
		}
	}
	return t
}

// reorder permutes a trace's spans: an assembler may interleave resources.
func reorder(tr Trace, order ...int) Trace {
	spans := make([]Span, 0, len(order))
	for _, i := range order {
		spans = append(spans, tr.Spans[i])
	}
	tr.Spans = spans
	return tr
}

// The attribute policies evaluate a resource once per distinct handle. That memo
// must not carry one resource's answer to another, nor answer for a span that
// carries the key itself.
func TestAttributePoliciesResolvePerSpanAcrossResources(t *testing.T) {
	t.Parallel()
	str := pol("p", TypeStringAttribute)
	str.StringAttribute = &StringAttributeConfig{Key: "k", Values: []string{"yes"}}
	num := pol("p", TypeNumericAttribute)
	num.NumericAttribute = &NumericAttributeConfig{Key: "k", MinValue: new(int64(500)), MaxValue: new(int64(599))}
	bl := pol("p", TypeBooleanAttribute)
	bl.BooleanAttribute = &BooleanAttributeConfig{Key: "k", Value: new(true)}

	for _, kind := range []struct {
		name     string
		cfg      PolicyConfig
		hit, mis any
	}{
		{"stringAttribute", str, "yes", "no"},
		{"numericAttribute", num, 503, 200},
		{"booleanAttribute", bl, true, false},
	} {
		plain := spanDef{start: 0, end: 1}
		own := func(v any) spanDef { return spanDef{start: 0, end: 1, attrs: map[string]any{"k": v}} }
		res := func(v any, defs ...spanDef) resGroup { return resGroup{res: map[string]any{"k": v}, defs: defs} }
		for _, tc := range []struct {
			name   string
			tr     Trace
			sample bool
		}{
			{"a later resource matches after an earlier one did not",
				mkMultiResTrace(1, res(kind.mis, plain, plain), res(kind.hit, plain)), true},
			{"several non-matching resources before a matching one",
				mkMultiResTrace(2, res(kind.mis, plain), res(kind.mis, plain), res(kind.mis, plain), res(kind.hit, plain)), true},
			{"spans of two resources interleaved, the second matching",
				reorder(mkMultiResTrace(8, res(kind.mis, plain, plain), res(kind.hit, plain)), 0, 2, 1), true},
			{"spans of two resources interleaved, neither matching",
				reorder(mkMultiResTrace(9, res(kind.mis, plain, plain), res(kind.mis, plain)), 0, 2, 1), false},
			{"no resource matches",
				mkMultiResTrace(3, res(kind.mis, plain, plain), res(kind.mis, plain)), false},
			{"a span's own value shadows its resource, a keyless sibling does not",
				mkMultiResTrace(4, res(kind.hit, own(kind.mis), plain)), true},
			{"every span shadows the matching resource",
				mkMultiResTrace(5, res(kind.hit, own(kind.mis), own(kind.mis))), false},
			{"a span's own match wins after a non-matching resource",
				mkMultiResTrace(6, res(kind.mis, plain, own(kind.hit))), true},
		} {
			t.Run(kind.name+"/"+tc.name, func(t *testing.T) {
				d := mustNew(t, kind.cfg).Decide(tc.tr)
				if d.Sampled != tc.sample {
					t.Fatalf("Decide = %+v, want Sampled=%v", d, tc.sample)
				}
			})
		}
	}

	// Tolerated, and never mistaken for the resource memoized before it.
	t.Run("zero resource after a non-matching one", func(t *testing.T) {
		tr := mkMultiResTrace(7, resGroup{res: map[string]any{"k": "no"}, defs: []spanDef{{start: 0, end: 1}}})
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		tr.Spans = append(tr.Spans, Span{Span: sp}) // Resource left zero
		if d := mustNew(t, str).Decide(tr); d.Sampled {
			t.Fatalf("Decide = %+v, want no match", d)
		}
	})
}

// --- script -----------------------------------------------------------------

// scriptEvaluator compiles policies against an injected decide(trace) body.
func scriptEvaluator(t *testing.T, script func(Trace) (bool, bool), policies ...PolicyConfig) *Evaluator {
	t.Helper()
	e, err := New(Config{Policies: policies, Script: script})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e
}

// True samples, None (also what a script error reports) falls to the next policy,
// and False vetoes: nothing after the script is consulted, nor outside the `and` or
// `composite` it is nested in.
func TestScriptPolicyVerdicts(t *testing.T) {
	t.Parallel()
	tr := mkTrace(1, nil, spanDef{start: 0, end: 1})
	and := func(subs ...PolicyConfig) PolicyConfig {
		p := pol("and", TypeAnd)
		p.And = &AndConfig{SubPolicies: subs}
		return p
	}
	answers := []struct {
		name            string
		sample, abstain bool
	}{
		{"true samples", true, false},
		{"none abstains", false, true},
		{"false vetoes", false, false},
	}
	for _, shape := range []struct {
		name     string
		policies []PolicyConfig
		want     [3]Decision
	}{
		{"top level",
			[]PolicyConfig{pol("s", TypeScript), pol("catch-all", TypeAlwaysSample)},
			[3]Decision{{Sampled: true, Policy: "s"}, {Sampled: true, Policy: "catch-all"}, {Sampled: false, Policy: "s"}}},
		{"inside and",
			[]PolicyConfig{and(pol("s", TypeScript)), pol("catch-all", TypeAlwaysSample)},
			[3]Decision{{Sampled: true, Policy: "and"}, {Sampled: true, Policy: "catch-all"}, {Sampled: false, Policy: "and"}}},
		{"inside composite",
			[]PolicyConfig{compositeCfg(1e12, nil, nil, pol("s", TypeScript), pol("rest", TypeAlwaysSample))},
			[3]Decision{{Sampled: true, Policy: "composite/s"}, {Sampled: true, Policy: "composite/rest"}, {Sampled: false, Policy: "composite/s"}}},
	} {
		for i, a := range answers {
			t.Run(shape.name+"/"+a.name, func(t *testing.T) {
				e := scriptEvaluator(t, func(Trace) (bool, bool) { return a.sample, a.abstain }, shape.policies...)
				d := e.Decide(tr)
				if d.Sampled != shape.want[i].Sampled || d.Policy != shape.want[i].Policy {
					t.Fatalf("Decide = %+v, want %+v", d, shape.want[i])
				}
			})
		}
	}
}
