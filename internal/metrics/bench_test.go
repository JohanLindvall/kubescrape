// SPDX-License-Identifier: MIT

package metrics

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/haste/xxh3"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// benchRules is a typical log-metrics config: a counted selector with masked
// labels, a line-content counter, and a windowed gauge over a JSON field.
func benchRules(b testing.TB) *DynamicMetricSet {
	b.Helper()
	set, err := newTestSet([]Dynamic{
		{
			Name:   "http_requests_total",
			Type:   CounterType,
			Value:  "1",
			Match:  []string{"level=info"},
			Labels: []string{"status=$http_status(_xx)", "method=$method"},
		},
		{
			Name:        "errors_total",
			Type:        CounterType,
			Value:       "1",
			MatchRegexp: []string{"level=(error|fatal)"},
		},
		{
			Name:   "latency_avg_ms",
			Type:   GaugeType,
			Action: "avg",
			Value:  "latency_ms",
			Match:  []string{"level=info"},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	return set
}

func benchResource() pcommon.Map {
	m := pcommon.NewMap()
	m.PutStr("k8s.namespace.name", "prod-payments")
	m.PutStr("k8s.pod.name", "payments-6f7b9c001")
	m.PutStr("k8s.container.name", "app")
	m.PutStr("k8s.node.name", "node-7")
	m.PutStr("service.name", "payments")
	m.PutStr("service.namespace", "prod-payments")
	m.PutStr("service.instance.id", "abc123def456")
	return m
}

// BenchmarkDynamicAddAttrs measures Add when the caller's lookup resolves the keys,
// the tailer's common case.
func BenchmarkDynamicAddAttrs(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_000, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	attrs := map[string]string{
		"level": "info", "http_status": "200", "method": "GET", "latency_ms": "42.5",
	}
	lookup := func(k string) string { return attrs[k] }
	values := func(k string) (float64, bool, bool) {
		if k == "latency_ms" {
			return 42.5, true, true
		}
		return 0, false, false
	}
	line := `GET /api/v1/orders 200 42.5ms`
	b.ReportAllocs()
	for b.Loop() {
		set.Add(values, lookup, res, line)
	}
}

// longValues are label values over clip.LabelBytes.
var longValues = []struct{ name, value string }{
	{"ascii", strings.Repeat("a", 4*clip.LabelBytes)},
	{"mid-rune", strings.Repeat("a", clip.LabelBytes-1) + strings.Repeat("€", clip.LabelBytes)},
	{"invalid", strings.Repeat("\x80", 4*clip.LabelBytes)},
}

// BenchmarkDynamicAddLongLabel is BenchmarkDynamicAddAttrs with a label value that is cut.
func BenchmarkDynamicAddLongLabel(b *testing.B) {
	for _, tc := range longValues {
		b.Run(tc.name, func(b *testing.B) {
			setTimeForTest(time.Unix(1_700_400_000, 0))
			defer testEpoch.Store(0)
			set := benchRules(b)
			res := benchResource()
			attrs := map[string]string{"level": "info", "http_status": "200", "method": tc.value}
			lookup := func(k string) string { return attrs[k] }
			b.ReportAllocs()
			for b.Loop() {
				set.Add(nil, lookup, res, "GET /api/v1/orders 200")
			}
		})
	}
}

// BenchmarkDynamicAddJSONLine measures Add when keys resolve from the JSON
// line itself (the line-fields fallback path).
func BenchmarkDynamicAddJSONLine(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_100, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	line := `{"level":"info","http_status":200,"method":"GET","latency_ms":42.5,"msg":"handled request","path":"/api/v1/orders"}`
	b.ReportAllocs()
	for b.Loop() {
		set.Add(nil, nil, res, line)
	}
}

// BenchmarkDynamicAddLogfmtLine measures Add when keys resolve from a logfmt line,
// whose per-key storage path differs from JSON's.
func BenchmarkDynamicAddLogfmtLine(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_100, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	line := `level=info http_status=200 method=GET latency_ms=42.5 msg="handled request" path=/api/v1/orders`
	b.ReportAllocs()
	for b.Loop() {
		set.Add(nil, nil, res, line)
	}
}

// benchHistogramRules is a histogram log-metric with the default 14 bounds.
func benchHistogramRules(b testing.TB) *DynamicMetricSet {
	b.Helper()
	set, err := newTestSet([]Dynamic{{
		Name:   "request_duration_seconds",
		Type:   HistogramType,
		Value:  "latency_s",
		Match:  []string{"level=info"},
		Labels: []string{"method=$method", "status=$http_status"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	return set
}

// BenchmarkDynamicAddHistogram measures a matched line against a histogram metric:
// one hash, one map probe and the per-bound counts fold.
func BenchmarkDynamicAddHistogram(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_400, 0))
	defer testEpoch.Store(0)
	set := benchHistogramRules(b)
	res := benchResource()
	attrs := map[string]string{"level": "info", "http_status": "200", "method": "GET"}
	lookup := func(k string) string { return attrs[k] }
	values := func(k string) (float64, bool, bool) {
		if k == "latency_s" {
			return 0.42, true, true
		}
		return 0, false, false
	}
	line := `GET /api/v1/orders 200 0.42s`
	bound := set.Bind(res)
	b.ReportAllocs()
	for b.Loop() {
		bound.Add(values, lookup, line)
	}
}

// BenchmarkDynamicAddNoMatch measures the fast path: a line matching no rule.
func BenchmarkDynamicAddNoMatch(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_200, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	attrs := map[string]string{"level": "debug"}
	lookup := func(k string) string { return attrs[k] }
	line := `debug: cache refresh completed in 3ms`
	b.ReportAllocs()
	for b.Loop() {
		set.Add(nil, lookup, res, line)
	}
}

// BenchmarkMaskPattern measures the label mask against the LENGTH of the value it
// reads. The cost must be a function of the pattern: a label may read __line__, so
// the value can be a whole log line of up to MaxEntryBytes.
func BenchmarkMaskPattern(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value string
	}{
		{"short", "503"},
		{"1KiB", strings.Repeat("5", 1<<10)},
		{"64KiB", strings.Repeat("5", 1<<16)},
		{"1MiB", strings.Repeat("5", 1<<20)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkString = maskPattern(tc.value, "_xx")
			}
		})
	}
}

var sinkString string

// BenchmarkExport measures rendering 100 series to OTLP.
func BenchmarkExport(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_300, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	for i := range 100 {
		attrs := map[string]string{
			"level": "info", "http_status": strconv.Itoa(200 + i%5), "method": "GET",
		}
		set.Add(nil, func(k string) string { return attrs[k] }, res, "")
	}
	exp := &capExporter{}
	b.ReportAllocs()
	for b.Loop() {
		exp.md = nil
		if err := set.Export(b.Context(), exp, 0); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDynamicAddBound measures the path the tailer flush takes: Bind hashes the
// resource once per flush, and every line of that file reuses it. The unbound
// benchmarks re-hash it per line.
func BenchmarkDynamicAddBound(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_300, 0))
	defer testEpoch.Store(0)
	set := benchRules(b)
	res := benchResource()
	attrs := map[string]string{
		"level": "info", "http_status": "200", "method": "GET", "latency_ms": "42.5",
	}
	lookup := func(k string) string { return attrs[k] }
	values := func(k string) (float64, bool, bool) {
		if k == "latency_ms" {
			return 42.5, true, true
		}
		return 0, false, false
	}
	line := `GET /api/v1/orders 200 42.5ms`
	bound := set.Bind(res)
	b.ReportAllocs()
	for b.Loop() {
		bound.Add(values, lookup, line)
	}
}

// benchResourceLabelRules is a rule lifting log-derived labels ONTO the resource,
// one REPLACING a key it already carries (service.name) and one it does not
// (tenant). Only this config shape exercises resLabelsAccum's cancel.
func benchResourceLabelRules(b testing.TB) *DynamicMetricSet {
	b.Helper()
	set, err := newTestSet([]Dynamic{{
		Name:           "http_requests_total",
		Type:           CounterType,
		Value:          "1",
		Match:          []string{"level=info"},
		Labels:         []string{"status=$http_status(_xx)", "method=$method"},
		ResourceLabels: []string{"tenant=$tenant", "service.name=$service"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	return set
}

// resourceLabelLookup is the attribute set benchResourceLabelRules reads.
func resourceLabelLookup() func(string) string {
	attrs := map[string]string{
		"level": "info", "http_status": "200", "method": "GET",
		"tenant": "acme-corp", "service": "payments-api",
	}
	return func(k string) string { return attrs[k] }
}

// wideResource is benchResource plus filler attributes, for measuring what scales
// with a resource's WIDTH. The ingest path allows maxObservedResourceAttrs (64).
func wideResource(n int) pcommon.Map {
	m := benchResource()
	for i := m.Len(); i < n; i++ {
		m.PutStr(fmt.Sprintf("attr.%03d", i), fmt.Sprintf("value-%03d", i))
	}
	return m
}

// BenchmarkDynamicAddResourceLabels measures the PER-LINE cost of resourceLabels:
// the cancel of every resource key an extra label replaces. Several widths show
// whether that cost scales with the resource, which it must not.
func BenchmarkDynamicAddResourceLabels(b *testing.B) {
	for _, n := range []int{7, 16, 32, 64} {
		b.Run(fmt.Sprintf("attrs=%d", n), func(b *testing.B) {
			setTimeForTest(time.Unix(1_700_400_500, 0))
			defer testEpoch.Store(0)
			set := benchResourceLabelRules(b)
			lookup := resourceLabelLookup()
			line := `GET /api/v1/orders 200 42.5ms`
			bound := set.Bind(wideResource(n))
			b.ReportAllocs()
			for b.Loop() {
				bound.Add(nil, lookup, line)
			}
		})
	}
}

// BenchmarkDynamicAddValueFromLine is the shape where the label keys resolve through
// the caller's closures but the value comes off the line, so it pays for every walk
// of the attribute ranks first. The closures walk pcommon maps rank by rank, as
// logchain's resolver does.
func BenchmarkDynamicAddValueFromLine(b *testing.B) {
	setTimeForTest(time.Unix(1_700_400_400, 0))
	defer testEpoch.Store(0)
	// One rule, so the measurement is the resolution tiers.
	set, err := newTestSet([]Dynamic{{
		Name: "latency_avg_ms", Type: GaugeType, Action: "avg",
		Value: "latency_ms", Match: []string{"level=info"},
		Labels: []string{"method=$method"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	rec := pcommon.NewMap()
	rec.PutStr("level", "info")
	rec.PutStr("http_status", "200")
	rec.PutStr("method", "GET")
	res := benchResource()
	lookup, values := resolverLike(rec, res)
	line := `{"latency_ms":42.5,"msg":"handled request","path":"/api/v1/orders"}`
	bound := set.Bind(res)
	b.ReportAllocs()
	for b.Loop() {
		bound.Add(values, lookup, line)
	}
}

// resolverLike is logchain.Resolver's record-then-resource ranking, repeated because
// that package imports this one. The value closure reports presence from the same
// walk.
func resolverLike(rec, res pcommon.Map) (func(string) string, ValueFunc) {
	label := func(k string) string {
		if v, ok := rec.Get(k); ok {
			return v.AsString()
		}
		if v, ok := res.Get(k); ok {
			return v.AsString()
		}
		return ""
	}
	value := func(k string) (float64, bool, bool) {
		v, ok := rec.Get(k)
		if !ok {
			if v, ok = res.Get(k); !ok {
				return 0, false, false
			}
		}
		s := v.AsString()
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil, s != ""
	}
	return label, value
}

// Add runs per log line on every node, so its allocations are budgeted: a per-line
// closure, map literal, fmt call or interface boxing costs one each and nothing
// else would notice.
func TestDynamicAddAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	// Bound once, outside every measured call, as the tailer's flush does.
	infoAttrs := map[string]string{
		"level": "info", "http_status": "200", "method": "GET", "latency_ms": "42.5",
	}
	infoLookup := func(k string) string { return infoAttrs[k] }
	infoValues := func(k string) (float64, bool, bool) {
		if k == "latency_ms" {
			return 42.5, true, true
		}
		return 0, false, false
	}
	debugAttrs := map[string]string{"level": "debug"}
	debugLookup := func(k string) string { return debugAttrs[k] }

	for _, tc := range []struct {
		name    string
		ceiling float64
		add     func(set *DynamicMetricSet, res pcommon.Map) func()
	}{
		// The tailer's shape: keys resolve from record/resource attributes through
		// the caller's bound closures.
		{"attrs", 1.5, func(set *DynamicMetricSet, res pcommon.Map) func() {
			return func() { set.Add(infoValues, infoLookup, res, `GET /api/v1/orders 200 42.5ms`) }
		}},
		// The bound shape: the flush hashes the file's resource once and every
		// line of that file reuses it.
		{"bound", 1.5, func(set *DynamicMetricSet, res pcommon.Map) func() {
			bound := set.Bind(res)
			return func() { bound.Add(infoValues, infoLookup, `GET /api/v1/orders 200 42.5ms`) }
		}},
		// The line-fields fallback: keys parse straight off a logfmt line.
		{"logfmt", 1.5, func(set *DynamicMetricSet, res pcommon.Map) func() {
			return func() {
				set.Add(nil, nil, res, `level=info http_status=200 method=GET latency_ms=42.5 msg="handled request"`)
			}
		}},
		// The JSON fallback decodes through GetPaths into the reused Fields buffer;
		// its cost must stay a small constant, not a function of the field count.
		{"json", 3.5, func(set *DynamicMetricSet, res pcommon.Map) func() {
			return func() {
				set.Add(nil, nil, res, `{"level":"info","http_status":200,"method":"GET","latency_ms":42.5,"msg":"handled request"}`)
			}
		}},
		// The fast path: a line matching no rule must allocate NOTHING. It is the
		// common case on a busy node.
		{"nomatch", 0, func(set *DynamicMetricSet, res pcommon.Map) func() {
			return func() { set.Add(nil, debugLookup, res, `debug: cache refresh completed in 3ms`) }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setTimeForTest(time.Unix(1_700_600_000, 0))
			defer testEpoch.Store(0)
			set := benchRules(t)
			add := tc.add(set, benchResource())
			add() // admit the series and warm every pool
			if allocs := testing.AllocsPerRun(200, add); allocs > tc.ceiling {
				t.Fatalf("Add allocates %v times per line, want <= %v", allocs, tc.ceiling)
			}
		})
	}
}

// A histogram observation must not allocate, per bucket or otherwise.
func TestDynamicAddHistogramAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	setTimeForTest(time.Unix(1_700_600_100, 0))
	defer testEpoch.Store(0)
	set, err := newTestSet([]Dynamic{{
		Name:   "request_duration_seconds",
		Type:   HistogramType,
		Value:  "latency_s",
		Match:  []string{"level=info"},
		Labels: []string{"method=$method", "status=$http_status"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	attrs := map[string]string{"level": "info", "http_status": "200", "method": "GET"}
	lookup := func(k string) string { return attrs[k] }
	values := func(k string) (float64, bool, bool) {
		if k == "latency_s" {
			return 0.42, true, true
		}
		return 0, false, false
	}
	bound := set.Bind(benchResource())
	bound.Add(values, lookup, `GET /api/v1/orders 200 0.42s`)
	allocs := testing.AllocsPerRun(200, func() {
		bound.Add(values, lookup, `GET /api/v1/orders 200 0.42s`)
	})
	if allocs > 0.5 {
		t.Fatalf("a histogram observation allocates %v times, want ~0 (this runs once "+
			"per matched line on the tailer's sweep goroutine)", allocs)
	}
}

// A config using resourceLabels pays the override cancel on EVERY line. This keeps
// its lookup off the heap; BenchmarkDynamicAddResourceLabels reports its cost.
func TestDynamicAddResourceLabelsAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	setTimeForTest(time.Unix(1_700_600_200, 0))
	defer testEpoch.Store(0)
	set := benchResourceLabelRules(t)
	lookup := resourceLabelLookup()
	bound := set.Bind(benchResource())
	add := func() { bound.Add(nil, lookup, `GET /api/v1/orders 200 42.5ms`) }
	add() // admit the series and warm every pool
	if allocs := testing.AllocsPerRun(200, add); allocs > 1.5 {
		t.Fatalf("Add allocates %v times per line with resourceLabels, want <= 1.5", allocs)
	}
}

// emitDirectFixture is a transform script's emit_metric into an EXISTING series.
func emitDirectFixture(tb testing.TB) (*DynamicMetricSet, map[string]string, pcommon.Map) {
	tb.Helper()
	set, err := newTestSet([]Dynamic{{Name: "script_events_total", Type: CounterType, Value: "1"}})
	if err != nil {
		tb.Fatal(err)
	}
	lbls := map[string]string{"route": "/api/v1/orders", "method": "GET", "status": "2xx"}
	res := pcommon.NewMap()
	res.PutStr("service.name", "payments")
	res.PutStr("k8s.namespace.name", "prod-payments")
	res.PutStr("k8s.pod.name", "payments-6f7b9c001")
	if err := set.EmitDirect("script_events_total", 1, lbls, res); err != nil { // admit the series
		tb.Fatal(err)
	}
	return set, lbls, res
}

// BenchmarkEmitDirect reports what one emit_metric costs once the series exists;
// TestEmitDirectAllocationBudget enforces it.
func BenchmarkEmitDirect(b *testing.B) {
	setTimeForTest(time.Unix(1_700_600_300, 0))
	defer testEpoch.Store(0)
	set, lbls, res := emitDirectFixture(b)
	b.ReportAllocs()
	for b.Loop() {
		_ = set.EmitDirect("script_events_total", 1, lbls, res)
	}
}

// EmitDirect copies the label map into one presized slice, its only allocation. No
// sorting is needed: the label fold is an order-independent XOR and the stored
// rendering sorts.
func TestEmitDirectAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	setTimeForTest(time.Unix(1_700_600_300, 0))
	defer testEpoch.Store(0)
	set, lbls, res := emitDirectFixture(t)
	emit := func() { _ = set.EmitDirect("script_events_total", 1, lbls, res) }
	if allocs := testing.AllocsPerRun(200, emit); allocs > 1 {
		t.Fatalf("EmitDirect into an existing series allocates %v times, want <= 1 (the label slice)", allocs)
	}
}

// benchLabels is a typical log-derived data-point label set.
func benchLabels() labels {
	var l labels
	l = l.set("status", "2xx")
	l = l.set("method", "GET")
	l = l.set("route", "/api/v1/orders/{id}")
	l = l.set("tenant", "acme-corp")
	return l
}

// BenchmarkLabelsAccums measures the series-identity fold alone.
func BenchmarkLabelsAccums(b *testing.B) {
	l := benchLabels()
	b.ReportAllocs()
	var h xxh3.Uint128
	for b.Loop() {
		h = l.hashAccum()
	}
	sinkAccum(h)
}

// BenchmarkResourceAccum measures the resource half of the same key, hashed once
// per flush by Bind.
func BenchmarkResourceAccum(b *testing.B) {
	res := benchResource()
	b.ReportAllocs()
	var rk xxh3.Uint128
	for b.Loop() {
		rk = resourceAccum(res)
	}
	sinkAccum(rk)
}

// BenchmarkResourceAccumLongValue is BenchmarkResourceAccum with one value that is cut.
func BenchmarkResourceAccumLongValue(b *testing.B) {
	for _, tc := range longValues {
		b.Run(tc.name, func(b *testing.B) {
			res := benchResource()
			res.PutStr("process.command_line", tc.value)
			b.ReportAllocs()
			var rk xxh3.Uint128
			for b.Loop() {
				rk = resourceAccum(res)
			}
			sinkAccum(rk)
		})
	}
}

// BenchmarkResLabelsAccum measures the override cancel alone, which runs per
// OBSERVATION. It must not scale with the resource's attribute count, hence the
// widths.
func BenchmarkResLabelsAccum(b *testing.B) {
	// One label replacing a key the resource carries, one that is new.
	extra := labels{{"service.name", "payments-api"}, {"tenant", "acme-corp"}}
	for _, n := range []int{7, 16, 32, 64} {
		b.Run(fmt.Sprintf("attrs=%d", n), func(b *testing.B) {
			res := wideResource(n)
			ident := resourceIdentity(res, make(labels, 0, res.Len()))
			b.ReportAllocs()
			var rk xxh3.Uint128
			for b.Loop() {
				rk = resLabelsAccum(ident, extra)
			}
			sinkAccum(rk)
		})
	}
}

//go:noinline
func sinkAccum(a xxh3.Uint128) { accumSink = a }

var accumSink xxh3.Uint128
