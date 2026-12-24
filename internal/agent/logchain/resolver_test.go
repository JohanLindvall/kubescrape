// SPDX-License-Identifier: MIT

package logchain

import (
	"math"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/pkg/logattrs"

	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// Lifted attributes render through attrString and record attributes through pcommon: any
// difference splits one value into two series ("0.0000005" and "5e-7").
func TestAttrStringMatchesPcommon(t *testing.T) {
	for _, f := range []float64{
		0, 1, -1, 2.5, math.Copysign(0, -1), 5e-7, 9.99e-7, 1e-6, 1e21,
		1e21 - (1 << 16), -1e21, 1.5e300, 5e-324, 123456789.123456,
		math.Inf(1), math.Inf(-1), math.NaN(),
	} {
		if got, want := attrString(f), pcommon.NewValueDouble(f).AsString(); got != want {
			t.Errorf("attrString(%v) = %q, pcommon renders %q", f, got, want)
		}
	}
	if got, want := attrString(int64(42)), pcommon.NewValueInt(42).AsString(); got != want {
		t.Errorf("int64: attrString %q vs pcommon %q", got, want)
	}
	if got, want := attrString(true), pcommon.NewValueBool(true).AsString(); got != want {
		t.Errorf("bool: attrString %q vs pcommon %q", got, want)
	}
	if got, want := attrString("x"), pcommon.NewValueStr("x").AsString(); got != want {
		t.Errorf("string: attrString %q vs pcommon %q", got, want)
	}
}

// A lifted attribute must read the same off the resource as it does once Put has stored
// it. Whole floats are stored as ints, which makes -0.0 and values past 2^53 the hard
// cases.
func TestLiftedAttributeReadsAsItIsStored(t *testing.T) {
	e, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{{Key: "a"}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{
		"-0.0", "0.0", "-0", "0", "007", "1.0", "1e2", "-0.5", "5e-7", "1e21",
		"7.0000000000001728e16", "9007199254740993", "9.007199254740993e15", `"s"`, "true",
	} {
		r := e.Extract(`{"a":` + tok + `}`)
		if len(r.Log) != 1 {
			t.Fatalf("%s: lifted %d attributes, want 1", tok, len(r.Log))
		}
		m := pcommon.NewMap()
		logattrs.Put(m, r.Log)
		v, _ := m.Get("a")
		if got, want := attrString(r.Log[0].Val), v.AsString(); got != want {
			t.Errorf("%s: resolves as %q, stored reads %q", tok, got, want)
		}
	}
}

func maps(rec, res map[string]string) (pcommon.Map, pcommon.Map) {
	r, s := pcommon.NewMap(), pcommon.NewMap()
	for k, v := range rec {
		r.PutStr(k, v)
	}
	for k, v := range res {
		s.PutStr(k, v)
	}
	return r, s
}

// SeverityKey is synthesized for rules only. Shared with labels, it would give a
// `__severity__` metric label the severity of whichever record the resolver points at.
func TestSeverityKeyIsRuleOnly(t *testing.T) {
	rec, res := maps(map[string]string{"http.status": "500"}, map[string]string{"k8s.pod.name": "web-abc"})
	r := New()
	r.Set(rec, res, "error")

	if got := r.RuleFn()(SeverityKey); got != "error" {
		t.Errorf("RuleFn(%s) = %q, want %q: keep/drop rules select on the enriched severity",
			SeverityKey, got, "error")
	}
	if got := r.LabelFn()(SeverityKey); got != "" {
		t.Errorf("LabelFn(%s) = %q, want empty: no such attribute exists in production, so a label built from it is the previous record's severity leaking into metric cardinality",
			SeverityKey, got)
	}
	if v, ok, present := r.ValueFn()(SeverityKey); ok || present {
		t.Errorf("ValueFn(%s) = %v (ok=%v present=%v), want no value and no attribute: severity is not a number, and reporting it PRESENT would stop a metric reading the line's own field",
			SeverityKey, v, ok, present)
	}
	if got := r.RuleFn()("http.status"); got != "500" {
		t.Errorf("RuleFn(http.status) = %q, want 500", got)
	}
	if got := r.RuleFn()("k8s.pod.name"); got != "web-abc" {
		t.Errorf("RuleFn falls through to the resource: got %q, want web-abc", got)
	}
}

// Only synthesizing the key is banned for labels: one the record really has resolves.
func TestSeverityKeyFromARealAttributeStillResolves(t *testing.T) {
	rec, res := maps(map[string]string{SeverityKey: "from-the-line"}, nil)
	r := New()
	r.Set(rec, res, "error")
	if got := r.LabelFn()(SeverityKey); got != "from-the-line" {
		t.Errorf("LabelFn = %q, want the record's own attribute value", got)
	}
	// For rules the synthetic value wins.
	if got := r.RuleFn()(SeverityKey); got != "error" {
		t.Errorf("RuleFn = %q, want the enriched severity %q", got, "error")
	}
}

// Record attributes are more specific than the identity they were collected under.
func TestRecordAttributesWinOverResource(t *testing.T) {
	rec, res := maps(
		map[string]string{"service.name": "from-the-line", "only.record": "r"},
		map[string]string{"service.name": "from-the-pod", "only.resource": "s"},
	)
	r := New()
	r.Set(rec, res, "")

	for _, tc := range []struct{ key, want string }{
		{"service.name", "from-the-line"},
		{"only.record", "r"},
		{"only.resource", "s"},
		{"absent", ""},
	} {
		if got := r.LabelFn()(tc.key); got != tc.want {
			t.Errorf("LabelFn(%s) = %q, want %q", tc.key, got, tc.want)
		}
		if got := r.RuleFn()(tc.key); got != tc.want {
			t.Errorf("RuleFn(%s) = %q, want %q", tc.key, got, tc.want)
		}
	}
}

// Identity keys resolve resource-first: a record claiming another k8s.namespace.name must
// not satisfy a namespace allowlist its resource does not. Without a resource value the
// lower ranks answer.
func TestIdentityKeysResolveResourceFirst(t *testing.T) {
	rec, res := maps(
		map[string]string{
			"k8s.namespace.name": "payments", // shadowed
			"container.name":     "from-record",
			"service.name":       "from-the-line",
		},
		map[string]string{
			"k8s.namespace.name": "default",
			"k8s.pod.name":       "web-abc",
			"service.name":       "from-the-pod",
		},
	)
	r := New()
	r.Set(rec, res, "")
	r.SetLifted([]logattrs.Attr{
		{Key: "k8s.pod.name", Val: "lifted-pod"},   // the resource still wins
		{Key: "k8s.node.name", Val: "lifted-node"}, // no resource value: the lift answers
	})
	for _, tc := range []struct{ key, want string }{
		{"k8s.namespace.name", "default"},
		{"k8s.pod.name", "web-abc"},
		{"k8s.node.name", "lifted-node"},
		{"container.name", "from-record"}, // nothing above it: the record answers
		{"service.name", "from-the-line"}, // not identity: record-first as ever
	} {
		if got := r.LabelFn()(tc.key); got != tc.want {
			t.Errorf("LabelFn(%s) = %q, want %q", tc.key, got, tc.want)
		}
		if got := r.RuleFn()(tc.key); got != tc.want {
			t.Errorf("RuleFn(%s) = %q, want %q", tc.key, got, tc.want)
		}
	}

	// Values rank like labels, so both name the same attribute.
	num := pcommon.NewMap()
	num.PutInt("k8s.pod.uid", 1)
	resNum := pcommon.NewMap()
	resNum.PutInt("k8s.pod.uid", 2)
	r.Set(num, resNum, "")
	if v, ok, present := r.ValueFn()("k8s.pod.uid"); !ok || !present || v != 2 {
		t.Errorf("ValueFn(k8s.pod.uid) = %v, %v, present=%v; want the resource's 2", v, ok, present)
	}
}

// Ranking is by presence: an empty value hides the ranks below it, for labels and values.
func TestAnEmptyValueHidesLowerRanks(t *testing.T) {
	const plain, identity = "tenant", "k8s.pod.name"
	empty := []logattrs.Attr{{Key: plain, Val: ""}, {Key: identity, Val: ""}}
	for _, tc := range []struct {
		name     string
		key      string
		rec, res map[string]string
		lifted   []logattrs.Attr
	}{
		{"record", plain, map[string]string{plain: ""}, map[string]string{plain: "1"}, []logattrs.Attr{{Key: plain, Val: "2"}}},
		{"lifted over resource", plain, nil, map[string]string{plain: "1"}, empty},
		{"identity resource", identity, map[string]string{identity: "1"}, map[string]string{identity: ""}, []logattrs.Attr{{Key: identity, Val: "2"}}},
		{"identity lifted over record", identity, map[string]string{identity: "1"}, nil, empty},
	} {
		rec, res := maps(tc.rec, tc.res)
		r := New()
		r.Set(rec, res, "")
		r.SetLifted(tc.lifted)
		if got := r.LabelFn()(tc.key); got != "" {
			t.Errorf("%s: label = %q, want the empty value", tc.name, got)
		}
		if v, ok, present := r.ValueFn()(tc.key); ok || present {
			t.Errorf("%s: value = %v, %v, present=%v; want none", tc.name, v, ok, present)
		}
	}
}

// One Resolver serves every record of a flush, so anything left over from the previous
// record leaks into the next one's labels and rule decisions.
func TestSetRepointsWithoutStaleState(t *testing.T) {
	r := New()
	label, rule := r.LabelFn(), r.RuleFn() // bound once, as the callers do

	rec1, res1 := maps(map[string]string{"tenant": "a"}, map[string]string{"k8s.pod.name": "pod-a"})
	r.Set(rec1, res1, "error")
	if got := label("tenant"); got != "a" {
		t.Fatalf("first record: tenant = %q", got)
	}

	rec2, res2 := maps(nil, map[string]string{"k8s.pod.name": "pod-b"})
	r.Set(rec2, res2, "info")
	if got := label("tenant"); got != "" {
		t.Errorf("tenant = %q after Set; the previous record's attribute leaked into this one's labels", got)
	}
	if got := label("k8s.pod.name"); got != "pod-b" {
		t.Errorf("k8s.pod.name = %q, want pod-b; the closures must read the CURRENT record", got)
	}
	if got := rule(SeverityKey); got != "info" {
		t.Errorf("rule severity = %q, want info; the previous record's severity survived Set", got)
	}

	// Closures are bound once at construction and must follow Set.
	if label("k8s.pod.name") != r.LabelFn()("k8s.pod.name") {
		t.Error("a closure taken before Set disagrees with one taken after: the resolver is not re-pointed in place")
	}
}

// Values may be JSON numbers or numeric strings (logfmt, regex captures). A non-numeric
// field must be rejected, not observed as 0.
func TestValueFnParsesNumbersAndRejectsTheRest(t *testing.T) {
	rec := pcommon.NewMap()
	rec.PutInt("bytes", 4096)
	rec.PutDouble("duration", 1.25)
	rec.PutStr("count_str", "42")
	rec.PutStr("float_str", "0.5")
	rec.PutStr("negative", "-3")
	rec.PutStr("msg", "handled request")
	rec.PutStr("empty", "")
	rec.PutBool("ok", true)
	res := pcommon.NewMap()
	res.PutStr("k8s.pod.name", "web-abc")

	r := New()
	r.Set(rec, res, "")
	value := r.ValueFn()

	for _, tc := range []struct {
		key  string
		want float64
	}{
		{"bytes", 4096}, {"duration", 1.25}, {"count_str", 42},
		{"float_str", 0.5}, {"negative", -3},
	} {
		got, ok, present := value(tc.key)
		if !ok || got != tc.want || !present {
			t.Errorf("ValueFn(%s) = %v (ok=%v present=%v), want %v", tc.key, got, ok, present, tc.want)
		}
	}
	for _, key := range []string{"msg", "empty", "k8s.pod.name", "absent"} {
		if got, ok, _ := value(key); ok {
			t.Errorf("ValueFn(%s) = %v (ok=true); a non-numeric field must not be observed as a number", key, got)
		}
	}
	if got, ok, _ := value("ok"); ok {
		t.Errorf("ValueFn(ok) = %v (ok=true), want rejected", got)
	}

	// present decides whether the log-metrics engine reads the line instead, so it must
	// agree with LabelFn on every rank, empty renderings included.
	label := r.LabelFn()
	for _, key := range []string{
		"bytes", "duration", "count_str", "msg", "ok", "empty", "k8s.pod.name", "absent",
	} {
		_, _, present := value(key)
		if want := label(key) != ""; present != want {
			t.Errorf("ValueFn(%s) present=%v, LabelFn resolves %q: the two halves of a metric would name different attributes",
				key, present, label(key))
		}
	}
}

// LowerSeverity normalises for every pipeline's SeverityKey selectors. Its constant fast
// paths must agree with the general fallback.
func TestLowerSeverity(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		// Fast paths.
		{"TRACE", "trace"}, {"trace", "trace"},
		{"DEBUG", "debug"}, {"debug", "debug"},
		{"INFO", "info"}, {"info", "info"},
		{"WARN", "warn"}, {"warn", "warn"},
		// WARNING stays distinct from WARN.
		{"WARNING", "warning"}, {"warning", "warning"},
		{"ERROR", "error"}, {"error", "error"},
		{"FATAL", "fatal"}, {"fatal", "fatal"},
		// General fallback.
		{"Warning", "warning"}, {"WaRn", "warn"}, {"Error", "error"},
		{"CRITICAL", "critical"}, {"Notice", "notice"},
		{"EMERG-1", "emerg-1"}, {"Level 5", "level 5"},
		{"lowercase-unknown", "lowercase-unknown"},
	} {
		if got := LowerSeverity(tc.in); got != tc.want {
			t.Errorf("LowerSeverity(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Merging them would widen every `__severity__=warn` drop rule to WARNING.
	if LowerSeverity("WARNING") == LowerSeverity("WARN") {
		t.Error("WARNING and WARN normalised to the same value; a rule selecting one would select both")
	}

	for _, in := range []string{
		"TRACE", "DEBUG", "INFO", "NOTICE", "WARN", "WARNING",
		"ERROR", "ERR", "CRIT", "ALERT", "EMERG", "FATAL",
	} {
		want := asciiLowerReference(in)
		if got := LowerSeverity(in); got != want {
			t.Errorf("fast path for %q returned %q; the general lowering gives %q", in, got, want)
		}
	}
}

// journald stamps lowercase syslog texts, one per entry, so already-lower input must not
// allocate.
func TestLowerSeverityIsAllocationFreeForLowercase(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	inputs := []string{
		"emerg", "alert", "crit", "err", "warning", "notice", "info", "debug",
		"lowercase-unknown", "level 5",
	}
	if avg := testing.AllocsPerRun(100, func() {
		for _, in := range inputs {
			_ = LowerSeverity(in)
		}
	}); avg != 0 {
		t.Errorf("lowercase severities allocate: %v allocs/run", avg)
	}
}

func asciiLowerReference(s string) string {
	out := []byte(s)
	for i := range out {
		if 'A' <= out[i] && out[i] <= 'Z' {
			out[i] += 'a' - 'A'
		}
	}
	return string(out)
}

// The tailer's per-line budget (BenchmarkIngestLine, 0 allocs/op) depends on this.
func TestResolverIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	rec, res := maps(map[string]string{"tenant": "a"}, map[string]string{"k8s.pod.name": "web-abc"})
	r := New()
	label, rule := r.LabelFn(), r.RuleFn()
	if allocs := testing.AllocsPerRun(200, func() {
		r.Set(rec, res, "info")
		_ = label("tenant")
		_ = rule(SeverityKey)
		_ = rule("k8s.pod.name")
	}); allocs != 0 {
		t.Fatalf("resolving a record allocates %v times; the closures are bound once precisely to avoid that", allocs)
	}
}

// The tailer resolves against the base resource with lifted attributes still pending, so
// they must rank between record and resource, as in the other producers.
func TestLiftedResourceAttributesRankBetweenRecordAndResource(t *testing.T) {
	rec := pcommon.NewMap()
	rec.PutStr("only.record", "r")
	rec.PutStr("both", "from-record")
	res := pcommon.NewMap()
	res.PutStr("only.resource", "R")
	res.PutStr("both", "from-resource")
	res.PutStr("tenant", "base")

	r := New()
	r.Set(rec, res, "info")
	r.SetLifted([]logattrs.Attr{
		{Key: "tenant", Val: "lifted"},
		{Key: "both", Val: "from-lifted"},
		{Key: "count", Val: int64(7)},
		{Key: "ratio", Val: 1.5},
		{Key: "on", Val: true},
	})

	label := r.LabelFn()
	for _, tc := range []struct{ key, want string }{
		{"only.record", "r"},
		{"only.resource", "R"},
		{"both", "from-record"},
		{"tenant", "lifted"},
		{"count", "7"}, // typed values render like pcommon
		{"ratio", "1.5"},
		{"on", "true"},
		{"absent", ""},
	} {
		if got := label(tc.key); got != tc.want {
			t.Errorf("label(%q) = %q; want %q", tc.key, got, tc.want)
		}
	}

	if v, ok, present := r.ValueFn()("count"); !ok || v != 7 || !present {
		t.Errorf("value(count) = %v, %v, present=%v; want 7, true, true", v, ok, present)
	}

	// Set must clear the previous line's lifted attributes.
	r.Set(rec, res, "info")
	if got := label("tenant"); got != "base" {
		t.Errorf("after Set, label(tenant) = %q; the previous line's lifted attributes leaked", got)
	}
}

func TestRecordSeverityNumberBands(t *testing.T) {
	lr := plog.NewLogRecord()
	for _, tc := range []struct {
		n    plog.SeverityNumber
		want string
	}{
		{plog.SeverityNumberUnspecified, ""},
		{plog.SeverityNumberTrace, "trace"},
		{plog.SeverityNumberDebug4, "debug"},
		{plog.SeverityNumberInfo, "info"},
		{plog.SeverityNumberWarn3, "warn"},
		{plog.SeverityNumberError2, "error"},
		{plog.SeverityNumberFatal4, "fatal"},
		{plog.SeverityNumber(99), ""},
	} {
		lr.SetSeverityNumber(tc.n)
		lr.SetSeverityText("")
		if got := RecordSeverity(lr); got != tc.want {
			t.Errorf("number %d: %q, want %q", tc.n, got, tc.want)
		}
	}
	lr.SetSeverityNumber(plog.SeverityNumberError)
	lr.SetSeverityText("WARNING")
	if got := RecordSeverity(lr); got != "warning" {
		t.Errorf("text override: %q, want warning", got)
	}
}

// __severity__ is the producer's own severity word, lowercased, so journald's "warning"
// and enrich's "warn" differ for the same level. Do not canonicalise the key: rules naming
// any other spelling would silently stop matching, and `drop __severity__!=err` would then
// drop the node's entire journal. Canonicalising the rules as well is not possible: a
// selector may be a regex.
func TestRecordSeverityKeepsProducerSpellingsSelectable(t *testing.T) {
	lr := plog.NewLogRecord()
	// journald's severity texts and numbers.
	for _, tc := range []struct {
		text string
		n    plog.SeverityNumber
	}{
		{"emerg", plog.SeverityNumberFatal3},
		{"alert", plog.SeverityNumberFatal2},
		{"crit", plog.SeverityNumberFatal},
		{"err", plog.SeverityNumberError},
		{"warning", plog.SeverityNumberWarn},
		{"notice", plog.SeverityNumberInfo2},
		{"info", plog.SeverityNumberInfo},
		{"debug", plog.SeverityNumberDebug},
	} {
		lr.SetSeverityText(tc.text)
		lr.SetSeverityNumber(tc.n)
		if got := RecordSeverity(lr); got != tc.text {
			t.Errorf("__severity__ for the journald text %q = %q: every rule naming %q silently stops "+
				"selecting, and its negated form inverts into matching everything", tc.text, got, tc.text)
		}
	}

	// The inverted rule, through the real engine.
	f, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"__severity__!=err"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := New()
	keep := func(text string, n plog.SeverityNumber, body string) bool {
		rec := plog.NewLogRecord()
		rec.SetSeverityText(text)
		rec.SetSeverityNumber(n)
		r.Set(pcommon.NewMap(), pcommon.NewMap(), RecordSeverity(rec))
		return f.Keep(r.RuleFn(), body)
	}
	if !keep("err", plog.SeverityNumberError, "sshd: authentication failure") {
		t.Error("`drop __severity__!=err` dropped the priority-3 entry it exists to keep: the selector " +
			"inverted, so it now drops every entry on the node and nothing reports it")
	}
	if keep("info", plog.SeverityNumberInfo, "started unit") {
		t.Error("`drop __severity__!=err` kept a priority-6 entry: the rule is not being applied at all")
	}
}
