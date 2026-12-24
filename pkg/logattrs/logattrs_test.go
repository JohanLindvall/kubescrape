// SPDX-License-Identifier: MIT

package logattrs

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unsafe"

	ljson "github.com/JohanLindvall/lightning/pkg/json"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func mustExtractor(t *testing.T, rules ...Rule) *Extractor {
	t.Helper()
	e, err := New(&Config{Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestExtractJSON(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t,
		Rule{Key: "user.id", Attribute: "enduser.id", Target: TargetResource},
		Rule{Key: "region", Target: TargetScope},
		Rule{Key: "level", Target: TargetLog},
		Rule{Key: "status"},                 // defaults: attribute=key, target=log
		Rule{Key: "cached"},                 // bool
		Rule{Key: "ratio"},                  // non-integer float
		Rule{Key: "absent"},                 // missing
		Rule{Key: "obj", Target: TargetLog}, // object → skipped
	)
	r := e.Extract(`{"user":{"id":"u-42"},"region":"eu","level":"warn","status":503,"cached":true,"ratio":0.5,"obj":{"a":1}}`)

	if len(r.Resource) != 1 || r.Resource[0].Key != "enduser.id" || r.Resource[0].Val != "u-42" {
		t.Errorf("resource = %+v", r.Resource)
	}
	if len(r.Scope) != 1 || r.Scope[0].Val != "eu" {
		t.Errorf("scope = %+v", r.Scope)
	}
	got := map[string]any{}
	for _, a := range r.Log {
		got[a.Key] = a.Val
	}
	// An integral JSON number decodes as int64, since float64 cannot hold a 64-bit id. Put
	// stores either kind of whole number inside ±2^53 as an int.
	if got["level"] != "warn" || got["status"] != int64(503) || got["cached"] != true || got["ratio"] != 0.5 {
		t.Errorf("log = %+v", got)
	}
	if _, ok := got["absent"]; ok {
		t.Error("absent key extracted")
	}
	if _, ok := got["obj"]; ok {
		t.Error("object value extracted")
	}
}

func TestExtractLogfmt(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t,
		Rule{Key: "level", Target: TargetLog},
		Rule{Key: "tenant", Target: TargetResource},
		Rule{Key: "absent"},
	)
	r := e.Extract(`ts=2026-01-02T03:04:05Z level=error tenant=acme msg="boom"`)
	if len(r.Log) != 1 || r.Log[0].Val != "error" {
		t.Errorf("log = %+v", r.Log)
	}
	if len(r.Resource) != 1 || r.Resource[0].Val != "acme" {
		t.Errorf("resource = %+v", r.Resource)
	}

	r = e.Extract(`level=info level=warn`)
	if len(r.Log) != 1 || r.Log[0].Val != "warn" {
		t.Errorf("duplicate key = %+v, want last value", r.Log)
	}
}

func TestExtractNonStructured(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t, Rule{Key: "level"})
	if r := e.Extract("a plain line with no = or json"); !r.Empty() {
		t.Errorf("plain line extracted %+v", r)
	}
	if r := e.Extract(`{"not json`); !r.Empty() {
		t.Errorf("broken json extracted %+v", r)
	}
}

func TestNilExtractor(t *testing.T) {
	t.Parallel()
	var e *Extractor
	if r := e.Extract(`{"level":"warn"}`); !r.Empty() {
		t.Errorf("nil extractor returned %+v", r)
	}
	if got, err := New(&Config{}); err != nil || got != nil {
		t.Errorf("empty config: extractor=%v err=%v", got, err)
	}
}

func TestNewErrors(t *testing.T) {
	t.Parallel()
	if _, err := New(&Config{Rules: []Rule{{Key: ""}}}); err == nil {
		t.Error("empty key: want error")
	}
	if _, err := New(&Config{Rules: []Rule{{Key: "x", Target: "bogus"}}}); err == nil {
		t.Error("bad target: want error")
	}
}

func TestPutTypes(t *testing.T) {
	t.Parallel()
	m := pcommon.NewMap()
	Put(m, []Attr{
		{Key: "s", Val: "str"},
		{Key: "b", Val: true},
		{Key: "i", Val: float64(42)},
		{Key: "f", Val: 1.5},
	})
	if v, _ := m.Get("s"); v.Type() != pcommon.ValueTypeStr || v.Str() != "str" {
		t.Errorf("s = %v", v.AsRaw())
	}
	if v, _ := m.Get("b"); v.Type() != pcommon.ValueTypeBool {
		t.Errorf("b = %v", v.AsRaw())
	}
	if v, _ := m.Get("i"); v.Type() != pcommon.ValueTypeInt || v.Int() != 42 {
		t.Errorf("i = %v", v.AsRaw())
	}
	if v, _ := m.Get("f"); v.Type() != pcommon.ValueTypeDouble {
		t.Errorf("f = %v", v.AsRaw())
	}
}

func TestKeyStability(t *testing.T) {
	t.Parallel()
	a := []Attr{{Key: "x", Val: "1"}, {Key: "y", Val: float64(2)}}
	b := []Attr{{Key: "x", Val: "1"}, {Key: "y", Val: float64(2)}}
	if Key(a) != Key(b) {
		t.Error("Key not stable")
	}
	if Key(nil) != "" {
		t.Error("empty key not empty")
	}
	if Key(a) == Key([]Attr{{Key: "x", Val: "2"}, {Key: "y", Val: float64(2)}}) {
		t.Error("distinct attrs share a key")
	}
}

// LoadConfig is for the strict-YAML tests here. It stays out of the package so that
// consumers do not depend on sigs.k8s.io/yaml.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &cfg, nil
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "la.yaml")
	_ = os.WriteFile(path, []byte("rules:\n  - key: user.id\n    attribute: enduser.id\n    target: resource\n  - key: level\n"), 0o644)
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Rules) != 2 || cfg.Rules[0].Attribute != "enduser.id" || cfg.Rules[0].Target != TargetResource {
		t.Errorf("cfg = %+v", cfg.Rules)
	}
	if _, err := LoadConfig(filepath.Join(dir, "nope.yaml")); err == nil {
		t.Error("missing file: want error")
	}
}

// raws are views into the line and the GC scans the whole backing array, so a pooled
// scratch must nil them: truncating would pin the last line.
func TestExtractDoesNotPinTheLine(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t, Rule{Key: "msg"}, Rule{Key: "level"})
	line := `{"level":"info","msg":"` + strings.Repeat("x", 1<<20) + `"}`

	// Every slot must be nil, not merely past the slice's length.
	sc := &scratch{vals: make([]string, len(e.rules)), found: make([]bool, len(e.rules))}
	raws, err := ljson.GetPaths([]byte(line), e.paths, sc.raws[:0])
	if err != nil {
		t.Fatal(err)
	}
	sc.raws = raws[:0]
	if cap(sc.raws) < len(e.paths) {
		t.Fatalf("GetPaths filled %d slots, want %d", cap(sc.raws), len(e.paths))
	}
	e.release(sc)
	for i, raw := range sc.raws[:cap(sc.raws)] {
		if raw != nil {
			t.Fatalf("slot %d still aliases %d bytes of the line after release", i, len(raw))
		}
	}

	// Extract must release too. The pool may hand back another object, which leaves
	// nothing to assert.
	if r := e.Extract(line); len(r.Log) != 2 {
		t.Fatalf("extracted %d attributes, want 2", len(r.Log))
	}
	if used, _ := e.scratch.Get().(*scratch); used != nil {
		for i, raw := range used.raws[:cap(used.raws)] {
			if raw != nil {
				t.Fatalf("pooled scratch slot %d still aliases %d bytes: Extract does not release", i, len(raw))
			}
		}
	}
}

// A logfmt value with nothing to decode aliases the line; only a quoted value carrying an
// escape is copied.
func TestExtractLogfmtAliasesValuesWithNothingToDecode(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t,
		Rule{Key: "tenant", Target: TargetResource},
		Rule{Key: "msg"}, Rule{Key: "path"}, Rule{Key: "q"})
	line := `tenant=acme msg="served request" path=C:\logs\app.log q="a \"b\""`
	base := uintptr(unsafe.Pointer(unsafe.StringData(line)))
	inLine := func(s string) bool {
		p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
		return p >= base && p < base+uintptr(len(line))
	}
	r := e.Extract(line)
	got := map[string]string{}
	for _, a := range append(append([]Attr(nil), r.Resource...), r.Log...) {
		got[a.Key] = a.Val.(string)
	}
	for key, want := range map[string]string{
		"tenant": "acme", "msg": "served request", "path": `C:\logs\app.log`,
	} {
		if got[key] != want {
			t.Errorf("%s = %q, want %q", key, got[key], want)
		}
		if !inLine(got[key]) {
			t.Errorf("%s was copied; a value with nothing to decode must alias the line", key)
		}
	}
	if want := `a "b"`; got["q"] != want {
		t.Errorf("q = %q, want the decoded %q", got["q"], want)
	}
	if inLine(got["q"]) {
		t.Error("q aliases the line, but its escapes had to be decoded into new memory")
	}
}

// The pooled scratch must not keep the line alive through those aliases.
func TestExtractLogfmtReleasesTheLineOnRelease(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t, Rule{Key: "msg"})
	sc := &scratch{vals: []string{"view into a line"}, found: []bool{true}}
	e.release(sc)
	if sc.vals[0] != "" {
		t.Fatalf("a released scratch still holds %q", sc.vals[0])
	}
}

// Four allocations: the two Result slices and the two values boxed into Attr.Val.
func TestExtractLogfmtAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds bookkeeping allocations")
	}
	e := mustExtractor(t,
		Rule{Key: "trace_id", Attribute: "trace.id", Target: TargetLog},
		Rule{Key: "tenant", Attribute: "tenant.id", Target: TargetResource})
	line := `level=info tenant=acme trace_id=abc123 msg="served request" dur_ms=12.5`
	if got := testing.AllocsPerRun(200, func() { e.Extract(line) }); got > 4 {
		t.Fatalf("Extract of a logfmt line costs %v allocations, want <= 4", got)
	}
}

func BenchmarkExtractJSON(b *testing.B) {
	e, err := New(&Config{Rules: []Rule{
		{Key: "trace_id", Attribute: "trace.id", Target: "log"},
		{Key: "tenant", Attribute: "tenant.id", Target: "resource"},
		{Key: "component", Attribute: "component", Target: "scope"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	line := `{"level":"info","tenant":"acme","component":"api","trace_id":"abc123","msg":"served request","dur_ms":12.5}`
	b.ReportAllocs()
	for b.Loop() {
		r := e.Extract(line)
		if len(r.Log) != 1 || len(r.Resource) != 1 || len(r.Scope) != 1 {
			b.Fatal("bad extract")
		}
	}
}

func BenchmarkExtractLogfmt(b *testing.B) {
	e, err := New(&Config{Rules: []Rule{
		{Key: "trace_id", Attribute: "trace.id", Target: "log"},
		{Key: "tenant", Attribute: "tenant.id", Target: "resource"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	line := `level=info tenant=acme trace_id=abc123 msg="served request" dur_ms=12.5`
	b.ReportAllocs()
	for b.Loop() {
		r := e.Extract(line)
		if len(r.Log) != 1 || len(r.Resource) != 1 {
			b.Fatal("bad extract")
		}
	}
}

func BenchmarkExtractNoMatchJSON(b *testing.B) {
	e, err := New(&Config{Rules: []Rule{{Key: "trace_id", Attribute: "trace.id", Target: "log"}}})
	if err != nil {
		b.Fatal(err)
	}
	line := `{"level":"info","msg":"served request","dur_ms":12.5}`
	b.ReportAllocs()
	for b.Loop() {
		if r := e.Extract(line); len(r.Log) != 0 {
			b.Fatal("bad extract")
		}
	}
}

// Dropping an int64 value from the key would merge two sets into one mis-attributed
// resource or scope.
func TestKeyDistinguishesInt64Values(t *testing.T) {
	t.Parallel()
	a := Key([]Attr{{Key: "pid", Val: int64(1)}})
	b := Key([]Attr{{Key: "pid", Val: int64(2)}})
	if a == b {
		t.Fatalf("int64 values dropped from the grouping key: %q == %q", a, b)
	}
	// An int64 must not key like the string of its digits, but a whole float64 must key
	// like the int64 it is stored as (inside ±2^53): otherwise {"shard":2} and
	// {"shard":2.0} split into two identical resources.
	f := Key([]Attr{{Key: "pid", Val: float64(1)}})
	if a != f {
		t.Fatalf("whole float64 keys differently from the int64 it is stored as: i=%q f=%q", a, f)
	}
	if frac := Key([]Attr{{Key: "pid", Val: 1.5}}); frac == a {
		t.Fatalf("fractional float64 aliases int64: %q", frac)
	}
	s := Key([]Attr{{Key: "pid", Val: "1"}})
	if a == s {
		t.Fatalf("int64 aliases the string form: i=%q s=%q", a, s)
	}
}

// A value must read the same from logfmt as from JSON: lifted attributes are consulted
// before the raw line by logMetrics labels and logs.rules selectors.
func TestLogfmtValuesAreUnescaped(t *testing.T) {
	t.Parallel()
	e, err := New(&Config{Rules: []Rule{{Key: "msg", Attribute: "msg"}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ line, want string }{
		{`level=error msg="connect failed: \"db-1\" retrying"`, `connect failed: "db-1" retrying`},
		{`msg="a\tb"`, "a\tb"},
		{`msg="plain"`, "plain"}, // the no-escape fast path
	} {
		got := e.Extract(tc.line)
		var have string
		for _, a := range got.Log {
			if a.Key == "msg" {
				have, _ = a.Val.(string)
			}
		}
		if have != tc.want {
			t.Errorf("%s\n  got  %q\n  want %q", tc.line, have, tc.want)
		}
	}
}

// `weight=10 disk error` is prose: lifting error="true" would make the attribute depend on
// an unrelated '=' elsewhere on the line.
func TestBareLogfmtKeysLiftNothing(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t, Rule{Key: "error"}, Rule{Key: "disk"}, Rule{Key: "weight"})
	for _, line := range []string{`weight=10 disk error`, `disk error`} {
		r := e.Extract(line)
		for _, a := range r.Log {
			if a.Key != "weight" {
				t.Errorf("line %q lifted %s=%v from a bare word", line, a.Key, a.Val)
			}
		}
	}
	r := e.Extract(`weight=10 disk error`)
	if len(r.Log) != 1 || r.Log[0].Key != "weight" || r.Log[0].Val != "10" {
		t.Errorf("real pairs on the same line must still lift: %+v", r.Log)
	}
}

// JSON keeps the first duplicate and logfmt the last. Both inputs are malformed, so the
// difference is documented rather than fixed, here and in internal/logline.
func TestDuplicateKeyResolutionIsAsDocumented(t *testing.T) {
	t.Parallel()
	e := mustExtractor(t, Rule{Key: "level"})
	for line, want := range map[string]string{
		`{"level":"info","level":"warn"}`: "info",
		`level=info level=warn`:           "warn",
	} {
		r := e.Extract(line)
		if len(r.Log) != 1 || r.Log[0].Val != want {
			t.Errorf("line %q lifted %+v, want level=%q", line, r.Log, want)
		}
	}
}

// Metric labels and record attributes share this rendering: pcommon's, not
// FormatFloat('f').
func TestFloatStringMatchesPcommon(t *testing.T) {
	t.Parallel()
	for _, f := range []float64{5e-7, 1e21, 2.5e22, 1e-6, 42.5, 0, -3e21, -0.125} {
		if got, want := FloatString(f), pcommon.NewValueDouble(f).AsString(); got != want {
			t.Errorf("FloatString(%v) = %q, pcommon says %q", f, got, want)
		}
	}
}
