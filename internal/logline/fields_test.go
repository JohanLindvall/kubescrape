// SPDX-License-Identifier: MIT

package logline

import (
	"strconv"
	"testing"

	ljson "github.com/JohanLindvall/lightning/pkg/json"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

func TestRawScalarString(t *testing.T) {
	t.Parallel()
	// Strings are unescaped, bools are literals, numbers round-trip through float64;
	// objects, arrays, null and malformed tokens are rejected.
	cases := []struct {
		raw  string
		want string
		ok   bool
	}{
		{`"plain"`, "plain", true},
		{`"esc\"aped\n"`, "esc\"aped\n", true},
		{`"unicode é"`, "unicode é", true},
		{`true`, "true", true},
		{`false`, "false", true},
		{`42`, "42", true},
		{`42.50`, "42.5", true}, // float64 round-trip
		{`-0.125`, "-0.125", true},
		{`1e3`, "1000", true},
		{`null`, "", false},
		{`{"a":1}`, "", false},
		{`[1,2]`, "", false},
		{`"unterminated`, "", false},
		{`truthy`, "", false},
		{`falsey`, "", false},
		{`not-a-number`, "", false},
	}
	for _, c := range cases {
		got, ok := RawScalarString([]byte(c.raw))
		if ok != c.ok || got != c.want {
			t.Errorf("RawScalarString(%q) = %q,%v want %q,%v", c.raw, got, ok, c.want, c.ok)
		}
	}
}

// The same logical value must match selectors and mint labels alike in logfmt and JSON, so
// logfmt escapes are decoded.
func TestLogfmtValuesUnescaped(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("msg")
	ki.Add("plain")
	var f Fields
	f.Reset(`msg="a \"b\" c" plain=ok`)
	if got := ki.Get(&f, "msg"); got != `a "b" c` {
		t.Fatalf("msg = %q, want unescaped", got)
	}
	if got := ki.Get(&f, "plain"); got != "ok" {
		t.Fatalf("plain = %q", got)
	}
}

// Unquoted values hold no escapes: decoding them would strip a Windows path's or a regex's
// backslashes, or put control characters in a label.
func TestUnquotedLogfmtValuesAreVerbatim(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("path")
	ki.Add("re")
	ki.Add("arg")
	var f Fields
	f.Reset(`path=C:\logs\app.log re=\d+\s+ok arg=a\nb`)
	for key, want := range map[string]string{
		"path": `C:\logs\app.log`,
		"re":   `\d+\s+ok`,
		"arg":  `a\nb`,
	} {
		if got := ki.Get(&f, key); got != want {
			t.Errorf("%s = %q; want %q verbatim", key, got, want)
		}
	}
}

// float64 cannot hold a 64-bit id: adjacent ids would share one series while the lifted
// record attribute stayed exact.
func TestIntegerFieldsKeepFullPrecision(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ in, want string }{
		{`9007199254740993`, `9007199254740993`}, // 2^53+1: unrepresentable as float64
		{`1234567890123456789`, `1234567890123456789`},
		{`-42`, `-42`},
		{`3.5`, `3.5`},  // fractions still go through the float path
		{`1e3`, `1000`}, // as do exponents
	} {
		got, ok := RawScalarString([]byte(tc.in))
		if !ok || got != tc.want {
			t.Errorf("RawScalarString(%s) = %q (ok=%v), want %q", tc.in, got, ok, tc.want)
		}
	}
}

// Slots are reused across lines, so a key on one line must not survive into the next, and
// an unregistered key must not resolve.
func TestFieldsSlotsResetBetweenLines(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("a")
	ki.Add("b")
	var f Fields

	f.Reset(`a=1 b=2`)
	if got := ki.Get(&f, "a"); got != "1" {
		t.Fatalf("a = %q, want 1", got)
	}
	if got := ki.Get(&f, "b"); got != "2" {
		t.Fatalf("b = %q, want 2", got)
	}

	// b is absent from this line.
	f.Reset(`a=9`)
	if got := ki.Get(&f, "a"); got != "9" {
		t.Errorf("a = %q, want 9", got)
	}
	if got := ki.Get(&f, "b"); got != "" {
		t.Errorf("b = %q; the previous line's value leaked through the slot", got)
	}

	// A format switch fills the slots from another arm of Parse.
	f.Reset(`{"a":"json"}`)
	if got := ki.Get(&f, "a"); got != "json" {
		t.Errorf("a = %q, want json", got)
	}
	if got := ki.Get(&f, "b"); got != "" {
		t.Errorf("b = %q, want empty", got)
	}

	if got := ki.Get(&f, "never-registered"); got != "" {
		t.Errorf("unregistered key = %q, want empty", got)
	}
}

// An empty value must not trip the zero-length aliasing of the line.
func TestEmptyLogfmtValue(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("a")
	ki.Add("b")
	var f Fields
	f.Reset(`a= b=x`)
	if got := ki.Get(&f, "a"); got != "" {
		t.Errorf("a = %q, want empty", got)
	}
	if got := ki.Get(&f, "b"); got != "x" {
		t.Errorf("b = %q, want x", got)
	}
}

// Values alias the line, so one read out before the Fields is reused must keep its text.
func TestLogfmtValueSurvivesReset(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("msg")
	var f Fields
	f.Reset(`msg=hello`)
	got := ki.Get(&f, "msg")
	f.Reset(`msg=goodbye`)
	if got != "hello" {
		t.Errorf("retained value = %q, want hello", got)
	}
	if now := ki.Get(&f, "msg"); now != "goodbye" {
		t.Errorf("msg = %q, want goodbye", now)
	}
}

// A number must render as it does through the record and lifted-attribute paths
// (logattrs.FloatString): otherwise an unrelated logAttributes rule would rename every
// series labelled by the field.
func TestRawScalarStringMatchesAttributeRendering(t *testing.T) {
	t.Parallel()
	for _, tok := range []string{
		"5e-7", "0.0000005", "1e21", "2.5e22", "1e-6", "1.5e-7", "-3e21", "42.5",
		// Integers and zeros: the canonical spelling is the attribute's.
		"0", "-0", "-0.0", "0.0", "00", "007", "-01", "-007", "1.0", "1e2", "-0.5",
	} {
		got, ok := RawScalarString([]byte(tok))
		if !ok {
			t.Fatalf("RawScalarString(%q) rejected a number", tok)
		}
		want, lifted := liftedRendering(t, tok)
		if !lifted {
			t.Fatalf("logattrs did not lift %q", tok)
		}
		if got != want {
			t.Errorf("RawScalarString(%q) = %q, but the attribute lifted from the same field reads %q", tok, got, want)
		}
	}
}

// liftedRendering is the record-attribute path for a JSON scalar: lifted by logAttributes,
// stored by logattrs.Put, rendered by pcommon.
func liftedRendering(t testing.TB, tok string) (string, bool) {
	t.Helper()
	e, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{{Key: "a"}}})
	if err != nil {
		t.Fatal(err)
	}
	r := e.Extract(`{"a":` + tok + `}`)
	if len(r.Log) == 0 {
		return "", false
	}
	m := pcommon.NewMap()
	logattrs.Put(m, r.Log)
	v, ok := m.Get("a")
	if !ok {
		return "", false
	}
	return v.AsString(), true
}

// A field read off the line must render like the attribute lifted from it, for any token.
// The documented exception, an integer past int64 (IsIntegerToken), is skipped.
func FuzzKeyIndexMatchesLiftedRendering(f *testing.F) {
	for _, seed := range []string{
		"-0", "-0.0", "00", "007", "-01", "0", "1.0", "1e2", "-0.5", "5e-7", "1e21",
		`"s"`, `"esc\"aped"`, "true", "false", "null", "[1]", `{"b":1}`, "1e400", "9007199254740993",
	} {
		f.Add(seed)
	}
	ki := NewKeyIndex()
	ki.Add("a")
	f.Fuzz(func(t *testing.T, tok string) {
		line := `{"a":` + tok + `}`
		// The token as the parser hands it to both paths: tok may carry whitespace or a
		// trailing comma.
		raws, err := ljson.GetPaths([]byte(line), [][]string{{"a"}}, nil)
		if err == nil && len(raws) == 1 && logattrs.IsIntegerToken(raws[0]) {
			if _, err := strconv.ParseInt(string(raws[0]), 10, 64); err != nil {
				t.Skip("past int64: the documented residual")
			}
		}
		var lf Fields
		lf.Reset(line)
		got := ki.Get(&lf, "a")
		want, lifted := liftedRendering(t, tok)
		if !lifted {
			// What cannot be lifted (object, array, null, malformed) reads as absent on
			// the line too.
			if got != "" {
				t.Fatalf("token %q: the line field reads %q but nothing is lifted from it", tok, got)
			}
			return
		}
		if got != want {
			t.Fatalf("token %q: the line field reads %q, the lifted attribute %q", tok, got, want)
		}
	})
}

// `weight=10 disk error` is prose: error must not resolve to "true" and match
// `error=true`. The words are only scanned because of an unrelated '=', so the same
// sentence would resolve two ways.
func TestBareLogfmtKeysResolveToNothing(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("error")
	ki.Add("disk")
	ki.Add("weight")
	for _, line := range []string{`weight=10 disk error`, `disk error`} {
		var f Fields
		f.Reset(line)
		for _, key := range []string{"error", "disk"} {
			if got := ki.Get(&f, key); got != "" {
				t.Errorf("line %q: %s = %q, want nothing (a bare word is not a field)", line, key, got)
			}
		}
	}
	var f Fields
	f.Reset(`weight=10 disk error`)
	if got := ki.Get(&f, "weight"); got != "10" {
		t.Errorf("weight = %q, want 10 — real pairs on the same line still resolve", got)
	}
}

// JSON keeps the first duplicate and logfmt the last. Both inputs are malformed, so the
// difference is documented rather than fixed, here and in pkg/logattrs.
func TestDuplicateKeyResolutionIsAsDocumented(t *testing.T) {
	t.Parallel()
	ki := NewKeyIndex()
	ki.Add("level")
	for line, want := range map[string]string{
		`{"level":"info","level":"warn"}`: "info",
		`level=info level=warn`:           "warn",
	} {
		var f Fields
		f.Reset(line)
		if got := ki.Get(&f, "level"); got != want {
			t.Errorf("line %q: level = %q, want %q", line, got, want)
		}
	}
}
