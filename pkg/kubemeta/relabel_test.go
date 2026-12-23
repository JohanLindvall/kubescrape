// SPDX-License-Identifier: MIT

package kubemeta

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"runtime"
	"strings"
	"testing"
)

// The three shapes whose cost is not proportional to their text, each inside
// an 8 KiB byte ceiling. Measured on the unbounded compile: ~350 MB allocated
// and ~52 MB retained (counted repetition), ~2.5 s to PARSE (case-folded
// ranges), ~80 MB and ~250 ms to parse (merged Unicode tables). The bound must
// refuse every one of them without paying for it — the allocation assertion is
// what shows the refusal came from measuring rather than from compiling.
//
// Reverse-patch check: with RelabelRegexCost reduced to a plain
// regexp.Compile, every case fails both assertions.
func TestRelabelRegexCostRefusesAmplifyingShapesWithoutCompilingThem(t *testing.T) {
	cases := map[string]string{
		"counted repetition": strings.Repeat("a{1000}", 1170),
		"case-folded ranges": "(?i)" + strings.Repeat(`[B-\x{1E942}]`, 500),
		"merged unicode":     "[" + strings.Repeat(`\pL`, 2700) + "]",
		"unicode classes":    strings.Repeat(`\pL`, 2700),
		"negated unicode":    strings.Repeat(`\PL`, 2700),
		"repeated literal":   "(?:abcdefghijklmnopq){1000}",
		"octal ranges":       "(?i)[" + strings.Repeat(`A-\777`, 1364) + "]",
	}
	for name, regex := range cases {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := RelabelRegexCost(regex)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, ErrRelabelRegexTooLarge) {
				t.Fatalf("RelabelRegexCost error = %v, want ErrRelabelRegexTooLarge", err)
			}
			if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
				t.Errorf("measuring the regex allocated %d bytes: it was compiled or fully parsed to be refused", got)
			}
			if _, err := CompileRelabelRegex(regex); !errors.Is(err, ErrRelabelRegexTooLarge) {
				t.Errorf("CompileRelabelRegex error = %v: the agent's compile must refuse what the parse door refuses", err)
			}
		})
	}
}

// The legitimately-large shape — one keep allowlist with a long alternation,
// filling the whole 8 KiB byte budget — and the ordinary ones must all fit.
func TestRelabelRegexCostAdmitsOrdinaryAndAllowlistRegexes(t *testing.T) {
	var names []string
	for i := 0; ; i++ {
		n := fmt.Sprintf("app_%d_http_request_duration_seconds_bucket", i)
		if len(strings.Join(append(names, n), "|")) > 8<<10 {
			break
		}
		names = append(names, n)
	}
	allow := strings.Join(names, "|")
	for _, regex := range []string{
		"", ".*", "(.*)_total", "[a-z0-9_]+", `\p{L}+`, `[\p{L}\p{N}_]+`, `[\p{L}\p{N}_]{1,63}`, "(?i)[a-z]+", "(?i)(get|post)",
		"[0-9a-f]{64}", ".{1,1000}", "(?i)[^x]", allow, "(?i)" + allow[:len(allow)-8],
	} {
		cost, err := RelabelRegexCost(regex)
		if err != nil {
			t.Errorf("RelabelRegexCost(%.40q) = %d, %v: an ordinary regex was refused", regex, cost, err)
		}
	}
}

// The parse door validates with RelabelRegexCost and the agent compiles with
// CompileRelabelRegex; they must agree on what is a regex at all.
func TestRelabelRegexCostAgreesWithCompile(t *testing.T) {
	for _, regex := range []string{
		"a)|(b", "(", "[", "]", `\`, `\q`, `\_`, `\1`, `\8`, `\01`, `\0`, `\101`, `[\1]`, `[\01-\07]`,
		`\x41`, `\x4`, `\xZZ`, `\x{}`, `\x{41}`, `\x{110000}`, `\x{10FFFF}`, `[\x{41}-\x{5A}]`, `[z-a]`,
		`[a-]`, `[-a]`, `[]a]`, `[^]a]`, `[^]`, `[]`, `[a-\d]`, `[\d-z]`, `[[:alpha:]]`, `[[:foo:]]`, `[[:alpha]`,
		`\pL`, `\p{Greek}`, `\p{Foo}`, `\p`, `[\p`, `\p{L`, `[\pL-z]`, `\PL`, `\p{^L}`, `\QA[B\E`, `\Q[`,
		`(?i)[a-z]`, `(?i:x)`, `(?P<n>x)`, `(?<n>x)`, `(?z)`, "\xff", "[\xff]", `[\b]`, `[\Q]`, `a{1001}`,
		`(?i)[Ā-ſ]`, `[\a\f\n\r\t\v]`, `[\z]`, `[\-]`, `[a\-z]`,
	} {
		_, costErr := RelabelRegexCost(regex)
		_, compileErr := regexp.Compile(anchoredRelabelRegex(regex))
		if (costErr == nil) != (compileErr == nil) {
			t.Errorf("%q: RelabelRegexCost error %v, regexp.Compile error %v", regex, costErr, compileErr)
		}
	}
}

// Go's one-pass program would copy a repeated class's ranges into every
// instruction, which the cost does not charge for.
func TestCompiledRelabelRegexRetainsLittleMemory(t *testing.T) {
	var class strings.Builder
	for i := range rune(2600) {
		class.WriteRune(0x3000 + 2*i) // every other rune, so no two merge into a range
	}
	for name, regex := range map[string]string{
		"wide class":    "[" + class.String() + "]{980}",
		"unicode class": `\pL{980}`,
	} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			re, err := CompileRelabelRegex(regex)
			if err != nil {
				t.Fatal(err)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			got := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			t.Logf("retains %d KiB", got>>10)
			if got > 256<<10 {
				t.Errorf("retains %d KiB, want under 256 KiB", got>>10)
			}
			runtime.KeepAlive(re)
		})
	}
}

func TestCompiledRelabelRegexMatchesTheAnchoredSource(t *testing.T) {
	for _, regex := range []string{
		"", "a", "a|ab", "a)|(b", "(?i)ab", "a.*", "(a+)(b*)", `[\p{L}\p{N}_]{1,3}`, "^ab$", `\Qa\E`, "(?m)a$",
	} {
		got, err := CompileRelabelRegex(regex)
		if err != nil {
			t.Fatalf("%q: %v", regex, err)
		}
		want := regexp.MustCompile(anchoredRelabelRegex(regex))
		for _, s := range []string{"", "a", "b", "ab", "AB", "aab", "ba", "xab", "é_1", "abcd", "a\nb", "a\n"} {
			if g, w := got.MatchString(s), want.MatchString(s); g != w {
				t.Errorf("%q on %q: match = %v, want %v", regex, s, g, w)
			}
		}
	}
}

func BenchmarkRelabelRegexMatch(b *testing.B) {
	for _, bc := range []struct{ name, regex, value string }{
		{"allowlist", "apiserver_request_total|container_memory_rss|etcd_db_total_size|go_goroutines|http_requests_total|kube_pod_info|node_load1|process_cpu_seconds_total|scheduler_pending_pods|up", "process_cpu_seconds_total"},
		{"label", `[\p{L}\p{N}_]{1,63}`, "checkout_service_primary"},
		{"suffix", "(.*)_bucket", "http_request_duration_seconds_bucket"},
	} {
		compiled, err := CompileRelabelRegex(bc.regex)
		if err != nil {
			b.Fatal(err)
		}
		for _, v := range []struct {
			name string
			re   *regexp.Regexp
		}{{"stdlib", regexp.MustCompile(anchoredRelabelRegex(bc.regex))}, {"relabel", compiled}} {
			b.Run(bc.name+"/"+v.name, func(b *testing.B) {
				for b.Loop() {
					v.re.MatchString(bc.value)
				}
			})
		}
	}
}

// Under (?i) the parser folds every rune of a class range one at a time.
func TestOnlyWideFoldedClassRangesAreRefused(t *testing.T) {
	cases := []struct {
		regex string
		over  bool
	}{
		{`(?i)[B-\x{1E942}]`, true},
		{"(?i)[B-\U0001E942]", true},
		{`(?s-m:x)(?mi:[B-\x{1E942}])`, true},
		{`[B-\x{1E942}]`, false}, // no folding
		{"(?i)[à-ü]", false},
		{`(?i)[a-z0-9_\w-\.]+-\d+`, false},
		{`(?i)[\x00-\x1f]`, false},
		{"(?i)[" + strings.Repeat(`\101-\132`, 900) + "]", false},
		{"(?i)foo-日本", false}, // no class
		{"(?i)" + strings.Repeat("[a-z]", 1600), false},
		{`(?i)[\x41-\x5A]`, false},
	}
	for _, c := range cases {
		_, err := RelabelRegexCost(c.regex)
		if got := errors.Is(err, ErrRelabelRegexTooLarge); got != c.over {
			t.Errorf("%q: refused as too large = %v, want %v (err %v)", c.regex, got, c.over, err)
		}
	}
}

// The cost upper-bounds the program the compiler builds, the same way the
// compiler's own size check does.
func TestRelabelRegexCostBoundsTheCompiledProgram(t *testing.T) {
	for _, regex := range []string{
		"a{2,5}", "a{2,}", "a{0,}", "a{0}", "(a|b)*c+d?", "(?i)abc", "(a*)*", "[a-z]{3}(?:x|yz){1,4}", "^$",
		strings.Repeat("a{100}", 10), "(?:)", "a|b|c|dd",
	} {
		cost, err := RelabelRegexCost(regex)
		if err != nil {
			t.Fatalf("%q: %v", regex, err)
		}
		if n := compiledInsts(t, regex); n > cost+2 {
			t.Errorf("%q: compiles to %d instructions, cost %d", regex, n, cost)
		}
	}
}

// compiledInsts is the instruction count of the program regexp.Compile builds
// for regex: its own tree plus the Fail and Match instructions every program
// carries.
func compiledInsts(t testing.TB, regex string) int {
	re, err := syntax.Parse(anchoredRelabelRegex(regex), syntax.Perl)
	if err != nil {
		t.Fatal(err)
	}
	prog, err := syntax.Compile(re.Simplify())
	if err != nil {
		t.Fatal(err)
	}
	return len(prog.Inst)
}
