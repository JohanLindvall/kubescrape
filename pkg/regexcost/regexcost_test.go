// SPDX-License-Identifier: MIT

package regexcost

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"runtime"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
	"unsafe"
)

func parse(t *testing.T, pat string) *syntax.Regexp {
	t.Helper()
	re, err := syntax.Parse(pat, syntax.Perl) // the flags regexp.Compile parses with
	if err != nil {
		t.Fatal(err)
	}
	return re
}

// realInsts is what regexp.Compile actually builds for pat.
func realInsts(t *testing.T, pat string) int {
	t.Helper()
	prog, err := syntax.Compile(parse(t, pat).Simplify())
	if err != nil {
		t.Fatal(err)
	}
	return len(prog.Inst)
}

// Beside a small charge for its class ranges, the estimate is regexp/syntax's
// own arithmetic, so it tracks the real program for a human-written pattern and
// for every multiplier shape.
func TestInstsTracksTheRealProgram(t *testing.T) {
	const limit = 1 << 20
	for _, pat := range []string{
		`literal`,
		`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`,
		`^(\S+) (\S+) (\S+) \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+) "([^"]*)" "([^"]*)"$`,
		`.{0,1000}`,
		`\w{1000}`,
		`(?:abcdefghijklmnopqrst){1000}`,
		strings.Repeat(`\w{1000}`, 15),
		`a+b*c?d{3,}e{2,5}`,
		`x{999}|y{999}|z{999}`,
	} {
		est, real := Insts(parse(t, pat), limit), realInsts(t, pat)
		// The estimate may run slightly over (class tables, and the pessimistic
		// star) or under by the fixed instructions every program carries; never
		// by a factor.
		if diff := est - real; diff < -4 || diff > real/50+8 {
			t.Errorf("%q: estimated %d instructions, the compiled program has %d", pat, est, real)
		}
	}
}

// Past the limit the estimate saturates at limit+1 — whatever the shape that
// crosses it: a concatenation, an alternation, or a counted repeat of a
// subexpression that is itself already past the limit.
func TestInstsSaturatesAtLimitPlusOne(t *testing.T) {
	var alt []string
	for c := 'a'; c <= 't'; c++ {
		alt = append(alt, string(c)+"{999}") // distinct, or the parser factors them
	}
	for _, tc := range []struct {
		pat   string
		limit int
	}{
		{strings.Repeat(`\w{1000}`, 1000), 1 << 14},
		{strings.Join(alt, "|"), 1 << 13},
		{`(?:` + strings.Repeat("ab", 4500) + `){2}`, 1 << 13}, // regexp caps nested counts, not a repeated literal
	} {
		if got := Insts(parse(t, tc.pat), tc.limit); got != tc.limit+1 {
			t.Errorf("%.40q: Insts = %d, want the saturation value %d", tc.pat, got, tc.limit+1)
		}
	}
	// And a pattern under the limit is not saturated.
	if got := Insts(parse(t, `abc`), 8); got != 3 {
		t.Errorf("Insts(abc) = %d, want 3", got)
	}
}

// A class adds its range table once, however often it is repeated.
func TestInstsChargesClassTables(t *testing.T) {
	const limit = 1 << 14
	for _, tc := range []struct {
		pat      string
		min, max int
	}{
		{`^(\S+) (\S+) (\S+) \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+) "([^"]*)" "([^"]*)"$`, 67, 75},
		{`\w{1000}`, 1001, 1001},
		{`[\pL\pN_]+`, 150, 250},
		{`[\pL\pN_]{1,63}`, 270, 370},
		{"x" + strings.Repeat(`\pL`, 2700), limit + 1, limit + 1},
	} {
		if got := Insts(parse(t, tc.pat), limit); got < tc.min || got > tc.max {
			t.Errorf("%.60q: Insts = %d, want %d to %d", tc.pat, got, tc.min, tc.max)
		}
	}
}

func TestParseCostReadsRangeBounds(t *testing.T) {
	const folded = 0x1e942 - 'B' + 1
	for _, tc := range []struct {
		pat   string
		extra int // beyond one unit per byte
	}{
		{`[B-\x{1E942}]`, 0}, // no folding
		{`(?i)[B-\x{1E942}]`, folded},
		{"(?i)[B-\U0001E942]", folded},
		{`(?s-m:x)(?mi:[B-\x{1E942}])`, folded},
		{`(?i)[a--\x{1E942}]`, 0x1e942 - 'A' + 1}, // the second - opens the range
		{`(?i)\Q\\E[B-\x{1E942}]`, folded},
		{`(?i)\Q\x{\E[B-\x{1E942}]`, folded},
		{`(?i)[\x00-\x1f]`, 0},
		{`(?i)[\001-\037]`, 0},
		{`(?i)[\x41-\x5A]`, 26},
		{`(?i)[\t-\x{10FFFF}]`, 0}, // taken whole
		{`(?i)[\a-\r]`, 0},
		{`(?i)[\f-\x{17F}]`, 0x17f - 'A' + 1},
		{`(?i)[A-\777]`, 0o777 - 'A' + 1},
		{`(?i)[\x00-\x{10FFFF}]`, 0},     // taken whole
		{`(?i)[\x{1F600}-\x{1F64F}]`, 0}, // beyond every foldable rune
		{`(?i)foo-\x{1E942}`, 0},         // no class
		{`\pL\PN`, 2 * unicodeClassCharge},
		{`\\pL`, 0},
	} {
		if got := ParseCost(tc.pat) - len(tc.pat); got != tc.extra {
			t.Errorf("%q: ParseCost beyond the text = %d, want %d", tc.pat, got, tc.extra)
		}
	}
}

func TestParseCostFromSkipsRangesEndingBelowTheBound(t *testing.T) {
	for _, tc := range []struct {
		pat   string
		extra int
	}{
		{`(?i)[a-z][\101-\132][\x41-\x5A]`, 0},
		{`(?i)[A-\200]`, 0o200 - 'A' + 1},
		{`(?i)[a-z\pL]`, unicodeClassCharge},
	} {
		if got := ParseCostFrom(tc.pat, utf8.RuneSelf) - len(tc.pat); got != tc.extra {
			t.Errorf("%q: cost beyond the text = %d, want %d", tc.pat, got, tc.extra)
		}
	}
}

// unicodeClassCharge must cover the ranges the parser appends for any \p name
// it accepts — the table plus its fold table — or a class of many of them is
// under-charged.
func TestUnicodeClassChargeCoversEveryTable(t *testing.T) {
	ranges := func(tab *unicode.RangeTable) int {
		if tab == nil {
			return 0
		}
		// appendTable adds a stride-1 range whole and every rune of a wider
		// stride on its own.
		n := 0
		add := func(lo, hi, stride uint32) {
			if stride == 1 {
				n++
			} else {
				n += int((hi-lo)/stride) + 1
			}
		}
		for _, r := range tab.R16 {
			add(uint32(r.Lo), uint32(r.Hi), uint32(r.Stride))
		}
		for _, r := range tab.R32 {
			add(r.Lo, r.Hi, r.Stride)
		}
		return n
	}
	check := func(kind, name string, tab, fold *unicode.RangeTable) {
		if n := ranges(tab) + ranges(fold); n > unicodeClassCharge {
			t.Errorf("%s %s appends %d ranges, over unicodeClassCharge %d", kind, name, n, unicodeClassCharge)
		}
	}
	for name, tab := range unicode.Categories {
		check("category", name, tab, unicode.FoldCategory[name])
	}
	for name, tab := range unicode.Scripts {
		check("script", name, tab, unicode.FoldScript[name])
	}
}

func TestParseRefusesSlowPatterns(t *testing.T) {
	for _, pat := range []string{
		"(?i)" + strings.Repeat(`[B-\x{1E942}]`, 500),
		"(?i)[" + strings.Repeat(`A-\777`, 1364) + "]",
		"[" + strings.Repeat(`\pL`, 2700) + "]",
	} {
		var syn *syntax.Error
		if _, err := Parse(pat); !errors.As(err, &syn) || syn.Code != syntax.ErrLarge {
			t.Errorf("%.40q: refused as ErrLarge = false (refused at all: %v)", pat, err != nil)
		}
	}
}

// retained is what compiling pat holds beyond its parsed tree.
func retained(t *testing.T, pat string) int64 {
	t.Helper()
	tree := parse(t, pat)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	re, _, err := Compile(pat, tree)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(re)
	runtime.KeepAlive(tree)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

// Compile relies on a regexp internal: a one-pass program is built only for a
// pattern whose first instruction is ^.
func TestCompileRetainsNoLargeOnePassProgram(t *testing.T) {
	for _, pat := range []string{
		`^\pL{980}$`, `\A\pL{980}$`, `^(?:[\p{L}\p{N}_]{980})$`, `(?:^\pL{490}$){1}`, `(?:^)+\pL{980}$`, `^a$|^\pL{980}$`,
		`^(?:[\p{L}\p{N}_]{1,63})$`,
		`^` + strings.Repeat(`(`, 400) + `\pL` + strings.Repeat(`)`, 400) + `$`, // each group copies the class
	} {
		if got := retained(t, pat); got > 256<<10 {
			t.Errorf("%.60q retains %d bytes, want under 256 KiB", pat, got)
		}
	}
}

// Every shape that makes the one-pass program copy ranges, as large as
// maxOnePassRanges lets it grow.
func TestLargestKeptOnePassProgramRetainsLittle(t *testing.T) {
	for _, shape := range []struct {
		name string
		pat  func(n int) string
	}{
		{"repeated class", func(n int) string { return fmt.Sprintf(`^\pL{%d}$`, n) }},
		{"repeated small class", func(n int) string { return fmt.Sprintf(`^[acegikmo]{%d}$`, n) }},
		{"optional copies", func(n int) string { return fmt.Sprintf(`^(?:\pL-){0,%d}$`, n) }},
		{"nested groups", func(n int) string {
			return `^` + strings.Repeat(`(`, n) + `\pL` + strings.Repeat(`)`, n) + `$`
		}},
		{"many groups after a class", func(n int) string { return `^a` + strings.Repeat(`()`, n) + `\pL$` }},
		{"wide alternation", func(n int) string {
			var alts []string
			for i := range n {
				alts = append(alts, string(rune(0x4e00+2*i))+"x")
			}
			return `^(?:` + strings.Join(alts, "|") + `)$`
		}},
		{"optional chain", func(n int) string {
			var sb strings.Builder
			for i := range n {
				sb.WriteString(string(rune(0x4e00+2*i)) + "?")
			}
			return `^` + sb.String() + `$`
		}},
	} {
		kept := 0
		for n := 1; n <= 990; n++ {
			if pat := shape.pat(n); onePassRanges(parse(t, pat)) <= maxOnePassRanges {
				kept = n
			}
		}
		if kept == 0 {
			t.Errorf("%s: no size keeps the one-pass program", shape.name)
			continue
		}
		pat := shape.pat(kept)
		got := retained(t, pat)
		t.Logf("%s: n=%d, %d ranges estimated, %d KiB retained", shape.name, kept, onePassRanges(parse(t, pat)), got>>10)
		if got > 512<<10 {
			t.Errorf("%s: retains %d bytes, want under 512 KiB", shape.name, got)
		}
	}
}

func TestCompileKeepsOnePassForPlainPatterns(t *testing.T) {
	for _, pat := range []string{
		`^(?:apiserver_request_(total|duration_seconds_(bucket|sum|count)))$`,
		`^(?:` + strings.Join(allowlist, "|") + `)$`,
		`^(\S+) (\S+) (\S+) \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+)$`,
		`^\pL\d+$`,
	} {
		re, source, err := Compile(pat, parse(t, pat))
		if err != nil {
			t.Fatal(err)
		}
		if re.String() != pat || source != pat {
			t.Errorf("%q compiled as %q", pat, re)
		}
	}
}

// The source must share the regexp's own copy of the text.
func TestCompileReturnsThePatternItRetains(t *testing.T) {
	for _, pat := range []string{`foo`, `^\pL{980}$`, `(?:)^\pL{980}$`} {
		re, source, err := Compile(pat, parse(t, pat))
		if err != nil {
			t.Fatal(err)
		}
		held := re.String()
		if source != pat || unsafe.StringData(source) != unsafe.StringData(held[len(held)-len(pat):]) {
			t.Errorf("%q: source %q is not the retained text", pat, source)
		}
	}
}

var allowlist = strings.Fields(`http_requests_total http_request_duration_seconds go_goroutines
	go_gc_duration_seconds process_cpu_seconds_total process_resident_memory_bytes node_cpu_seconds_total
	node_memory_MemAvailable_bytes node_filesystem_avail_bytes node_load1 kube_pod_info kube_pod_status_phase
	kube_deployment_status_replicas container_cpu_usage_seconds_total container_memory_working_set_bytes
	container_network_receive_bytes_total apiserver_request_total apiserver_request_duration_seconds_bucket
	etcd_server_has_leader workqueue_depth`)

func TestCompileMatchesLikeRegexp(t *testing.T) {
	for _, pat := range []string{
		`^(a+)(b*)$`, `^a|b`, `a|^b`, `(^a)b`, `^(?i)AB$`, `(?i)^ab$`, `(?m)^b$`, `^\Qa(b`, `(?U)^a+`, `^`, ``, `foo`,
	} {
		want := regexp.MustCompile(pat)
		got, _, err := Compile(pat, parse(t, pat))
		if err != nil {
			t.Fatalf("%q: %v", pat, err)
		}
		for _, s := range []string{"", "a", "b", "ab", "AB", "aab", "xb", "a\nb", "a(b", "foo"} {
			if g, w := got.FindAllStringSubmatchIndex(s, -1), want.FindAllStringSubmatchIndex(s, -1); !slices.EqualFunc(g, w, slices.Equal) {
				t.Errorf("%q on %q: %v, want %v", pat, s, g, w)
			}
		}
	}
}

func BenchmarkAnchoredMatch(b *testing.B) {
	for _, tc := range []struct{ name, pat, text string }{
		{"accessLog", `^(\S+) (\S+) (\S+) \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\d+)$`,
			`10.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /apache_pb.gif HTTP/1.0" 200 2326`},
		{"allowlist", `^(?:` + strings.Join(allowlist, "|") + `)$`, allowlist[15]},
		{"apiserver", `^(?:apiserver_request_(total|duration_seconds_(bucket|sum|count)))$`, `apiserver_request_duration_seconds_count`},
		{"wideClass", `^(?:[\p{L}\p{N}_]{1,63})$`, allowlist[15]},
	} {
		tree, err := Parse(tc.pat)
		if err != nil {
			b.Fatal(err)
		}
		re, _, err := Compile(tc.pat, tree)
		if err != nil {
			b.Fatal(err)
		}
		for name, re := range map[string]*regexp.Regexp{"stdlib": regexp.MustCompile(tc.pat), "Compile": re} {
			b.Run(tc.name+"/"+name, func(b *testing.B) {
				for b.Loop() {
					re.FindStringSubmatchIndex(tc.text)
				}
			})
		}
	}
}
