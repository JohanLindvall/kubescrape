// SPDX-License-Identifier: MIT

package logscrub

import (
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func mustNew(t *testing.T, cfg Config) *Scrubber {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDefaultsRedact(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := map[string]string{
		"Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig done": "Authorization: Bearer [REDACTED] done",
		"authorization: basic dXNlcjpwYXNz":                           "authorization: basic [REDACTED]",
		`retry with api_key=sk-12345 next`:                            "retry with api_key=[REDACTED] next",
		`{"password": "hunter2", "user": "bob"}`:                      `{"password": "[REDACTED]", "user": "bob"}`,
		"leaked AKIAIOSFODNN7EXAMPLE in env":                          "leaked [REDACTED] in env",
	}
	for in, want := range cases {
		if got := s.Scrub(in); got != want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", in, got, want)
		}
	}
}

// An unquoted secret-kv value ends at the first space, so secret-kv running
// first would destroy the PEM header private-key matches on.
func TestPrivateKeyAfterSecretKeyIsRedactedWhole(t *testing.T) {
	const in = "loaded SECRET_KEY=-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA\n-----END RSA PRIVATE KEY----- from env"
	const want = "loaded SECRET_KEY=[REDACTED] from env"
	for name, builtin := range map[string][]string{
		"defaults":         {"defaults"},
		"pinned list":      {"bearer", "basic-auth", "secret-kv", "aws-key", "private-key", "url-userinfo"},
		"opt-ins first":    {"email", "credit-card", "defaults"},
		"private key last": {"secret-kv", "email", "credit-card", "private-key"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := mustNew(t, Config{Builtin: builtin}).Scrub(in); got != want {
				t.Errorf("Scrub(%q)\n got %q\nwant %q", in, got, want)
			}
		})
	}
}

// ScrubUncounted is for a record an earlier pass already counted, such as a tailer rewind
// (logchain.Input.Observed).
func TestScrubUncountedRedactsIdenticallyAndCountsNothing(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}, Rules: []Rule{{Name: "uncounted-probe", Regexp: `pin=\d+`}}})
	in := "Authorization: Bearer abc.def.ghi pin=1234"
	c := obs.LogScrubbed.WithLabelValues("uncounted-probe")
	before := c.Value()
	if got, want := s.ScrubUncounted(in), s.Scrub(in); got != want {
		t.Fatalf("ScrubUncounted = %q, Scrub = %q: the redaction must not depend on the count", got, want)
	}
	if got := c.Value() - before; got != 1 {
		t.Fatalf("kubescrape_log_scrubbed_total{pattern=uncounted-probe} moved by %v, want 1 (Scrub's, not ScrubUncounted's)", got)
	}
}

func TestNoMatchReturnsSameString(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	in := "a perfectly innocuous log line with nothing sensitive"
	if got := s.Scrub(in); got != in {
		t.Fatalf("changed an innocuous line: %q", got)
	}
	allocs := testing.AllocsPerRun(200, func() { _ = s.Scrub(in) })
	if allocs != 0 {
		t.Fatalf("no-match path allocates: %v allocs", allocs)
	}
}

func TestOptInPatternsAndUserRules(t *testing.T) {
	// email and credit-card are opt-in.
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	if got := s.Scrub("mail bob@example.com now"); !strings.Contains(got, "bob@example.com") {
		t.Fatalf("email redacted by defaults: %q", got)
	}
	s = mustNew(t, Config{Builtin: []string{"email", "credit-card"}})
	if got := s.Scrub("mail bob@example.com now"); strings.Contains(got, "bob@") {
		t.Fatalf("email not redacted: %q", got)
	}
	if got := s.Scrub("paid with 4111 1111 1111 1111 today"); strings.Contains(got, "4111") {
		t.Fatalf("card not redacted: %q", got)
	}

	s = mustNew(t, Config{Rules: []Rule{{Name: "ssn", Regexp: `\b\d{3}-\d{2}-\d{4}\b`, Replacement: "xxx-xx-xxxx"}}})
	if got := s.Scrub("ssn 123-45-6789 on file"); got != "ssn xxx-xx-xxxx on file" {
		t.Fatalf("user rule: %q", got)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := New(Config{Builtin: []string{"no-such"}}); err == nil {
		t.Fatal("unknown builtin must fail fast")
	}
	if _, err := New(Config{Rules: []Rule{{Regexp: "("}}}); err == nil {
		t.Fatal("invalid regexp must fail fast")
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("empty config must fail fast")
	}
}

func BenchmarkScrubNoMatch(b *testing.B) {
	s, _ := New(Config{Builtin: []string{"defaults"}})
	line := `2026-07-24T10:00:00Z INFO handled request path=/api/v1/resource status=200 duration=12ms`
	b.ReportAllocs()
	for b.Loop() {
		_ = s.Scrub(line)
	}
}

// The prefilter must not be narrower than the case-insensitive regexes.
func TestScrubMixedCaseKeywords(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := []string{
		"authorization: bEaReR abc123XYZ.tok.sig",
		"pAsSwOrD=hunter2",
		"ApIkEy: sekret-value",
	}
	for _, in := range cases {
		if got := s.Scrub(in); !strings.Contains(got, "[REDACTED]") {
			t.Errorf("mixed-case not redacted: %q -> %q", in, got)
		}
	}
}

// A connection string's password has no key=value shape for secret-kv to match.
func TestURLUserinfoRedacted(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, tc := range []struct{ in, wantNot string }{
		{`dial failed: postgres://svc:s3cr3t@db-1:5432/app`, "s3cr3t"},
		{`DATABASE_URL=mysql://root:hunter2@10.0.0.5/db`, "hunter2"},
		{`amqp://guest:guest@rabbit:5672/`, "guest:guest@"},
	} {
		got := s.Scrub(tc.in)
		if strings.Contains(got, tc.wantNot) {
			t.Errorf("credential survived: %q -> %q", tc.in, got)
		}
		if !strings.Contains(got, redacted) {
			t.Errorf("nothing redacted in %q -> %q", tc.in, got)
		}
	}
	plain := "GET https://api.example.com/v1/things?page=2"
	if got := s.Scrub(plain); got != plain {
		t.Errorf("over-redacted a plain URL: %q -> %q", plain, got)
	}

	// Only the password goes: the rest makes a dial failure diagnosable, and logAttributes
	// and enrich parse it afterwards.
	const dsn = "connect failed: https://user:hunter2@host/path?retry=1"
	if got := s.Scrub(dsn); got != "connect failed: https://user:[REDACTED]@host/path?retry=1" {
		t.Errorf("userinfo redaction must replace the password and nothing else:\n  in:  %s\n  out: %s", dsn, got)
	}
}

// A password may contain '@'. Stopping at the first one would report a redaction with most
// of the credential still on the line. The match runs to the last '@' in the token;
// TestURLUserinfoDoesNotEatSurroundingContent pins what bounds the token.
func TestURLUserinfoRedactsPasswordContainingAtSign(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		{`dial failed: postgres://svc:p@ss@db-1:5432/app`, `dial failed: postgres://svc:[REDACTED]@db-1:5432/app`},
		{`{"dsn":"postgres://u:p@ss@h/db"}`, `{"dsn":"postgres://u:[REDACTED]@h/db"}`},
		{`redis://:h@nt@r2@cache:6379`, `redis://:[REDACTED]@cache:6379`},
		{`connect failed: https://user:hunter2@host/path?retry=1`, `connect failed: https://user:[REDACTED]@host/path?retry=1`},
		{`amqp://guest:guest@rabbit:5672/`, `amqp://guest:[REDACTED]@rabbit:5672/`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// Scrubbing runs before logAttributes, enrich, logMetrics and the rules, so eating past
// the credential destroys the fields they read.
func TestURLUserinfoDoesNotEatSurroundingContent(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		`{"msg":"connecting","dsn":"redis://cache:6379","user":"admin@corp.com"}`,
		`endpoint=amqp://rabbit:5672,owner=ops@corp.com`,
		`see http://docs.example.com:8080/guide and mail ops@corp.com`,
		// Request URLs without a credential; `://` sends both lines to the regex.
		`{"level":"info","url":"https://api.example.com/v1/items?since=2026-01-01","status":200}`,
		`time="2026-07-30T10:00:00Z" msg="GET https://svc/health 200"`,
		// `host:port` looks like `user:password`: an unbounded password class would run
		// from the port to the later '@', eating the fields between.
		`{"level":"info","upstream":"https://api.example.com:443","actor":"alice@corp.com","url":"https://api.example.com/v1/items?since=2026-01-01"}`,
	} {
		if got := s.Scrub(in); got != in {
			t.Errorf("no credential present, but the line was rewritten:\n  in:  %s\n  out: %s", in, got)
		}
	}
	// The empty-user spelling, standard for Redis, is redacted.
	const redis = `redis://:hunter2@cache:6379`
	got := s.Scrub(redis)
	if !strings.Contains(got, redacted) || strings.Contains(got, "hunter2") {
		t.Errorf("empty-user credential not redacted: %q -> %q", redis, got)
	}
}

// hostileLine is 1 MiB of secret-kv keywords with no assignment. The scrubber runs on the
// one goroutine that reads every log file on the node, so its cost is latency.
func hostileLine() string {
	return strings.Repeat("token secret password key ", (1<<20)/26)
}

func BenchmarkScrubHostileLongLine(b *testing.B) {
	s, _ := New(Config{Builtin: []string{"defaults"}})
	line := hostileLine()
	b.SetBytes(int64(len(line)))
	b.ReportAllocs()
	for b.Loop() {
		if got := s.Scrub(line); len(got) != len(line) {
			b.Fatal("the hostile line must not be redacted")
		}
	}
}

// Keywords without an assignment cannot match, so such a line must not reach the regex,
// which would walk all of it on the node's only sweep goroutine.
func TestSecretKVPrefilterRejectsUnmatchableLines(t *testing.T) {
	p := builtins["secret-kv"]
	for _, in := range []string{
		"token",
		"a bare key in prose",
		"the secret of success",
		"password", // keyword with no value
		"token_count 42",
		"secretName my-tls-cert",
		"tokenizer bert-base",
		"idempotency key was reused",
		"apikey",
		"password=", // separator but no value
		"password=  ",
		`{"secret": }`,
	} {
		if p.prefilter(in) {
			t.Errorf("prefilter admitted an unmatchable line (the regex then pays for the whole record): %q", in)
		}
		if p.re.MatchString(in) {
			t.Errorf("setup: %q was supposed to be unmatchable", in)
		}
	}
}

// altCaseASCII alternates ASCII case (sEcReT).
func altCaseASCII(w string) string {
	b := []byte(strings.ToLower(w))
	for i := 1; i < len(b); i += 2 {
		if 'a' <= b[i] && b[i] <= 'z' {
			b[i] -= 'a' - 'A'
		}
	}
	return string(b)
}

// A shape the regex matches and the prefilter rejects is a secret shipped in clear. The
// keywords and suffixes come from the vocabulary tables, so new words are covered.
func TestSecretKVPrefilterCoversEveryMatchingShape(t *testing.T) {
	p := builtins["secret-kv"]
	var keywords []string
	for _, parts := range kvKeywords {
		for _, w := range kvExpand(parts) {
			keywords = append(keywords, w, strings.ToUpper(w), altCaseASCII(w))
		}
	}
	suffixes := []string{""}
	for _, w := range kvSuffixes {
		suffixes = append(suffixes, "_"+w, "-"+strings.ToUpper(w), altCaseASCII(w))
	}
	prefixes := []string{"", "x_", "MY.", "aws-", "{\"", "  ", `{\"`}
	// The escape-quoted separators are from a message stringified into a JSON field.
	seps := []string{":", "=", " : ", "\t=\t", "\": \"", "'='", `\": \"`, `\'=\'`,
		":=", " := ", "=>", `"=>`, `\" => `, "==", " == "}
	// "\vraw": \v is not in Go regexp's \s, so it can start a value and is not whitespace.
	// Next come values embedding the other quote kind, then escape-quoted values and a
	// bare backslash value, and last plainly quoted values carrying an escaped quote,
	// which the prefilter must walk past too.
	values := []string{"hunter2", "0", `"quoted"`, "sk-12345", "\vraw", `"don't"`, `'a"b'`, `"'"`,
		`\"escaped\"`, `\'escaped\'`, `C:\Users\svc`,
		`"a\"b"`, `'a\'b'`, `"C:\Users\svc"`,
		`("x")`, `(x)`, `Some("x")`, `Some(\"x\")`, `["x","y"]`, `[ 'x' 'y' ]`, `[\"x\"]`, `Some(["x"])`, `[""]`,
		`[]`, `[1, 2]`, `[\n  \"x\"]`, `Some(\n  'x')`, `[\n]`}
	matched := 0
	for _, kw := range keywords {
		for _, pre := range prefixes {
			for _, suf := range suffixes {
				for _, sep := range seps {
					for _, val := range values {
						line := pre + kw + suf + sep + val
						if !p.re.MatchString(line) {
							continue
						}
						matched++
						if !p.prefilter(line) {
							t.Fatalf("regex matches %q but the prefilter rejects it: the pattern is skipped and the secret ships unredacted", line)
						}
					}
				}
			}
		}
	}
	// An empty axis would pass vacuously.
	if matched == 0 {
		t.Fatal("cross product produced no matching lines; the derivation is broken")
	}
}

// Any input a built-in's regex matches and its prefilter rejects ships unredacted. Covers
// every built-in with a prefilter.
func FuzzBuiltinPrefiltersNotNarrower(f *testing.F) {
	for _, s := range prefilterProbes {
		f.Add(s)
	}
	for _, s := range []string{
		"password=hunter2", "token_count=42", "SECRET_KEY=abc", `{"secretKey":"x"}`,
		"a perfectly innocuous log line", "pwd:'x'", "api-key\t=\tv", "accessToken: abc",
		"secret_key_ref: db-creds", "AWS_SECRET_ACCESS_KEY=abc", "toKen=abcdef",
		// Each quoted branch excludes only its own quote kind, so the other one is a value
		// byte the prefilter must admit.
		`password="don't tell"`, `secret='he said "go"'`, `password="'"`, `token=''`,
		// Escape-quoted values and keys, from a payload stringified into a JSON field.
		`{"msg":"password=\"hunter2\" tail"}`, `{\"password\":\"hunter2\"}`,
		`password=\'x\'`, `password=\"\"`, `password=\"`, `password=C:\Users\svc`,
		// Plainly quoted values carrying an escaped quote, which is content. The edges are
		// an escaped backslash and a lone trailing backslash, which does not match.
		`{"password":"he said \"hi\" ok"}`, `secret='don\'t tell'`,
		`password="C:\Users\svc"`, `{"password":"a\\","user":"bob"}`, `password="\`,
		`password := "x"`, `{"password"=>"x"}`, `token == \'x\'`, `password==`,
		`password: Some("x")`, `token=("x", "y")`, `{"X-Auth-Token":["x","y"]}`,
		`{\"token\":[\"x\",\"y\"]}`, `{\"token\":[\n \"x\",\n \"y\"]}`, `{"token":[1,2]}`, `{"token":[]}`, `token=[`, `token: Some(`,
	} {
		f.Add(s)
	}
	var gated []pattern
	for _, p := range builtins {
		if p.prefilter != nil {
			gated = append(gated, p)
		}
	}
	f.Fuzz(func(t *testing.T, line string) {
		for _, p := range gated {
			if p.re.MatchString(line) && !p.prefilter(line) {
				t.Fatalf("pattern %q: regex matches %q but the prefilter rejects it", p.name, line)
			}
		}
	})
}

// A quoted secret runs to its closing quote: applying the unquoted delimiters inside it
// would ship the rest of a passphrase in clear.
func TestSecretKVRedactsWholeQuotedValue(t *testing.T) {
	s, err := New(Config{Builtin: []string{"defaults"}})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ in, want string }{
		{`password="hunter2 with spaces"`, `password="[REDACTED]"`},
		{`{"password":"p@ss w0rd"}`, `{"password":"[REDACTED]"}`},
		{`token='part1,part2;part3'`, `token='[REDACTED]'`},
		{`secret="a}b"`, `secret="[REDACTED]"`},
		{`api_key="a&b;c d]e"`, `api_key="[REDACTED]"`},
		// The unquoted form stops at a delimiter, so the surrounding structure survives
		// for the extractors that run after scrubbing.
		{`password=nospaces`, `password=[REDACTED]`},
		{`{"password":nospaces}`, `{"password":[REDACTED]}`},
		// An empty value is not a credential.
		{`password=""`, `password=""`},
	}
	for _, c := range cases {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// A quoted value ends at its own quote kind: stopping `password="don't tell"` at the
// apostrophe would ship `'t tell` in clear.
func TestSecretKVMixedQuoteValues(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := []struct{ in, want string }{
		{`password="don't tell"`, `password="[REDACTED]"`},
		{`{"token":"it's-a-secret"}`, `{"token":"[REDACTED]"}`},
		{`secret='he said "go away"'`, `secret='[REDACTED]'`},
		{`pwd='embedded "quotes" here'`, `pwd='[REDACTED]'`},
		// Only the other quote kind is still a value.
		{`password="'"`, `password="[REDACTED]"`},
		{`api_key='"'`, `api_key='[REDACTED]'`},
		{`password=""`, `password=""`},
		{`password=''`, `password=''`},
	}
	for _, c := range cases {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// A user rule whose regex proves a literal prefix is gated on Contains. The gate may skip
// only lines the regex cannot match.
func TestUserRulePrefilterMatchesUngated(t *testing.T) {
	cfg := Config{Rules: []Rule{
		{Name: "session", Regexp: `sess_[0-9a-f]{8}`},
		{Name: "anchored", Regexp: `^card=[0-9]{12}`, Replacement: "card=x"},
		{Name: "leading-class", Regexp: `[0-9]{3}-[0-9]{2}-[0-9]{4}`, Replacement: "x-x-x"},
		{Name: "case-fold", Regexp: `(?i)xtok: [0-9a-f]+`},
		{Name: "alt", Regexp: `(?:uid|gid)=[0-9]+`},
	}}
	gated := mustNew(t, cfg)
	ungated := mustNew(t, cfg)
	for i := range ungated.patterns {
		ungated.patterns[i].prefilter = nil
	}
	// Without a gate this would compare two ungated scrubbers.
	if gated.patterns[0].prefilter == nil {
		t.Fatal("rule with a literal prefix got no prefilter")
	}
	corpus := []string{
		"sess_deadbeef at line start",
		"in the middle sess_0123abcd of the line",
		"and at the very end: sess_cafef00d",
		// The literal is present but the regex declines.
		"sess_XYZ literal without a match",
		"card=123456789012",
		"prefix card=123456789012 not at start",
		"ssn 123-45-6789 on file",
		"XTOK: abcdef and mixed xToK: 0123",
		"uid=1000 gid=1000",
		"a line matching no rule at all",
		"",
	}
	for _, line := range corpus {
		if g, u := gated.Scrub(line), ungated.Scrub(line); g != u {
			t.Errorf("gated/ungated diverge on %q:\n gated:   %q\n ungated: %q", line, g, u)
		}
	}
}

// maxEnumWindow bounds how far apart the names may sit and still read as one enumeration.
// The widest is the logs page's (~350 bytes, with a gloss on secret-kv).
const maxEnumWindow = 600

// An operator who spells the default list out gets what the docs say it is, so a name
// missing there silently disables a redaction.
//
// All names must sit in one small window: a bare Contains is vacuous for `bearer`, which
// these files mention for other reasons.
func TestDefaultSetIsDocumented(t *testing.T) {
	docs := []string{
		"../../../README.md",
		"../../../docs/CONFIGURATION-LOGS.md",
		"../../../AGENTS.md",
	}
	for _, name := range defaultSet {
		if _, ok := builtins[name]; !ok {
			t.Errorf("defaultSet names %q, which is not a built-in pattern", name)
		}
	}
	for _, d := range docs {
		b, err := os.ReadFile(d)
		if err != nil {
			t.Fatalf("reading %s: %v", d, err)
		}
		doc := string(b)
		for _, name := range defaultSet {
			if !strings.Contains(doc, name) {
				t.Errorf("%s does not mention the default pattern %q; an operator pinning the "+
					"documented list would silently lose it", d, name)
			}
		}
		if w := minEnumWindow(doc, defaultSet); w < 0 || w > maxEnumWindow {
			t.Errorf("%s does not enumerate the default set in one place (smallest window holding "+
				"all of %v is %d bytes, want <= %d); an operator pinning the documented list would "+
				"silently lose whatever was dropped from it", d, defaultSet, w, maxEnumWindow)
		}
	}

	// Config.Builtin's doc comment enumerates the set too. Only that block is scanned:
	// defaultSet's own literal would satisfy a check over the whole file.
	src, err := os.ReadFile("logscrub.go")
	if err != nil {
		t.Fatalf("reading logscrub.go: %v", err)
	}
	block := docCommentBefore(string(src), "Builtin []string")
	if block == "" {
		t.Fatal("no doc comment found above Config.Builtin")
	}
	for _, name := range defaultSet {
		if !strings.Contains(block, name) {
			t.Errorf("Config.Builtin's doc comment omits the default pattern %q", name)
		}
	}
}

// The enumeration without `bearer`, beside unrelated `-otlp-bearer-token-file` prose, must
// fail the window check.
func TestEnumWindowCatchesADroppedName(t *testing.T) {
	list := "`basic-auth`, `secret-kv`, `aws-key`, `private-key`, `url-userinfo`"
	filler := strings.Repeat("unrelated prose. ", 100) // well past maxEnumWindow
	dropped := "`-otlp-bearer-token-file` names the file holding the export token." +
		filler + "builtin `defaults` expands to " + list + "." + filler +
		"the scrape-auth bearer token is re-read every minute."

	if !strings.Contains(dropped, "bearer") {
		t.Fatal("fixture must still mention bearer elsewhere, or it proves nothing")
	}
	if w := minEnumWindow(dropped, defaultSet); w >= 0 && w <= maxEnumWindow {
		t.Errorf("a list with `bearer` deleted still read as an enumeration (window %d bytes)", w)
	}

	// Positive control: the intact list is one enumeration.
	intact := strings.Replace(dropped, "expands to `basic-auth`", "expands to `bearer`, `basic-auth`", 1)
	if w := minEnumWindow(intact, defaultSet); w < 0 || w > maxEnumWindow {
		t.Errorf("the intact list did not read as an enumeration (window %d bytes)", w)
	}
}

// minEnumWindow returns the length of the smallest byte window of doc holding
// every name, or -1 when one of them is absent.
func minEnumWindow(doc string, names []string) int {
	type occ struct{ at, end, name int }
	var occs []occ
	for i, n := range names {
		for from := 0; from < len(doc); {
			j := strings.Index(doc[from:], n)
			if j < 0 {
				break
			}
			at := from + j
			occs = append(occs, occ{at: at, end: at + len(n), name: i})
			from = at + 1
		}
	}
	sort.Slice(occs, func(i, j int) bool { return occs[i].at < occs[j].at })
	seen := make([]int, len(names))
	distinct, best, lo := 0, -1, 0
	for hi := range occs {
		if seen[occs[hi].name] == 0 {
			distinct++
		}
		seen[occs[hi].name]++
		for distinct == len(names) {
			end := 0
			for _, o := range occs[lo : hi+1] {
				if o.end > end {
					end = o.end
				}
			}
			if w := end - occs[lo].at; best < 0 || w < best {
				best = w
			}
			seen[occs[lo].name]--
			if seen[occs[lo].name] == 0 {
				distinct--
			}
			lo++
		}
	}
	return best
}

// docCommentBefore returns the contiguous //-comment block immediately above
// the line containing decl.
func docCommentBefore(src, decl string) string {
	before, _, ok := strings.Cut(src, decl)
	if !ok {
		return ""
	}
	lines := strings.Split(before, "\n")
	end := len(lines) - 1 // the (partial) line carrying decl
	start := end
	for start > 0 && strings.HasPrefix(strings.TrimSpace(lines[start-1]), "//") {
		start--
	}
	return strings.Join(lines[start:end], "\n")
}
