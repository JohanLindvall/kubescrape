// SPDX-License-Identifier: MIT

package logscrub

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// A payload stringified into a message field carries `password=\"hunter2\"`. Taking only
// the lone backslash as the value would print [REDACTED] with the secret still beside it,
// which is worse than not matching.
func TestSecretKVRedactsEscapeQuotedValues(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := []struct{ in, want string }{
		{`{"msg":"password=\"hunter2\" tail"}`, `{"msg":"password=\"[REDACTED]\" tail"}`},
		{`{"msg":"token=\"abc123\" tail"}`, `{"msg":"token=\"[REDACTED]\" tail"}`},
		// The escaped closing quote stays, so the record remains well-formed for logattrs,
		// enrich and log-metrics, which run after scrubbing.
		{`{"msg":"user=bob password=\"hunter2\" ok=true"}`, `{"msg":"user=bob password=\"[REDACTED]\" ok=true"}`},
		{`{"msg":"api_key=\"sk-12345\", next"}`, `{"msg":"api_key=\"[REDACTED]\", next"}`},
		// Delimiters inside the quotes go with the value.
		{`{"msg":"password=\"a b,c;d]e\" done"}`, `{"msg":"password=\"[REDACTED]\" done"}`},
		// JSON inside JSON: the key's closing quote is escaped too.
		{`{\"password\":\"hunter2\"}`, `{\"password\":\"[REDACTED]\"}`},
		{`{\"access_token\":\"ya29.SECRET\"}`, `{\"access_token\":\"[REDACTED]\"}`},
		// Escaped single quotes.
		{`password=\'hunter2\'`, `password=\'[REDACTED]\'`},
		// An unterminated value (a cut line) is redacted to the end.
		{`{"msg":"password=\"hunter2`, `{"msg":"password=\"[REDACTED]`},
		// An empty value matches nothing.
		{`password=\"\"`, `password=\"\"`},
		{`password=\"`, `password=\"`},
		// A backslash that is not an escaped quote is value content.
		{`password=C:\Users\svc`, `password=[REDACTED]`},
		// The unescaped forms.
		{`password="plainquoted" tail`, `password="[REDACTED]" tail`},
		{`{"password":"hunter2"}`, `{"password":"[REDACTED]"}`},
		{`password=hunter2`, `password=[REDACTED]`},
		{`password=""`, `password=""`},
	}
	for _, c := range cases {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// A `\"` inside a plainly quoted value is content, not its closing quote: stopping there
// would leave the rest of the secret beside a [REDACTED].
func TestSecretKVRedactsQuotedValuesContainingEscapedQuotes(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := []struct{ in, want string }{
		{`{"password":"he said \"hi\" ok"}`, `{"password":"[REDACTED]"}`},
		{`{"password":"a\"b"}`, `{"password":"[REDACTED]"}`},
		{`{"api_key":"a\"b","user":"bob"}`, `{"api_key":"[REDACTED]","user":"bob"}`},
		// Single quotes likewise.
		{`secret='don\'t tell'`, `secret='[REDACTED]'`},
		// `\\` then `"` ends the value: the quote is not escaped.
		{`{"password":"C:\\path\\to"}`, `{"password":"[REDACTED]"}`},
		{`{"password":"a\\","user":"bob"}`, `{"password":"[REDACTED]","user":"bob"}`},
		// A backslash before an ordinary character is content.
		{`password="C:\Users\svc"`, `password="[REDACTED]"`},
	}
	for _, c := range cases {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// quoteCarrier is a shape that delimits its value, so all of the value can be removed.
type quoteCarrier struct {
	name string
	// tmpl takes the credential through one %s.
	tmpl string
	// quote closes the value: `\`+quote in an escaped carrier, a bare quote in a plain
	// one. A value containing its carrier's terminator cannot be expressed and is skipped.
	quote   byte
	escaped bool
}

// hasBareQuote reports whether v contains q outside an escape — the terminator
// of a plain carrier.
func hasBareQuote(v string, q byte) bool {
	for i := 0; i < len(v); i++ {
		if v[i] == '\\' {
			i++ // the escape takes the next byte with it
			continue
		}
		if v[i] == q {
			return true
		}
	}
	return false
}

// In a carrier that delimits its value, the whole value is replaced and nothing around it
// moves. The exact output is compared: checking only that the secret is absent passes with
// half the value left.
//
// The credentials cover the value delimiters, the other quote kind, an escaped quote of
// the carrier's own kind, backslashes that are not escapes, and \v (not in Go regexp's
// \s). Shapes that do not delimit their value are in TestKnownPartialRedactions.
func TestQuotedCredentialsAreRemovedWhole(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	carriers := []quoteCarrier{
		{name: "double-quoted", tmpl: `password="%s"`, quote: '"'},
		{name: "single-quoted", tmpl: `secret='%s'`, quote: '\''},
		{name: "json-field", tmpl: `{"api_key":"%s","user":"bob"}`, quote: '"'},
		{name: "escape-quoted", tmpl: `{"msg":"password=\"%s\" tail"}`, quote: '"', escaped: true},
		{name: "json-in-json", tmpl: `{\"access_token\":\"%s\"}`, quote: '"', escaped: true},
		{name: "escape-quoted-single", tmpl: `token=\'%s\'`, quote: '\'', escaped: true},
		{name: "go-assign", tmpl: `password := "%s"`, quote: '"'},
		{name: "ruby-hash", tmpl: `{"password"=>"%s"}`, quote: '"'},
		{name: "comparison", tmpl: `token == '%s'`, quote: '\''},
		{name: "escaped-go-assign", tmpl: `{"msg":"password := \"%s\" tail"}`, quote: '"', escaped: true},
		{name: "escaped-ruby-hash", tmpl: `{"msg":"{\"password\"=>\"%s\"}"}`, quote: '"', escaped: true},
		{name: "escaped-comparison", tmpl: `{"msg":"token == \"%s\""}`, quote: '"', escaped: true},
		{name: "paren", tmpl: `password: ("%s")`, quote: '"'},
		{name: "rust-some", tmpl: `password: Some("%s"), user: "bob"`, quote: '"'},
		{name: "rust-some-pretty", tmpl: "password: Some(\n    \"%s\",\n)", quote: '"'},
		{name: "escaped-paren", tmpl: `{"msg":"password: (\"%s\")"}`, quote: '"', escaped: true},
		{name: "escaped-rust-some", tmpl: `{"msg":"password: Some(\"%s\")"}`, quote: '"', escaped: true},
		{name: "json-list", tmpl: `{"X-Auth-Token":["%s"],"user":["bob"]}`, quote: '"'},
		{name: "single-quoted-list", tmpl: `{'token': ['%s'], 'user': 'bob'}`, quote: '\''},
		{name: "escaped-list", tmpl: `{"msg":"{\"token\":[\"%s\"]}"}`, quote: '"', escaped: true},
		{name: "escaped-single-quoted-list", tmpl: `token=[\'%s\']`, quote: '\'', escaped: true},
		{name: "list-in-some", tmpl: `token: Some(["%s"])`, quote: '"'},
	}
	values := []string{
		"hunter2",
		"hunter2 with spaces",
		`p@ss,w0rd;x&y]z}q)`,  // every delimiter the unquoted value class excludes
		`don't tell`,          // the other quote kind, bare
		`he said "go away"`,   // twice
		`he said \"go away\"`, // an escaped quote of the carrier's own kind
		`C:\Users\svc`,        // backslashes that are not escapes
		"\vraw",               // \v is not in Go regexp's \s
	}
	checked := map[string]int{}
	for _, c := range carriers {
		for _, v := range values {
			if c.escaped && strings.IndexByte(v, c.quote) >= 0 {
				continue
			}
			if !c.escaped && hasBareQuote(v, c.quote) {
				continue
			}
			checked[c.name]++
			in := fmt.Sprintf(c.tmpl, v)
			want := fmt.Sprintf(c.tmpl, redacted)
			if got := s.Scrub(in); got != want {
				t.Errorf("%s carrier did not remove the whole value:\n  in:   %s\n  got:  %s\n  want: %s", c.name, in, got, want)
			}
		}
	}
	// The skip rule must not empty the credential axis unnoticed.
	for _, c := range carriers {
		if checked[c.name] < 4 {
			t.Errorf("carrier %q only checked %d values; the skip rule has eaten the axis", c.name, checked[c.name])
		}
	}
}

// A list collapses to one element, whatever separates or fills its strings.
func TestSecretKVCollapsesQuotedLists(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		{`{"X-Auth-Token":["hunter2","a, b]"],"user":"bob"}`, `{"X-Auth-Token":["[REDACTED]"],"user":"bob"}`},
		{`{"token": [ "a\"b" , "", "c" ], "ids": ["1", "2"]}`, `{"token": [ "[REDACTED]" ], "ids": ["1", "2"]}`},
		{`{"token":["","hunter2"]}`, `{"token":["[REDACTED]"]}`},
		{`{"msg":"{\"token\":[\"a\", \"b\"]}","user":"bob"}`, `{"msg":"{\"token\":[\"[REDACTED]\"]}","user":"bob"}`},
		{`{"token"=>["a", "b"]}`, `{"token"=>["[REDACTED]"]}`},
		{`token=['a', 'b'] tail`, `token=['[REDACTED]'] tail`},
		{`token=("a", "b") tail`, `token=("[REDACTED]") tail`},
		// Go's %q of a []string has no commas.
		{`map["X-Auth-Token":["a" "b"]]`, `map["X-Auth-Token":["[REDACTED]"]]`},
		// A cut line redacts to its end.
		{`{"token":["a","hunt`, `{"token":["[REDACTED]`},
	} {
		got := s.Scrub(c.in)
		if got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
		if json.Valid([]byte(c.in)) && !json.Valid([]byte(got)) {
			t.Errorf("scrub broke the JSON: %q -> %q", c.in, got)
		}
	}
}

// Inside a JSON string a pretty-printer's newline is the two characters \n.
func TestSecretKVReadsEscapedLineBreaks(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		{`{"msg":"{\n  \"token\": [\n    \"hunter2\"\n  ],\n  \"user\": \"bob\"\n}"}`,
			`{"msg":"{\n  \"token\": [\n    \"[REDACTED]\"\n  ],\n  \"user\": \"bob\"\n}"}`},
		{`{"msg":"{\"token\": [\"a\",\n    \"hunter2\"], \"user\": \"bob\"}"}`,
			`{"msg":"{\"token\": [\"[REDACTED]\"], \"user\": \"bob\"}"}`},
		{`{"msg":"{\r\n\t\"token\": [\r\n\t\t\"a\",\r\n\t\t\"hunter2\"\r\n\t]"}`,
			`{"msg":"{\r\n\t\"token\": [\r\n\t\t\"[REDACTED]\"\r\n\t]"}`},
		{`{"msg":"password: Some(\n    \"hunter2\",\n)"}`, `{"msg":"password: Some(\n    \"[REDACTED]\",\n)"}`},
		{`{"msg":"password: Some(\n    [\n \"a\",\n \"hunter2\"])"}`, `{"msg":"password: Some(\n    [\n \"[REDACTED]\"])"}`},
		{`{"msg":"{\n  token: [\n    'a',\n    'hunter2'\n  ],\n  user: 'bob'"}`,
			`{"msg":"{\n  token: [\n    '[REDACTED]'\n  ],\n  user: 'bob'"}`},
		{`{"msg":"{\"token\":[\n  1234,\n  5678\n],\n\"user\":\"bob\"}"}`,
			`{"msg":"{\"token\":[REDACTED],\n\"user\":\"bob\"}"}`},
		// The quote that closes the message is no list element.
		{`{"msg":"parse token: [\n","user":"bob"}`, `{"msg":"parse token: [REDACTED]","user":"bob"}`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// A list of bare words or numbers goes whole, brackets included, as a bare
// scalar does.
func TestSecretKVRedactsUnquotedLists(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		{`{"token":[1234,5678]}`, `{"token":[REDACTED]}`},
		{`{"token": [ -1.5e+3, null, true ], "ids": [1, 2]}`, `{"token": [REDACTED], "ids": [1, 2]}`},
		{`{"token":[],"user":"bob"}`, `{"token":[REDACTED],"user":"bob"}`},
		{`password=[104 117 110] user=bob`, `password=[REDACTED] user=bob`},
		// Another key inside the brackets is not part of the list.
		{`token=[abc user=bob]`, `token=[REDACTED] user=bob]`},
		{`{"msg":"parse token: [1, 2","ids":[3]}`, `{"msg":"parse token: [REDACTED], 2","ids":[3]}`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

func TestSecretKVUnquotedValueAfterWideSeparators(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		{`password := hunter2 tail`, `password := [REDACTED] tail`},
		{`password => hunter2 tail`, `password => [REDACTED] tail`},
		{`password == hunter2 tail`, `password == [REDACTED] tail`},
		{`password=>hunter2`, `password=>[REDACTED]`},
		{`password: Some(hunter2)`, `password: [REDACTED])`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("Scrub(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
	}
}

// Where the scrubber can delimit a credential, a rewritten line must not still contain it.
// Redacting nothing shows as a flat obs.LogScrubbed; redacting a fragment reports success
// with the rest still there, and no counter can tell.
//
// Shapes whose end it cannot see are in TestKnownPartialRedactions; a case belongs in
// exactly one of the two.
func TestRedactionNeverClaimsMoreThanItRemoved(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	cases := []struct{ line, secret string }{
		{`{"msg":"password=\"hunter2\" tail"}`, "hunter2"},
		{`{"msg":"token=\"abc123\" tail"}`, "abc123"},
		{`{\"password\":\"hunter2\"}`, "hunter2"},
		{`password=\'hunter2\'`, "hunter2"},
		{`password="hunter2 with spaces"`, "hunter2"},
		{`password="don't tell"`, "don't"},
		{`secret='he said "go away"'`, "go away"},
		{`{"password":"p@ss w0rd"}`, "p@ss"},
		// An escaped quote inside a plainly quoted value.
		{`{"password":"he said \"hi\" ok"}`, "hi"},
		{`secret='don\'t tell'`, "t tell"},
		{`password=hunter2`, "hunter2"},
		{`api_key=sk-12345`, "sk-12345"},
		{`Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig`, "eyJhbGciOiJIUzI1NiJ9"},
		{`dial failed: postgres://svc:s3cr3t@db-1:5432/app`, "s3cr3t"},
		// A DSN password containing '@'.
		{`dial failed: postgres://svc:p@ss@db-1:5432/app`, "ss"},
		{`leaked AKIAIOSFODNN7EXAMPLE in env`, "AKIAIOSFODNN7EXAMPLE"},
	}
	for _, c := range cases {
		got := s.Scrub(c.line)
		if got == c.line {
			t.Errorf("nothing redacted at all in %q (that is a separate bug, but it is not this test's failure mode)", c.line)
			continue
		}
		if strings.Contains(got, c.secret) {
			t.Errorf("the line was rewritten to claim a redaction and still carries the secret:\n  in:  %s\n  out: %s\n  secret still present: %s", c.line, got, c.secret)
		}
	}
}

// Accepted residuals: shapes where the scrubber cannot see where the value ends. Redacting
// to the end of the line would corrupt the record for logAttributes, enrich, logMetrics
// and the rules, which run after scrubbing.
//
// The outputs are pinned exactly so that a change in either direction is deliberate. A
// case that becomes fully redacted belongs in TestRedactionNeverClaimsMoreThanItRemoved.
func TestKnownPartialRedactions(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})

	// HOLE 1: an unquoted value containing one of the value class's delimiters.
	// `password=a&b` may be two query parameters or one password. The delimiters keep
	// `{"password":nospaces}` from swallowing the brace (TestScrubKeepsJSONWellFormed).
	// Quoting the value closes this hole.
	for _, c := range []struct{ in, want string }{
		{`password=a&b`, `password=[REDACTED]&b`},
		{`password=p@ss,w0rd`, `password=[REDACTED],w0rd`},
		{`password=a;b`, `password=[REDACTED];b`},
		{`password=a}b`, `password=[REDACTED]}b`},
		{`password={noop}hunter2`, `password=[REDACTED]}hunter2`},
		{`password=correct horse`, `password=[REDACTED] horse`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("unquoted-delimiter hole changed shape:\n  in:   %s\n  got:  %s\n  want: %s\n"+
				"If the whole value now goes, move this case into TestRedactionNeverClaimsMoreThanItRemoved.", c.in, got, c.want)
		}
	}

	// HOLE 2: more than one level of escaping. At one level `\"` ends an escaped value; at
	// two levels it is content and `\\\"` ends it. A regular expression has to commit to
	// one depth.
	for _, c := range []struct{ in, want string }{
		// A doubly escaped key matches nothing, so obs.LogScrubbed stays flat.
		{`{"msg":"{\\\"password\\\":\\\"hunter2\\\"}"}`, `{"msg":"{\\\"password\\\":\\\"hunter2\\\"}"}`},
		// A doubly escaped value stops at the inner `\"` and leaves the rest.
		// Double-stringified logs need a user rule.
		{`password=\"he said \\\"hi\\\" ok\"`, `password=\"[REDACTED]\"hi\\\" ok\"`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("double-escaping hole changed shape:\n  in:   %s\n  got:  %s\n  want: %s\n"+
				"If the whole value now goes, move this case into TestRedactionNeverClaimsMoreThanItRemoved.", c.in, got, c.want)
		}
	}

	// HOLE 3: nested or prefixed values. Finding their end needs a scanner, and accepting
	// any text before a quote would run `{"msg":"token=b","user":"bob"}` into the next
	// field.
	for _, c := range []struct{ in, want string }{
		{`{"secret":{"data":"hunter2"}}`, `{"secret":[REDACTED]"data":"hunter2"}}`},
		{`{"token":[{"v":"hunter2"}]}`, `{"token":[REDACTED]"v":"hunter2"}]}`},
		{`{"token":[["a"],["hunter2"]]}`, `{"token":[["[REDACTED]"],["hunter2"]]}`},
		{`{"token":[[1,2],[3]]}`, `{"token":[REDACTED],2],[3]]}`},
		{`token=["a", hunter2]`, `token=["[REDACTED]", hunter2]`},
		{`{"token":["a",1,"hunter2"]}`, `{"token":["[REDACTED]",1,"hunter2"]}`},
		{`token=['a', "hunter2"]`, `token=['[REDACTED]', "hunter2"]`},
		{`password=b'hunter2'`, `password=[REDACTED]'hunter2'`},
		{`password: Ok("hunter2")`, `password: [REDACTED]"hunter2")`},
		{"password: |\n  hunter2", "password: [REDACTED]\n  hunter2"},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("nested-value hole changed shape:\n  in:   %s\n  got:  %s\n  want: %s\n"+
				"If the whole value now goes, move this case into TestRedactionNeverClaimsMoreThanItRemoved.", c.in, got, c.want)
		}
	}
}

// Accepted over-redactions, which are safer than leaks but cost the later stages a field:
//
// CLASS 1: prose that quotes a key and follows it with `:` or `=` looks exactly like an
// assignment. The damage is one token, so the record stays parseable.
//
// CLASS 2: an unpaired backslash before a closing quote (malformed JSON) reads as an
// escape, so the value runs on to the next quote.
//
// CLASS 3: private-key runs first, and a PEM header with no END marker is redacted to the
// end of the record.
//
// CLASS 4: an assignment that ends its string, with or without an opener, takes the
// closing quote for an opening one and runs into the next field.
func TestKnownOverRedactionsAreAccepted(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, c := range []struct{ in, want string }{
		// CLASS 1, escaped spelling.
		{`{"msg":"unknown field \"token\": ignoring"}`, `{"msg":"unknown field \"token\": [REDACTED]"}`},
		{`{"msg":"decoding \"secret\": unexpected EOF"}`, `{"msg":"decoding \"secret\": [REDACTED] EOF"}`},
		{`{"msg":"config \"api_key\"= missing, using default"}`, `{"msg":"config \"api_key\"= [REDACTED], using default"}`},
		// CLASS 1, bare spelling.
		{`unknown field "token": ignoring`, `unknown field "token": [REDACTED]`},
		// The bound on class 1: a quoted keyword with no assignment after it survives.
		{`{"msg":"missing key \"api_key\" in config"}`, `{"msg":"missing key \"api_key\" in config"}`},
		{`{"msg":"reading \"secret\" from disk"}`, `{"msg":"reading \"secret\" from disk"}`},
		{`the \"token\" was rotated`, `the \"token\" was rotated`},
		// CLASS 2.
		{`{"password":"a\","user":"bob"}`, `{"password":"[REDACTED]"user":"bob"}`},
		{`password="C:\" other="b"`, `password="[REDACTED]"b"`},
		// CLASS 3.
		{`{"password":"-----BEGIN PRIVATE KEY----- bad header","msg":"kept"}`, `{"password":"[REDACTED]`},
		// CLASS 4.
		{`{"msg":"token=","user":"bob"}`, `{"msg":"token="[REDACTED]"user":"bob"}`},
		{`{"msg":"parse token: (","user":"bob"}`, `{"msg":"parse token: ("[REDACTED]"user":"bob"}`},
		{`{"msg":"parse token: [","user":"bob"}`, `{"msg":"parse token: ["[REDACTED]"user":"bob"}`},
	} {
		if got := s.Scrub(c.in); got != c.want {
			t.Errorf("a pinned over-redaction class changed shape:\n  in:   %s\n  got:  %s\n  want: %s\n"+
				"Over-redaction is the safe direction, but it costs downstream extraction — re-make the decision here.", c.in, got, c.want)
		}
	}
}

// The replacement must re-emit the quote each value branch captured. A branch without its
// ${n} drops the opening quote, so the value seems to end at the redaction and later field
// extraction breaks.
func TestSecretKVReplacementReferencesEveryGroup(t *testing.T) {
	p := builtins["secret-kv"]
	if p.re.NumSubexp() < 2 {
		t.Fatalf("secret-kv has %d capture groups; the prefix and at least one quote capture are expected", p.re.NumSubexp())
	}
	for i := 1; i <= p.re.NumSubexp(); i++ {
		if ref := "${" + strconv.Itoa(i) + "}"; !strings.Contains(p.repl, ref) {
			t.Errorf("capture group %d is never referenced by the replacement %q: whatever it captures is DELETED from the redacted line", i, p.repl)
		}
	}
}
