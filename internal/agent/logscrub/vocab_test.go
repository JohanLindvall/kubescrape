// SPDX-License-Identifier: MIT

package logscrub

import (
	"slices"
	"strings"
	"testing"
)

// The regex renders from kvKeywords and kvSuffixes; this pins the result so that a table
// change shows its effect on the pattern.
func TestSecretKVRegexSourceIsPinned(t *testing.T) {
	handSuffix := `(?:[_-]?(?:` +
		asciiFold("key") + `|` + asciiFold("value") + `|` + asciiFold("token") +
		`|` + asciiFold("secret") + `|` + asciiFold("password") + `|` +
		asciiFold("passwd") + `|` + asciiFold("pwd") + `))?`
	want := `((?:^|[^0-9A-Za-z_.-])[0-9A-Za-z_.-]*?(?:` +
		asciiFold("api") + `[_-]?` + asciiFold("key") +
		`|` + asciiFold("secret") + `|` + asciiFold("password") + `|` + asciiFold("passwd") +
		`|` + asciiFold("pwd") + `|` + asciiFold("token") +
		`|` + asciiFold("access") + `[_-]?` + asciiFold("key") +
		`)` + handSuffix + `(?:\\?["\'])?\s*(?::=|=>|==|[:=])\s*)` +
		`(?:((?:Some)?[\[(][\[(\s]*)(?:` +
		`((?:\\[fnrt][\[(\s]*)*\\")(?:[^"\\]|\\[^"]|\\"(?:[\s,]|\\[fnrt])*\\")*|(\\')(?:[^'\\]|\\[^']|\\'[\s,]*\\')*|` +
		`(")(?:[^"\\]|\\[\s\S]|"[\s,]*")*|((?:\\[fnrt][\[(\s]*)*')(?:[^'\\]|\\[\s\S]|'(?:[\s,]|\\[fnrt])*')*)|` +
		`\[(?:[\w\s,.+-]|\\[fnrt])*\]|` +
		`(\\")(?:[^"\\]|\\[^"])+|(\\')(?:[^'\\]|\\[^'])+|(")(?:[^"\\]|\\[\s\S])+|(')(?:[^'\\]|\\[\s\S])+|(?:[^\s"\'&,;}\])\\]|\\[^"\'])+)`
	if got := builtins["secret-kv"].re.String(); got != want {
		t.Fatalf("table-derived secret-kv regex drifted from the pinned hand-written source:\n got:  %s\nwant: %s", got, want)
	}
	if got := keySuffix; got != handSuffix {
		t.Fatalf("table-derived keySuffix drifted:\n got:  %s\nwant: %s", got, handSuffix)
	}
}

// A spelling missing from the dispatch makes the prefilter narrower than the regex.
func TestSecretKVDispatchDerivation(t *testing.T) {
	want := map[byte][]string{
		'a': {"apikey", "api_key", "api-key", "accesskey", "access_key", "access-key"},
		's': {"secret"},
		'p': {"password", "passwd", "pwd"},
		't': {"token"},
	}
	for c := range 256 {
		if got := kvDispatch[c]; !slices.Equal(got, want[byte(c)]) {
			t.Errorf("kvDispatch[%q] = %v, want %v", byte(c), got, want[byte(c)])
		}
	}
}

// The prefix form must not eat the Kubernetes vocabulary built on the same words.
func TestKeyPrefixDoesNotEatOrdinaryFields(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		"secretName=my-tls-cert", // names a Secret; not one
		"secretRef: registry-creds",
		"secret_key_ref: db-creds",
		"token_count=42",
		"tokenBucket=full",
		"passwordPolicy=strict",
		"tokenizer=bert-base",
		"keyboard=us",
	} {
		if got := s.Scrub(in); got != in {
			t.Errorf("over-redacted ordinary content: %q -> %q", in, got)
		}
	}
	for _, in := range []string{
		"SECRET_KEY=django-insecure-8f2b",
		`{"secretKey":"wJalrXUtnFEMIK7MDENG"}`,
		"secret_key: hunter2",
		"secretValue=abc123",
		"TOKEN_VALUE=abc123",
		"AWS_SECRET_ACCESS_KEY=abc",
		"password=hunter2",
	} {
		if got := s.Scrub(in); !strings.Contains(got, redacted) {
			t.Errorf("secret shipped in clear: %q -> %q", in, got)
		}
	}
}

// Structured keys are judged by isSecretKey and lines by the regex. A key only one of them
// knows ships in clear from the other source.
func TestSecretKeyAgreesWithTheRegex(t *testing.T) {
	tails := []string{"", "s", "_", "Name", "_count", " ", `"`, `\"`, "'", `" `, ` "`, `""`, `\`, "é"}
	for _, suffix := range kvSuffixes {
		tails = append(tails, suffix, "_"+suffix, "-"+strings.ToUpper(suffix), "__"+suffix, "_"+suffix+`"`, suffix+"s")
	}
	words := []string{"", "key", "value", "api__key", "access.key", "user"}
	for _, parts := range kvKeywords {
		words = append(words, kvExpand(parts)...)
	}
	for _, head := range []string{"", "x", "X-Auth-", "db_", "my ", "a.b.", "é", `"`} {
		for _, word := range words {
			for _, tail := range tails {
				for _, key := range []string{head + word + tail, strings.ToUpper(head+word) + tail} {
					if got, want := isSecretKey(key), secretKVRegexp.MatchString(key+"=x"); got != want {
						t.Errorf("isSecretKey(%q) = %v, the regex says %v", key, got, want)
					}
				}
			}
		}
	}
}
