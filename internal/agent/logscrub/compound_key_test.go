// SPDX-License-Identifier: MIT

package logscrub

import (
	"strings"
	"testing"
)

// `\b` treats `_` as a word character, so a keyword anchored with it would miss the usual
// spellings: access_token, DB_PASSWORD, AWS_SECRET_ACCESS_KEY.
func TestCompoundKeySecretsRedacted(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		"access_token=ya29.SUPERSECRETVALUE",
		"refresh_token=1//0gSUPERSECRET",
		"client_secret=abcdefSUPERSECRET",
		`{"access_token":"ya29.SUPERSECRETVALUE"}`,
		"AWS_SECRET_ACCESS_KEY=SECRETVALUE",
		"DB_PASSWORD=hunter2",
		"MYSQL_PWD=hunter2",
		"X_API_TOKEN=abc123",
		"accessToken: abc123",
		"clientSecret: abc123",
		"id_token=abc123",
		// The keyword as a prefix of the key.
		"SECRET_KEY=django-insecure-8f2b",
		"secret_key: hunter2",
		`{"secretKey":"wJalrXUtnFEMIK7MDENG"}`,
		"secretValue=abc123",
		"TOKEN_VALUE=abc123",
		// The plain keyword.
		"api_key=sk-12345",
		"password=hunter2",
		`{"password": "hunter2"}`,
	} {
		got := s.Scrub(in)
		if !strings.Contains(got, redacted) {
			t.Errorf("secret shipped in clear: %q -> %q", in, got)
		}
	}
}

// Compound matching must not redact ordinary words.
func TestCompoundKeyNoOverRedaction(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		"tokenizer=bert-base",
		"keyboard=us",
		"monkey=banana",
		"a perfectly innocuous log line",
		"keys=3 processed",
		// A suffix needs a separator or a camelCase hump.
		"TOKENIZER=bert-base",
		"passwords_checked=3",
		// `_id` names which key was used, which is audit information. An AWS access key ID
		// is still matched by value.
		"api_key_id=AKIAIOSFODNN7",
		// Kubernetes object identifiers, not credentials. Scrubbing runs before
		// logAttributes, enrich, logMetrics and the rules, so redacting one deletes the
		// field they key on.
		"secret_name=my-tls-cert",
		`{"secretName":"example-tls"}`,
		"secretRef: istio-ca",
		`{"secret_namespace":"kube-system"}`,
		"token_count=512",
		"password_last_changed=2026-01-01",
	} {
		if got := s.Scrub(in); strings.Contains(got, redacted) {
			t.Errorf("over-redacted an ordinary line: %q -> %q", in, got)
		}
	}

	// Real credentials around the same boundary.
	for _, in := range []string{
		"api_key=sk-1",
		"secret=hunter2",
		"password=hunter2",
		"authToken=abc",
	} {
		if got := s.Scrub(in); !strings.Contains(got, redacted) {
			t.Errorf("credential shipped in clear: %q -> %q", in, got)
		}
	}
}

// Accepted: `value` is a suffix because `secretValue=abc123` and `TOKEN_VALUE=abc123` are
// real credentials, and RE2 has no lookahead to exempt an SDK call named GetSecretValue.
// So such a line loses its ARN, which only names a secret.
func TestSecretValueSuffixOverReachesOnSDKCallNames(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	const in = "secretsmanager.GetSecretValue: arn=arn:aws:secretsmanager:eu-west-1:1234:secret:prod/db-AbCdEf"
	got := s.Scrub(in)
	if got != "secretsmanager.GetSecretValue: "+redacted {
		t.Errorf("known over-redaction changed shape:\n  in:  %s\n  out: %s\nIf this now passes through unchanged, check that secretValue=/TOKEN_VALUE= still redact and update this test.", in, got)
	}
}

// An unquoted JSON value must not swallow the closing brace: scrubbing runs first, so a
// corrupted line loses every later field extraction.
func TestScrubKeepsJSONWellFormed(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		`{"level":"error","token":12345}`,
		`{"level":"error","password":null}`,
		`{"a":[1,2],"api_key":abc}`,
	} {
		got := s.Scrub(in)
		if !strings.Contains(got, redacted) {
			t.Errorf("not redacted: %q -> %q", in, got)
		}
		if strings.Count(got, "{") != strings.Count(got, "}") {
			t.Errorf("scrub unbalanced the JSON: %q -> %q", in, got)
		}
	}
}
