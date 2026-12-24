// SPDX-License-Identifier: MIT

package logscrub

import (
	"strings"
	"testing"
)

// A regex that reaches further than its prefilter ships the secret unredacted. Go's (?i)
// also folds Unicode (`paſsword`, U+017F; `toKen`, U+212A) while the prefilters fold ASCII
// only, so the built-ins spell their keywords with ASCII case classes.
//
// Each built-in with a prefilter must be matched by at least one probe, or the test says
// nothing about it.
func TestPrefilterIsNotNarrowerThanItsRegex(t *testing.T) {
	matched := map[string]int{}
	for name, p := range builtins {
		if p.prefilter == nil {
			continue
		}
		for _, probe := range prefilterProbes {
			if !p.re.MatchString(probe) {
				continue
			}
			matched[name]++
			if !p.prefilter(probe) {
				t.Errorf("pattern %q: regex matches %q but the prefilter rejects it — the pattern is skipped and the secret ships unredacted",
					name, probe)
			}
		}
		if matched[name] == 0 {
			t.Errorf("pattern %q: no probe matches its regex, so this test asserts nothing about its prefilter — add one", name)
		}
	}
}

// prefilterProbes also seeds FuzzBuiltinPrefiltersNotNarrower. A few probes must not
// match.
var prefilterProbes = []string{
	// ASCII case variants must be redacted.
	"authorization: Bearer abc123XYZ.tok.sig",
	"authorization: bEaReR abc123XYZ.tok.sig",
	"Authorization: BASIC dXNlcjpwYXNzd29yZA==",
	"pAsSwOrD=hunter2trustno1",
	"API_KEY=AKIAIOSFODNN7EXAMPLE",
	"token: abcdef0123456789",
	"secret=topsecretvalue",
	// Unicode fold-equivalents: whatever the regex does, the prefilter must allow.
	"paſsword=hunter2trustno1",
	"ſecret=topsecretvalue",
	"Baſic dXNlcjpwYXNzd29yZA==",
	"toKen=abcdef0123456789",
	"bearerKey=abc123",
	// The remaining built-ins.
	"dial redis://u:p@h failed",
	"dsn=postgres://:hunter2@db:5432/app",
	"-----BEGIN RSA PRIVATE KEY-----",
	"-----BEGIN PRIVATE KEY-----MIIEvQ-----END PRIVATE KEY-----",
	"contact a@b.co now",
	"card 4111 1111 1111 1111 declined",
	"card 4111-1111-1111-1111 declined",
	"card 4111111111111111 declined",
	"a perfectly innocuous log line",
	"password", // keyword with no value
}

func TestMixedCaseSecretsRedacted(t *testing.T) {
	s := mustNew(t, Config{Builtin: []string{"defaults"}})
	for _, in := range []string{
		"authorization: bEaReR abc123XYZ.tok.sig",
		"pAsSwOrD=hunter2",
		"ApIkEy: sekret-value",
		"Authorization: BaSiC dXNlcjpwYXNzd29yZA==",
	} {
		if got := s.Scrub(in); !strings.Contains(got, redacted) {
			t.Errorf("not redacted: %q -> %q", in, got)
		}
	}
}
