// SPDX-License-Identifier: MIT

// Package logscrub redacts sensitive values from log bodies before export, with
// curated built-in patterns and user-defined regexes.
//
// Every built-in has a prefilter, so an unmatched line costs a scan or two and no
// allocations. A prefilter must admit everything its regex can match, or a secret
// ships unredacted, and little else, since the regex is the expensive part.
package logscrub

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Config is the agent config's logScrubbing section.
type Config struct {
	// Builtin enables named built-in patterns. "defaults" enables the
	// low-false-positive set (bearer, basic-auth, secret-kv, aws-key,
	// private-key, url-userinfo). "email" and "credit-card" are opt-in by
	// name, since they often redact legitimate content.
	// TestDefaultSetIsDocumented keeps this list in step with defaultSet.
	Builtin []string `json:"builtin,omitempty"`
	// Rules are additional user patterns, applied after the built-ins.
	Rules []Rule `json:"rules,omitempty"`
}

// Rule is one user-defined redaction.
type Rule struct {
	// Name labels the pattern in obs.LogScrubbed.
	Name string `json:"name"`
	// Regexp is the pattern; the WHOLE match is replaced.
	Regexp string `json:"regexp"`
	// Replacement substitutes the match ($1-style group references work);
	// empty means "[REDACTED]".
	Replacement string `json:"replacement,omitempty"`
}

const redacted = "[REDACTED]"

type pattern struct {
	name string
	re   *regexp.Regexp
	repl string
	// prefilter cheaply rejects lines that cannot match (nil = always run).
	prefilter func(string) bool
}

// builtins is the catalog. A pattern keeps what its groups capture (the key and
// separator, for the kv patterns) so the line stays readable.
var builtins = map[string]pattern{
	"bearer": {
		name:      "bearer",
		re:        regexp.MustCompile(`\b(` + asciiFold("bearer") + `\s+)[A-Za-z0-9\-._~+/]+=*`),
		repl:      "${1}" + redacted,
		prefilter: containsFold("bearer"),
	},
	"basic-auth": {
		name:      "basic-auth",
		re:        regexp.MustCompile(`\b(` + asciiFold("basic") + `\s+)[A-Za-z0-9+/]{8,}=*`),
		repl:      "${1}" + redacted,
		prefilter: containsFold("basic"),
	},
	"secret-kv": {
		name:      "secret-kv",
		re:        secretKVRegexp,
		repl:      "${1}${2}${3}${4}${5}${6}${7}${8}${9}${10}" + redacted,
		prefilter: secretKVCandidate,
	},
	"url-userinfo": {
		name: "url-userinfo",
		// scheme://user:PASSWORD@host. The user half may be empty, as in
		// `redis://:hunter2@host`.
		// The password class excludes delimiters so a match cannot run through a
		// JSON value's closing quote to a later '@'. It does not exclude '@': the
		// match must reach the LAST one, or `svc:p@ss@db-1` ships its tail.
		re:   regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^\s:/@]*:)[^\s"'&,;}\])/]+(@)`),
		repl: "${1}" + redacted + "${2}",
		prefilter: func(s string) bool {
			return strings.Contains(s, "://")
		},
	},
	"aws-key": {
		name:      "aws-key",
		re:        regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`),
		prefilter: func(s string) bool { return strings.Contains(s, "AKIA") || strings.Contains(s, "ASIA") },
		repl:      redacted,
	},
	// Accepted residual: scrubbing is per record, so a PEM key logged across
	// several lines (tailer, journald) only loses its BEGIN line. The base64
	// lines pass through; the whole key goes only when it is in one record.
	"private-key": {
		name:      "private-key",
		re:        regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)`),
		prefilter: func(s string) bool { return strings.Contains(s, "PRIVATE KEY") },
		repl:      redacted,
	},
	"email": {
		name:      "email",
		re:        regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b`),
		prefilter: func(s string) bool { return strings.ContainsRune(s, '@') },
		repl:      redacted,
	},
	"credit-card": {
		name:      "credit-card",
		re:        regexp.MustCompile(`\b(?:\d[ -]?){12}\d{1,4}\b`),
		prefilter: digitRun(13),
		repl:      redacted,
	},
}

var defaultSet = []string{"bearer", "basic-auth", "secret-kv", "aws-key", "private-key", "url-userinfo"}

// Scrubber applies the configured redactions.
type Scrubber struct {
	patterns []pattern
	// secretKeys is set when secret-kv is enabled; RedactKeyed needs it.
	secretKeys bool
}

// New compiles the config, failing on an unknown built-in or invalid regex:
// silently skipping a pattern would leak what it was meant to catch.
func New(cfg Config) (*Scrubber, error) {
	var s Scrubber
	seen := map[string]bool{}
	add := func(name string) error {
		if seen[name] {
			return nil
		}
		p, ok := builtins[name]
		if !ok {
			return fmt.Errorf("unknown builtin scrub pattern %q", name)
		}
		seen[name] = true
		s.patterns = append(s.patterns, p)
		s.secretKeys = s.secretKeys || name == "secret-kv"
		return nil
	}
	for _, name := range cfg.Builtin {
		if name == "defaults" {
			for _, n := range defaultSet {
				if err := add(n); err != nil {
					return nil, err
				}
			}
			continue
		}
		if err := add(name); err != nil {
			return nil, err
		}
	}
	// Any other pattern may redact part of the PEM header private-key matches on.
	if i := slices.IndexFunc(s.patterns, func(p pattern) bool { return p.name == "private-key" }); i > 0 {
		privateKey := s.patterns[i]
		s.patterns = slices.Insert(slices.Delete(s.patterns, i, i+1), 0, privateKey)
	}
	for i, r := range cfg.Rules {
		if r.Regexp == "" {
			return nil, fmt.Errorf("scrub rule %d: regexp is required", i)
		}
		re, err := regexp.Compile(r.Regexp)
		if err != nil {
			return nil, fmt.Errorf("scrub rule %d (%s): %w", i, r.Name, err)
		}
		name := r.Name
		if name == "" {
			name = fmt.Sprintf("rule-%d", i)
		}
		repl := r.Replacement
		if repl == "" {
			repl = redacted
		}
		p := pattern{name: name, re: re, repl: repl}
		// Every match must begin with LiteralPrefix, so Contains admits all of
		// them. Without a literal the regex runs on every record.
		if lit, _ := re.LiteralPrefix(); lit != "" {
			p.prefilter = func(s string) bool { return strings.Contains(s, lit) }
		}
		s.patterns = append(s.patterns, p)
	}
	if len(s.patterns) == 0 {
		return nil, errors.New("logScrubbing configured with no patterns (set builtin: [defaults] or add rules)")
	}
	return &s, nil
}

// Scrub redacts body, without allocating when nothing matches. Each pattern that
// redacted something counts once per RECORD in obs.LogScrubbed, so a producer
// that hands the same record here twice must use ScrubUncounted for the repeat.
func (s *Scrubber) Scrub(body string) string {
	return s.scrub(body, true)
}

// ScrubUncounted is Scrub without the counters, for a record an earlier pass
// already counted.
func (s *Scrubber) ScrubUncounted(body string) string {
	return s.scrub(body, false)
}

// RedactKeyed returns what replaces a structured field's whole value when
// secret-kv is enabled and key names a secret, and counts one redaction.
// Call it only for a value that is present and not empty.
func (s *Scrubber) RedactKeyed(key string) (string, bool) {
	if !s.secretKeys || !isSecretKey(key) {
		return "", false
	}
	obs.LogScrubbed.WithLabelValues("secret-kv").Inc()
	return redacted, true
}

func (s *Scrubber) scrub(body string, count bool) string {
	for i := range s.patterns {
		p := &s.patterns[i]
		if p.prefilter != nil && !p.prefilter(body) {
			continue
		}
		if !p.re.MatchString(body) {
			continue
		}
		body = p.re.ReplaceAllString(body, p.repl)
		if count {
			obs.LogScrubbed.WithLabelValues(p.name).Inc()
		}
	}
	return body
}
