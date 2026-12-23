// SPDX-License-Identifier: MIT

package logscrub

// The secret-kv built-in: its vocabulary, its regex and its prefilter. The
// prefilter must admit everything the regex can match, or a secret ships
// unredacted; admitting more only costs a wasted regex pass. Change them together.

import (
	"regexp"
	"strings"
)

// The regex, the prefilter and isSecretKey all render from these two tables, so
// they cannot disagree about the vocabulary.
//
// A keyword's parts are joined by an optional underscore or dash: {"api", "key"}
// spells apikey, api_key and api-key.
var (
	kvKeywords = [][]string{
		{"api", "key"},
		{"secret"},
		{"password"},
		{"passwd"},
		{"pwd"},
		{"token"},
		{"access", "key"},
	}
	// kvSuffixes is curated; see keySuffix.
	kvSuffixes = []string{"key", "value", "token", "secret", "password", "passwd", "pwd"}
)

// kvKeywordAlt renders the keyword table as the regex alternation body.
func kvKeywordAlt() string {
	var b strings.Builder
	for i, parts := range kvKeywords {
		if i > 0 {
			b.WriteByte('|')
		}
		for j, p := range parts {
			if j > 0 {
				b.WriteString(`[_-]?`)
			}
			b.WriteString(asciiFold(p))
		}
	}
	return b.String()
}

func kvSuffixAlt() string {
	folded := make([]string, len(kvSuffixes))
	for i, w := range kvSuffixes {
		folded[i] = asciiFold(w)
	}
	return strings.Join(folded, `|`)
}

// kvExpand enumerates a keyword's literal spellings: exactly the language of its
// kvKeywordAlt form.
func kvExpand(parts []string) []string {
	out := []string{parts[0]}
	for _, p := range parts[1:] {
		next := make([]string, 0, 3*len(out))
		for _, head := range out {
			for _, sep := range []string{"", "_", "-"} {
				next = append(next, head+sep+p)
			}
		}
		out = next
	}
	return out
}

// keySuffix lets a keyword be a prefix of the key (SECRET_KEY, secretValue), but
// only where the suffix is itself a secret word. Any other suffix would redact
// ordinary fields such as secretName, token_count and passwordPolicy.
var keySuffix = `(?:[_-]?(?:` + kvSuffixAlt() + `))?`

// secretKVRegexp is the secret-kv built-in's pattern.
//
// The keyword may end a compound key (DB_PASSWORD, access_token), hence the
// leading walk-back rather than `\b`, which treats `_` as a word character. It
// may also start one (see keySuffix).
//
// Value branches, in order. RE2 has no backreference, so there is one branch per
// opening quote, each capturing its opener so the replacement can re-emit it:
//
//   - Bracketed lists of quoted values collapse to one element. First, or the
//     unquoted branch would take the bracket and stop at the quote. The openers
//     are a closed list: a quote after other unquoted text usually closes the
//     string around the assignment (`{"msg":"password=hunter2"}`).
//   - Bracketed lists of bare words go whole. The class has no `=` or `:`, so it
//     cannot take a neighbouring key.
//   - Escaped quotes (`\"…\"`, a payload stringified into a message field):
//     `\"` terminates, and `\` before anything else is content.
//   - Plain quotes: only a bare quote of the same kind terminates. `\"`, the
//     other quote kind and all delimiters are content; stopping at any of them
//     would ship the tail in clear on a line that reads as redacted. An escape is
//     `\\[\s\S]`, not `\\.`, so that a newline does not stop it either. A lone
//     backslash before the closing quote over-redacts, which is accepted.
//   - Unquoted: stops at a delimiter, including closing brackets, so that JSON
//     stays well formed for the steps after scrubbing. A `\` before a quote is a
//     terminator; before anything else it is content (`C:\Users`).
//
// Outside a list every branch needs a value byte: `password=""` does not match.
var secretKVRegexp = regexp.MustCompile(`((?:^|[^0-9A-Za-z_.-])[0-9A-Za-z_.-]*?(?:` +
	kvKeywordAlt() +
	`)` + keySuffix + `(?:\\?["\'])?\s*(?::=|=>|==|[:=])\s*)` +
	`(?:` + kvListOpener + `(?:` +
	`(` + kvEscapedOpener + `\\")(?:[^"\\]|\\[^"]|\\"(?:[\s,]|\\[fnrt])*\\")*|(\\')(?:[^'\\]|\\[^']|\\'[\s,]*\\')*|` +
	`(")(?:[^"\\]|\\[\s\S]|"[\s,]*")*|(` + kvEscapedOpener + `')(?:[^'\\]|\\[\s\S]|'(?:[\s,]|\\[fnrt])*')*)|` +
	`\[(?:[\w\s,.+-]|\\[fnrt])*\]|` +
	`(\\")(?:[^"\\]|\\[^"])+|(\\')(?:[^'\\]|\\[^'])+|(")(?:[^"\\]|\\[\s\S])+|(')(?:[^'\\]|\\[\s\S])+|(?:[^\s"\'&,;}\])\\]|\\[^"\'])+)`)

const (
	// kvListOpener is the closed list of openers before a quoted value or list.
	kvListOpener = `((?:Some)?[\[(][\[(\s]*)`
	// kvEscapedOpener continues it after a line break inside a JSON string. Only
	// the quotes that can stand there take it: a bare " closes that string.
	kvEscapedOpener = `(?:\\[fnrt][\[(\s]*)*`
)

// kvDispatch groups every keyword spelling by its lowercased first byte, for
// secret-kv's prefilter.
//
// The prefilter checks for a keyword, an optional suffix, an assignment and a
// value byte, because admitting lines on a bare word like "token" costs 100 ms of
// regex on a 1 MiB record. It skips the regex's leading walk-back, which cannot
// fail.
var kvDispatch = func() (d [256][]string) {
	for _, parts := range kvKeywords {
		for _, w := range kvExpand(parts) {
			c := lowerASCII(w[0])
			d[c] = append(d[c], w)
		}
	}
	return
}()

// kvSpellings is every keyword spelling, for isSecretKey.
var kvSpellings = func() (all []string) {
	for _, parts := range kvKeywords {
		all = append(all, kvExpand(parts)...)
	}
	return
}()

// kvStart is kvDispatch's per-byte gate, for the raw byte in both cases. Separate
// because almost every byte is rejected, and 256 bytes stay in cache where
// kvDispatch's 6 KiB of slice headers do not.
var kvStart = func() (g [256]bool) {
	for c := range kvDispatch {
		if len(kvDispatch[c]) > 0 {
			g[c] = true
			g[upperASCII(byte(c))] = true
		}
	}
	return
}()

// secretKVCandidate reports whether the line can match the secret-kv regex.
func secretKVCandidate(s string) bool {
	for i := 0; i < len(s); i++ {
		if !kvStart[s[i]] {
			continue
		}
		for _, w := range kvDispatch[lowerASCII(s[i])] {
			if hasPrefixFold(s[i:], w) && kvTail(s, i+len(w)) {
				return true
			}
		}
	}
	return false
}

// kvTail reports whether an assignment follows the keyword ending at j, directly
// or after one suffix.
func kvTail(s string, j int) bool {
	if kvAssign(s, j) {
		return true
	}
	k := j
	if k < len(s) && (s[k] == '_' || s[k] == '-') {
		k++
	}
	for _, w := range kvSuffixes {
		if hasPrefixFold(s[k:], w) && kvAssign(s, k+len(w)) {
			return true
		}
	}
	return false
}

// kvAssign matches an assignment and the first byte of its value. `:=`, `=>`,
// `==` and the list openers need no case of their own: their next byte is one the
// unquoted class admits.
func kvAssign(s string, j int) bool {
	// The key's closing quote may be escaped (`{\"password\":\"x\"}`).
	if j+1 < len(s) && s[j] == '\\' && (s[j+1] == '"' || s[j+1] == '\'') {
		j += 2
	} else if j < len(s) && (s[j] == '"' || s[j] == '\'') {
		j++
	}
	for j < len(s) && isRegexpSpace(s[j]) {
		j++
	}
	if j >= len(s) || (s[j] != ':' && s[j] != '=') {
		return false
	}
	j++
	for j < len(s) && isRegexpSpace(s[j]) {
		j++
	}
	// Only its own kind cannot start a quoted value. A backslash falls through
	// and is admitted: it may open an escaped quote or an unquoted value.
	if j < len(s) && (s[j] == '"' || s[j] == '\'') {
		q := s[j]
		j++
		return j < len(s) && s[j] != q
	}
	return j < len(s) && !isValueDelim(s[j])
}

// isRegexpSpace is exactly Go regexp's \s, which has no \v. Since isValueDelim
// negates it, a wider class would reject a value starting with \v that the regex
// matches.
func isRegexpSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\f' || c == '\r'
}

// isValueDelim is the secret-kv value class' exclusion set, `[\s"'&,;}\])]`.
func isValueDelim(c byte) bool {
	switch c {
	case '"', '\'', '&', ',', ';', '}', ']', ')':
		return true
	}
	return isRegexpSpace(c)
}

// isSecretKey reports whether secretKVRegexp accepts key, all of it, as the key
// of an assignment. TestSecretKeyAgreesWithTheRegex holds the two together.
func isSecretKey(key string) bool {
	key = strings.TrimRight(key, "\t\n\f\r ")
	if n := len(key); n > 0 && (key[n-1] == '"' || key[n-1] == '\'') {
		key = strings.TrimSuffix(key[:n-1], `\`)
	}
	if endsInKeyword(key) {
		return true
	}
	for _, w := range kvSuffixes {
		if !hasSuffixFold(key, w) {
			continue
		}
		head := key[:len(key)-len(w)]
		if n := len(head); n > 0 && (head[n-1] == '_' || head[n-1] == '-') {
			head = head[:n-1]
		}
		if endsInKeyword(head) {
			return true
		}
	}
	return false
}

func endsInKeyword(key string) bool {
	for _, w := range kvSpellings {
		if hasSuffixFold(key, w) {
			return true
		}
	}
	return false
}

func hasSuffixFold(s, lowerWord string) bool {
	return len(s) >= len(lowerWord) && hasPrefixFold(s[len(s)-len(lowerWord):], lowerWord)
}
