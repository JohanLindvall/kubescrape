// SPDX-License-Identifier: MIT

package metrics

import (
	"errors"
	"math/bits"
	"slices"
	"strings"

	"github.com/JohanLindvall/haste/xxh3"
)

// kv is one label. A label set is a plain slice, whose order does not matter: series are
// keyed by an order-independent hash (labels.hash).
type kv struct{ key, value string }

type labels []kv

func (l labels) get(key string) (string, bool) {
	for _, e := range l {
		if e.key == key {
			return e.value, true
		}
	}
	return "", false
}

// maxLabelValueBytes bounds ONE retained label value. The cardinality cap counts label
// combinations, not bytes, and a value can be a whole log line held for maxAge. set()
// applies it, so that the value HASHED is the value RENDERED; otherwise two long values
// would hash apart and render alike.
const maxLabelValueBytes = 256

// truncLabelCut returns the length a value is cut to. The resource hash paths use it to
// fold a reslice, without a copy, of exactly what set() retains.
func truncLabelCut(v string) int {
	if len(v) <= maxLabelValueBytes {
		return len(v)
	}
	end := maxLabelValueBytes
	// Back off to a rune boundary, so that the value stays valid UTF-8.
	for end > 0 && v[end]&0xC0 == 0x80 {
		end--
	}
	if end == 0 {
		// All continuation bytes: already invalid UTF-8. An empty value would drop the
		// label and merge two series, so cut at the byte bound.
		end = maxLabelValueBytes
	}
	return end
}

// truncLabelValue bounds a value, COPYING when it cuts: a slice would pin the whole log
// line for as long as the series lives.
func truncLabelValue(v string) string {
	if len(v) <= maxLabelValueBytes {
		return v
	}
	return string([]byte(v[:truncLabelCut(v)]))
}

// set appends or replaces key with value, returning the (possibly grown) slice. Empty
// keys and values are ignored.
func (l labels) set(key, value string) labels {
	if key == "" || value == "" {
		return l
	}
	value = truncLabelValue(value)
	for i := range l {
		if l[i].key == key {
			l[i].value = value
			return l
		}
	}
	return append(l, kv{key, value})
}

// strHash is one string's 128-bit xxh3 hash, the input to every accumulator here. A
// collision would merge two series unnoticed, but at that width its chance is about 1e-31
// per metric at the 10000-series cap, so there is no check hash and no counter for it.
func strHash(s string) xxh3.Uint128 { return xxh3.Sum128String(s) }

// hashAccum is the order-independent accumulator of the label set.
//
// The fold is XOR because it is self-inverse, which resLabelsAccum needs to cancel a
// pair. The price is that a pair folded twice VANISHES, so {k=v, k=v} would merge with
// {}. No fold may therefore see a key twice: label sets are built through set(), and
// resourceAccum proves uniqueness itself.
func (l labels) hashAccum() xxh3.Uint128 {
	var h xxh3.Uint128
	for _, e := range l {
		h = xor128(h, combineHash(strHash(e.key), strHash(e.value)))
	}
	return h
}

// hash is the finalized order-independent hash of the label set.
func (l labels) hash() xxh3.Uint128 { return mixHash(l.hashAccum()) }

// String serializes the labels into a key-sorted form such as `{a="1", b="2"}`, dropping
// empty values and escaping the rest. It is the inverse of parseLabels.
func (l labels) String() string {
	sorted := make(labels, 0, len(l))
	size := 2
	for _, e := range l {
		if e.value != "" {
			size += len(e.key) + len(e.value) + 5
			sorted = append(sorted, e)
		}
	}
	slices.SortFunc(sorted, func(a, b kv) int { return strings.Compare(a.key, b.key) })

	var sb strings.Builder
	sb.Grow(size)
	sb.WriteByte('{')
	for i, e := range sorted {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(escapeKey(e.key))
		sb.WriteString(`="`)
		sb.WriteString(escapeValue(e.value))
		sb.WriteByte('"')
	}
	sb.WriteByte('}')
	return sb.String()
}

func escapeValue(v string) string {
	if !strings.ContainsAny(v, "\"\\\n") {
		return v
	}
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return strings.ReplaceAll(v, "\n", `\n`)
}

// escapeKey escapes a label key: the value escapes plus '=', ',' and an EDGE space.
// Resource keys are arbitrary strings, and unescaped, parseLabels would split the pair in
// the wrong place or lose the space, exporting a key other than the one hashed.
func escapeKey(k string) string {
	if !strings.ContainsAny(k, "=,\"\\\n") && !hasEdgeSpace(k) {
		return k
	}
	var sb strings.Builder
	sb.Grow(len(k) + 4)
	for i := 0; i < len(k); i++ {
		switch k[i] {
		case '\\', '=', ',', '"':
			sb.WriteByte('\\')
			sb.WriteByte(k[i])
		case '\n':
			sb.WriteString(`\n`)
		case ' ':
			if i == 0 || i == len(k)-1 {
				sb.WriteByte('\\')
			}
			sb.WriteByte(' ')
		default:
			sb.WriteByte(k[i])
		}
	}
	return sb.String()
}

func hasEdgeSpace(k string) bool {
	return k != "" && (k[0] == ' ' || k[len(k)-1] == ' ')
}

// unescapeKey reverses escapeKey.
func unescapeKey(k string) string {
	if !strings.Contains(k, `\`) {
		return k
	}
	var sb strings.Builder
	sb.Grow(len(k))
	for i := 0; i < len(k); i++ {
		if k[i] == '\\' && i+1 < len(k) {
			i++
			if k[i] == 'n' {
				sb.WriteByte('\n')
			} else {
				sb.WriteByte(k[i])
			}
			continue
		}
		sb.WriteByte(k[i])
	}
	return sb.String()
}

// indexUnescapedEq returns the index of the first unescaped '=', or -1.
func indexUnescapedEq(s string) int {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++ // skip the escaped byte
		case '=':
			return i
		}
	}
	return -1
}

var errBadLabelString = errors.New("invalid label string")

// parseLabels parses a `{k="v", ...}` string back into a key-sorted label set.
func parseLabels(in string) (labels, error) {
	if len(in) < 2 || in[0] != '{' || in[len(in)-1] != '}' {
		return nil, errBadLabelString
	}
	var out labels
	s := in[1 : len(in)-1]
	for s != "" {
		// Skip exactly the separator String writes: trimming more would eat a key's
		// own spaces.
		s = strings.TrimPrefix(s, " ")
		eq := indexUnescapedEq(s)
		if eq < 0 {
			return nil, errBadLabelString
		}
		key, rest := unescapeKey(s[:eq]), s[eq+1:]
		if key == "" {
			return nil, errBadLabelString
		}
		var value string
		value, s = scanLabelValue(rest)
		if value != "" {
			out = append(out, kv{key, value})
		}
	}
	slices.SortFunc(out, func(a, b kv) int { return strings.Compare(a.key, b.key) })
	return out, nil
}

// scanLabelValue reads one value off the front of s, returning it unescaped with the
// remainder after its separating comma. An unquoted value runs to the next comma.
func scanLabelValue(s string) (value, rest string) {
	// Fast path: no quote or escape before the next comma.
	if i := strings.IndexAny(s, "\\\","); i == -1 {
		return s, ""
	} else if s[i] == ',' {
		return s[:i], s[i+1:]
	}

	var sb strings.Builder
	var quoted, escaped bool
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case escaped:
			escaped = false
			if c == 'n' {
				c = '\n'
			}
		case c == '\\':
			escaped = true
			continue
		case c == '"':
			quoted = !quoted
			continue
		case !quoted && c == ',':
			return sb.String(), s[i+1:]
		}
		sb.WriteByte(c)
	}
	return sb.String(), ""
}

const (
	prime1 uint64 = 11400714785074694791
	prime2 uint64 = 14029467366897019727
	prime3 uint64 = 1609587929392839161
	prime4 uint64 = 9650029242287828579
	prime5 uint64 = 2870177450012600261
)

// xor128 is the fold, and its own inverse. Nothing may fold the same (domain, key,
// value) twice; see hashAccum.
func xor128(a, b xxh3.Uint128) xxh3.Uint128 {
	return xxh3.Uint128{Hi: a.Hi ^ b.Hi, Lo: a.Lo ^ b.Lo}
}

// combineHash folds a key's and a value's hashes into one contribution. Both output
// halves depend on all 256 input bits.
//
// The distinct primes keep key=value from colliding with value=key, and a zero pair from
// contributing nothing. Hashes are never persisted, so this formula may change.
func combineHash(h1, h2 xxh3.Uint128) xxh3.Uint128 {
	loHi, loLo := bits.Mul64(h1.Lo^prime1, h2.Lo^prime2)
	hiHi, hiLo := bits.Mul64(h1.Hi^prime3, h2.Hi^prime4)
	return mixHash(xxh3.Uint128{Hi: loHi ^ hiLo, Lo: loLo ^ hiHi})
}

// combineResHash is combineHash in a separate domain for resource pairs. Without it, two
// series with the same pairs split differently between resource and labels would merge:
// pod a logging peer=b and pod b logging peer=a. Hash width cannot help, because the
// inputs really are equal. Resource labels belong to this domain too.
func combineResHash(h1, h2 xxh3.Uint128) xxh3.Uint128 {
	loHi, loLo := bits.Mul64(h1.Lo^prime4, h2.Lo^prime5)
	hiHi, hiLo := bits.Mul64(h1.Hi^prime1, h2.Hi^prime2)
	return mixHash(xxh3.Uint128{Hi: loHi ^ hiLo, Lo: loLo ^ hiHi})
}

// mixHash is the final avalanche; each half is mixed with the other, so that they do not
// become two independent 64-bit hashes.
func mixHash(h xxh3.Uint128) xxh3.Uint128 {
	h.Lo ^= h.Hi >> 33
	h.Lo *= prime2
	h.Hi ^= h.Lo >> 29
	h.Hi *= prime3
	h.Lo ^= h.Hi >> 32
	h.Lo *= prime1
	h.Hi ^= h.Lo >> 31
	h.Hi *= prime4
	h.Lo ^= h.Hi >> 27
	return h
}
