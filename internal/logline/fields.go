// SPDX-License-Identifier: MIT

package logline

import (
	"strings"
	"unsafe"

	ljson "github.com/JohanLindvall/lightning/pkg/json"
	"github.com/JohanLindvall/logfmt"

	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// LineKey is the synthetic key that resolves to the whole raw line.
const LineKey = "__line__"

// SeverityKey is the synthetic key exposing a record's enriched severity. Only
// the keep/drop rules resolve it. It lives here so the log-metrics engine, which
// shares the selector language, can refuse it by name rather than compile a rule
// that matches nothing.
const SeverityKey = "__severity__"

// ResolveKey resolves a key for both the rules and the log-metrics engine:
// LineKey is the raw body, then a non-empty attribute, then the line's own field.
// A present but empty attribute does not shadow a line field.
//
// A plain function, so the callers' pooled contexts need no closure per line.
func ResolveKey(key, raw string, lookup func(string) string, ki *KeyIndex, lf *Fields) string {
	if key == LineKey {
		return raw
	}
	if lookup != nil {
		if v := lookup(key); v != "" {
			return v
		}
	}
	return ki.Get(lf, key)
}

// Fields lazily extracts the referenced fields from a JSON or logfmt line. The
// line is parsed once, on the first miss.
//
// Values live in slots parallel to KeyIndex.keys: a map keyed by the line's bytes
// would allocate a string per key per line.
type Fields struct {
	line   string
	vals   []string // per-slot extracted values (see KeyIndex.want)
	raws   [][]byte // reused GetPaths output buffer
	parsed bool
}

// Reset points the Fields at a new line, keeping the backing slices.
func (lf *Fields) Reset(line string) {
	lf.line = line
	lf.parsed = false
	clear(lf.vals)
}

// Release drops every reference into the last line (values and raws may alias it),
// so a pooled holder does not pin a maximum-size entry.
func (lf *Fields) Release() {
	lf.line = ""
	lf.parsed = false
	clear(lf.vals)
	clear(lf.raws)
}

// NewKeyIndex builds an empty index; callers Add every key their rules read.
func NewKeyIndex() KeyIndex {
	return KeyIndex{want: map[string]int{}}
}

// KeyIndex holds the distinct line-field keys a rule set reads and their dotted
// JSON paths (parallel slices). want maps each key to its slot: its index in keys
// and paths, and hence in Fields.vals.
type KeyIndex struct {
	keys  []string
	paths [][]string
	want  map[string]int
}

// Add registers a field key; repeats, the empty key and both synthetic keys are
// ignored. Registering SeverityKey would let a line carrying "__severity__" in
// its own body satisfy or dodge a severity rule when the record has no severity.
//
// A key named "1" is registered like any other: its meaning as a constant belongs
// to the metrics value DSL, not to this shared index.
func (ki *KeyIndex) Add(key string) {
	if key == "" || key == LineKey || key == SeverityKey {
		return
	}
	if _, ok := ki.want[key]; ok {
		return
	}
	ki.want[key] = len(ki.keys)
	ki.keys = append(ki.keys, key)
	ki.paths = append(ki.paths, strings.Split(key, "."))
}

// Empty reports whether no rule reads any line field.
func (ki *KeyIndex) Empty() bool { return len(ki.keys) == 0 }

// Get returns the value of key from the line, parsing it on first use.
func (ki *KeyIndex) Get(lf *Fields, key string) string {
	if ki.Empty() {
		return ""
	}
	slot, ok := ki.want[key]
	if !ok {
		return "" // no rule registered it
	}
	if !lf.parsed {
		if len(lf.vals) < len(ki.keys) {
			lf.vals = make([]string, len(ki.keys))
		}
		ki.Parse(lf)
		lf.parsed = true
	}
	return lf.vals[slot]
}

// Parse fills lf.vals with the referenced keys: JSON when the line starts with
// '{', otherwise logfmt (flat keys only). Duplicate keys resolve as in
// logattrs.Extractor.Extract: JSON keeps the first, logfmt the last.
func (ki *KeyIndex) Parse(lf *Fields) {
	if t := strings.TrimSpace(lf.line); strings.HasPrefix(t, "{") {
		// Read-only: GetPaths does not write to buf, and its outputs alias it.
		buf := unsafe.Slice(unsafe.StringData(t), len(t))
		raws, err := ljson.GetPaths(buf, ki.paths, lf.raws)
		lf.raws = raws
		if err != nil {
			return
		}
		for i, raw := range raws {
			if len(raw) == 0 {
				continue
			}
			if s, ok := RawScalarString(raw); ok {
				lf.vals[i] = s // raws is parallel to the slots
			}
		}
		return
	}
	// Fast path, sound only because bare keys resolve to nothing (below).
	if strings.IndexByte(lf.line, '=') < 0 {
		return
	}
	buf := unsafe.Slice(unsafe.StringData(lf.line), len(lf.line))
	_ = logfmt.Iterate(buf, func(key, val []byte) bool {
		// The lookup form map[string(bytes)] does not allocate.
		slot, ok := ki.want[string(key)]
		if !ok {
			return true
		}
		// A bare key is prose: `weight=10 disk error` must not resolve error=true,
		// least of all depending on an unrelated '=' elsewhere on the line.
		if logfmt.IsBareKey(val) {
			return true
		}
		// Decode escapes as the JSON path does, so one value matches the same
		// selectors in both formats.
		lf.vals[slot] = logattrs.LogfmtValueView(buf, val)
		return true
	})
}

// canonicalInteger strips leading zeros and a negative zero from an integer token,
// so it reads as the attribute decodeScalar lifts from the same field. By text,
// not by parsing, to stay exact past int64.
func canonicalInteger(raw []byte) string {
	neg := raw[0] == '-'
	digits := raw
	if neg {
		digits = raw[1:]
	}
	i := 0
	for i < len(digits)-1 && digits[i] == '0' {
		i++
	}
	digits = digits[i:]
	isZero := len(digits) == 1 && digits[0] == '0'
	switch {
	case i == 0 && (!neg || !isZero):
		return string(raw)
	case neg && !isZero:
		return "-" + string(digits)
	}
	return string(digits)
}

// RawScalarString renders a raw JSON scalar token as a string, rejecting objects,
// arrays and null. It must render as the attribute logattrs.decodeScalar lifts
// from the same field.
func RawScalarString(raw []byte) (string, bool) {
	if len(raw) == 0 {
		return "", false // shape check at the parse seam; GetPaths never yields this
	}
	switch raw[0] {
	case '"':
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return "", false
		}
		s, err := ljson.UnescapeString(raw[1 : len(raw)-1])
		return s, err == nil
	case 't':
		if string(raw) == "true" { // comparison does not allocate
			return "true", true
		}
		return "", false
	case 'f':
		if string(raw) == "false" {
			return "false", true
		}
		return "", false
	case '{', '[', 'n':
		return "", false
	default: // number
		// float64 would collapse adjacent 64-bit ids into one series. Past int64
		// this stays exact where decodeScalar rounds (see IsIntegerToken).
		if logattrs.IsIntegerToken(raw) {
			return canonicalInteger(raw), true
		}
		f, err := ljson.ParseFloat(raw)
		if err != nil {
			return "", false
		}
		if f == 0 {
			// Drop the sign of negative zero, as decodeScalar does.
			f = 0
		}
		// As pcommon renders the same field read back off a record. Any other
		// format renames series when an unrelated logAttributes rule changes.
		return logattrs.FloatString(f), true
	}
}
