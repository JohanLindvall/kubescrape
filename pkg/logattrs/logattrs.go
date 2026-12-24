// SPDX-License-Identifier: MIT

// Package logattrs lifts configured keys out of a structured log line (JSON or
// logfmt) onto the exported record as resource, scope or log-record attributes.
// They are returned separately because resource and scope attributes affect how
// records group into ResourceLogs/ScopeLogs.
package logattrs

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	ljson "github.com/JohanLindvall/lightning/pkg/json"
	"github.com/JohanLindvall/logfmt"
)

// Target selects where an extracted attribute lands.
type Target string

// The three targets.
const (
	TargetLog      Target = "log"      // the log record (default)
	TargetScope    Target = "scope"    // the scope
	TargetResource Target = "resource" // the resource
)

// Rule maps one line key to an exported attribute.
type Rule struct {
	// Key is the line's key; dotted keys descend into nested JSON objects
	// ("http.status"). For logfmt only flat keys apply.
	//
	// JSON scalars keep their type (`"status":503` is an int64); logfmt has no
	// type syntax, so its values are strings (`status=503` is "503").
	Key string `json:"key"`
	// Attribute is the exported attribute name; defaults to Key.
	Attribute string `json:"attribute,omitempty"`
	// Target is resource, scope, or log (default).
	Target Target `json:"target,omitempty"`
}

// Config is the list of extraction rules.
type Config struct {
	Rules []Rule `json:"rules"`
}

// Attr is one extracted key/value; Val is a string, float64, bool, or int64
// as decoded from the line.
type Attr struct {
	Key string
	Val any
}

// Result holds the extracted attributes grouped by target.
type Result struct {
	Resource []Attr
	Scope    []Attr
	Log      []Attr
}

// Empty reports whether nothing was extracted.
func (r Result) Empty() bool {
	return len(r.Resource) == 0 && len(r.Scope) == 0 && len(r.Log) == 0
}

// Extractor applies a compiled Config to log lines.
type Extractor struct {
	rules []compiledRule
	// paths mirrors rules, for a single-scan JSON extraction of every rule.
	paths [][]string
	// want maps each rule's key to the rules using it, for the logfmt scan.
	want map[string][]int
	// scratch pools per-call state; one Extractor serves several goroutines.
	scratch sync.Pool
}

// scratch is the reusable per-Extract state.
type scratch struct {
	raws  [][]byte
	vals  []string
	found []bool
}

type compiledRule struct {
	attr string
	tgt  Target
}

// New compiles an Extractor from cfg (nil or empty = a nil Extractor, which
// extracts nothing).
func New(cfg *Config) (*Extractor, error) {
	if cfg == nil || len(cfg.Rules) == 0 {
		return nil, nil
	}
	e := &Extractor{want: map[string][]int{}}
	for i, r := range cfg.Rules {
		if r.Key == "" {
			return nil, fmt.Errorf("logattrs rule %d: empty key", i)
		}
		tgt := r.Target
		if tgt == "" {
			tgt = TargetLog
		}
		if tgt != TargetLog && tgt != TargetScope && tgt != TargetResource {
			return nil, fmt.Errorf("logattrs rule %d: bad target %q (want resource, scope or log)", i, tgt)
		}
		attr := r.Attribute
		if attr == "" {
			attr = r.Key
		}
		path := strings.Split(r.Key, ".")
		e.rules = append(e.rules, compiledRule{attr: attr, tgt: tgt})
		e.paths = append(e.paths, path)
		e.want[r.Key] = append(e.want[r.Key], i)
	}
	return e, nil
}

// Extract parses line (JSON when it starts with '{', else logfmt) and returns the
// configured attributes, in rule order. A nil Extractor returns an empty Result.
//
// A string value without an escape to decode aliases line, and Put does not copy
// it either, so line stays alive as long as the payload does. A caller extracting
// from a string the payload does not otherwise hold should copy (strings.Clone)
// what it keeps.
//
// For a duplicate key JSON keeps the first occurrence and logfmt the last, as
// their readers yield them.
func (e *Extractor) Extract(line string) Result {
	var res Result
	if e == nil {
		return res
	}
	sc, _ := e.scratch.Get().(*scratch)
	if sc == nil {
		sc = &scratch{vals: make([]string, len(e.rules)), found: make([]bool, len(e.rules))}
	}
	defer e.release(sc)
	if t := strings.TrimSpace(line); strings.HasPrefix(t, "{") {
		// Read-only: lightning does not write to buf.
		buf := unsafe.Slice(unsafe.StringData(t), len(t))
		raws, err := ljson.GetPaths(buf, e.paths, sc.raws[:0])
		sc.raws = raws[:0]
		if err != nil {
			return res
		}
		for i, raw := range raws {
			if raw == nil {
				continue
			}
			if v, ok := decodeScalar(raw); ok {
				e.add(&res, i, v)
			}
		}
		return res
	}
	// Fast path, sound only because bare keys lift nothing (below).
	if strings.IndexByte(line, '=') < 0 {
		return res
	}
	// Emitted in rule order below, so equal attribute sets yield equal grouping
	// keys.
	vals, found := sc.vals, sc.found
	for i := range found {
		vals[i], found[i] = "", false
	}
	buf := unsafe.Slice(unsafe.StringData(line), len(line))
	_ = logfmt.Iterate(buf, func(key, val []byte) bool {
		// A bare key is prose: `weight=10 disk error` must not lift error="true",
		// least of all depending on an unrelated '=' elsewhere on the line.
		if logfmt.IsBareKey(val) {
			return true
		}
		if idxs, ok := e.want[string(key)]; ok { // this lookup form does not allocate
			// Decode escapes as the JSON arm does: a lifted attribute is consulted
			// before the line, so a different spelling would change what a
			// selector or label matches.
			decoded := LogfmtValueView(buf, val)
			for _, i := range idxs {
				vals[i] = decoded
				found[i] = true
			}
		}
		return true
	})
	for i := range e.rules {
		if found[i] {
			e.add(&res, i, vals[i])
		}
	}
	return res
}

// release drops every reference into the last line before pooling, so the pool
// does not pin a maximum-size entry. Clear raws to its capacity: the GC scans the
// whole backing array.
func (e *Extractor) release(sc *scratch) {
	clear(sc.raws[:cap(sc.raws)])
	clear(sc.vals) // alias the line too
	e.scratch.Put(sc)
}

// decodeScalar renders a raw JSON scalar token as its typed value; objects, arrays
// and null report false. Escape-free strings alias the line (see Extract).
func decodeScalar(raw []byte) (any, bool) {
	if len(raw) == 0 {
		return nil, false // shape check at the parse seam; GetPaths never yields this
	}
	switch raw[0] {
	case '"':
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return nil, false
		}
		s, err := ljson.UnescapeString(raw[1 : len(raw)-1])
		if err != nil {
			return nil, false
		}
		return s, true
	case 't':
		return true, string(raw) == "true" // comparison does not allocate
	case 'f':
		return false, string(raw) == "false"
	case '{', '[', 'n':
		return nil, false
	default: // number
		// int64 first: float64 is off by one or more for 64-bit ids past 2^53.
		if IsIntegerToken(raw) {
			if i, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
				return i, true
			}
		}
		f, err := ljson.ParseFloat(raw)
		if err != nil {
			return nil, false
		}
		if f == 0 {
			// Drop the sign of negative zero: Put stores it as an int, but
			// FloatString would render "-0".
			f = 0
		}
		return f, true
	}
}

// IsIntegerToken reports whether a JSON number token is a plain integer (an
// optional sign, then digits only), so its text is the exact decimal value. It is
// shared with internal/logline's RawScalarString so that one field classifies the
// same as an attribute and as a metric label.
//
// Accepted divergence: past int64's range a label keeps the exact text while an
// attribute is rounded through float64.
func IsIntegerToken(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	i := 0
	if raw[0] == '-' {
		i = 1
	}
	if i == len(raw) {
		return false
	}
	for ; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false // '.', 'e', 'E', or not a number token at all
		}
	}
	return true
}

// FloatString renders a float64 the way pcommon.Value.AsString does: 'f' inside
// [1e-6, 1e21), 'e' with an unpadded exponent outside it, NaN and Infinity spelled
// out. A field must render the same however it reaches an exported string, or one
// value makes two metric series.
func FloatString(f float64) string {
	if math.IsNaN(f) {
		return "NaN"
	}
	if math.IsInf(f, 1) {
		return "Infinity"
	}
	if math.IsInf(f, -1) {
		return "-Infinity"
	}
	scratch := [64]byte{}
	b := scratch[:0]
	abs := math.Abs(f)
	format := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// "e-09" to "e-9"
		n := len(b)
		if n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return string(b)
}

func (e *Extractor) add(res *Result, i int, v any) {
	a := Attr{Key: e.rules[i].attr, Val: v}
	switch e.rules[i].tgt {
	case TargetResource:
		res.Resource = append(res.Resource, a)
	case TargetScope:
		res.Scope = append(res.Scope, a)
	default:
		res.Log = append(res.Log, a)
	}
}
