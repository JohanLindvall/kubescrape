// SPDX-License-Identifier: MIT

package otlpingest

// Redaction of pushed log bodies (ServerConfig.Scrub), whatever shape the body has:
// a scalar under a secret key is replaced whole, and every other string leaf is
// scrubbed, keyed entries probed as "key=value" the way the patterns are written
// for lines.
//
// Pushed attributes (resource, scope and log record) are not scrubbed: an
// accepted residual, listed in docs/CONFIGURATION.md.

import (
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// maxBodyScrubDepth is the deepest level at which a decodable body can hold a
// string leaf, so no pushed secret is missed for depth. It is derived from the
// wire guard (depth.go): a log body's AnyValue sits at wire depth 4, each array
// level costs two more (a map three), and a string leaf is one below its
// AnyValue, so a leaf at scrub depth d sits at wire depth at least 5+2d.
const maxBodyScrubDepth = (maxNestingDepth - 5) / 2

// scrubBody redacts every string leaf of a log body, structured ones included:
// SDKs send credentials as fields of a map body.
func (s *Server) scrubBody(v pcommon.Value, depth int) { s.scrubValue("", v, depth) }

// scrubValue redacts v, using key for context when v is a map entry.
//
// A key in the secret-kv vocabulary decides alone: the whole scalar goes, since
// a pattern written for LINES would stop at its first space or delimiter. A
// nested map under such a key is judged by its own keys; docs/CONFIGURATION.md
// names that as a residual.
//
// Under any other key a string is tried on its own, then as "key=value", which
// is what the user's own rules may be written for.
func (s *Server) scrubValue(key string, v pcommon.Value, depth int) {
	if depth > maxBodyScrubDepth {
		return
	}
	if isNonEmptyScalar(v) {
		if replacement, ok := s.cfg.Scrub.RedactKeyed(key); ok {
			v.SetStr(replacement)
			return
		}
	}
	switch v.Type() {
	case pcommon.ValueTypeStr:
		if scrubbed := s.cfg.Scrub.Scrub(v.Str()); scrubbed != v.Str() {
			v.SetStr(scrubbed)
			return
		}
		if key == "" {
			return
		}
		probe := key + "=" + v.Str()
		scrubbed := s.cfg.Scrub.Scrub(probe)
		if scrubbed == probe {
			return
		}
		// Cut the prefixed key, not at the first '=': a key may contain one. When
		// the pattern consumed the key too, keep the whole scrubbed text, since the
		// redaction is already counted.
		if tail, ok := strings.CutPrefix(scrubbed, key+"="); ok {
			v.SetStr(tail)
			return
		}
		v.SetStr(scrubbed)
	case pcommon.ValueTypeMap:
		m := v.Map()
		m.Range(func(k string, mv pcommon.Value) bool {
			s.scrubValue(k, mv, depth+1)
			return true
		})
	case pcommon.ValueTypeSlice:
		sl := v.Slice()
		for i := 0; i < sl.Len(); i++ {
			// A slice element has no key of its own; it inherits the key of the
			// entry holding the slice ("args": ["api_key=sk-1"]).
			s.scrubValue(key, sl.At(i), depth+1)
		}
	}
}

func isNonEmptyScalar(v pcommon.Value) bool {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return v.Str() != ""
	case pcommon.ValueTypeBytes:
		return v.Bytes().Len() > 0
	case pcommon.ValueTypeInt, pcommon.ValueTypeDouble, pcommon.ValueTypeBool:
		return true
	default:
		return false
	}
}
