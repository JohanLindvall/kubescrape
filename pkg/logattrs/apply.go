// SPDX-License-Identifier: MIT

package logattrs

import (
	"math"
	"strconv"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Put sets each attribute on m with its decoded type, overwriting existing keys.
// A whole float64 within ±2^53 is stored as an int.
func Put(m pcommon.Map, attrs []Attr) {
	for _, a := range attrs {
		switch v := a.Val.(type) {
		case string:
			m.PutStr(a.Key, v)
		case bool:
			m.PutBool(a.Key, v)
		case float64:
			if i, ok := storedAsInt(v); ok {
				m.PutInt(a.Key, i)
			} else {
				m.PutDouble(a.Key, v)
			}
		case int64:
			m.PutInt(a.Key, v)
		}
	}
}

// Key returns a stable identity for a set of attributes, for grouping records
// that share resource- or scope-level attributes. It depends on attribute order,
// which Extract keeps deterministic.
func Key(attrs []Attr) string {
	if len(attrs) == 0 {
		return ""
	}
	var b strings.Builder
	for _, a := range attrs {
		b.WriteString(a.Key)
		b.WriteByte('=')
		// Tag the type and quote strings, so different values cannot alias and merge
		// records into one resource. Every Attr type needs a case for that reason.
		switch v := a.Val.(type) {
		case string:
			b.WriteByte('s')
			b.WriteString(strconv.Quote(v))
		case bool:
			b.WriteByte('b')
			b.WriteString(strconv.FormatBool(v))
		case float64:
			// Key a float as the int Put stores it as, or {"shard":2} and
			// {"shard":2.0} make two groups with identical resources.
			if i, ok := storedAsInt(v); ok {
				b.WriteByte('i')
				b.WriteString(strconv.FormatInt(i, 10))
				break
			}
			b.WriteByte('f')
			b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
		case int64:
			b.WriteByte('i')
			b.WriteString(strconv.FormatInt(v, 10))
		}
		b.WriteByte('\x00')
	}
	return b.String()
}

// storedAsInt reports whether Put stores v as an int, and which: whole and inside
// ±2^53. Past that the int's digits would differ from what FloatString renders for
// the same field.
func storedAsInt(v float64) (int64, bool) {
	if v != math.Trunc(v) || math.Abs(v) >= 1<<53 {
		return 0, false
	}
	return int64(v), true
}
