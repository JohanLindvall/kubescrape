// SPDX-License-Identifier: MIT

package otlpingest

// The rendering-size estimate (logchain.go) may never under-charge: it decides
// whether an unauthenticated sender's structured body is rendered through
// AsString.

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// hostileStrings are shapes whose JSON rendering costs more than their bytes.
// pdata does not validate UTF-8 on decode, so arbitrary bytes reach a body
// string.
var hostileStrings = map[string]string{
	"plain":       strings.Repeat("a", 1000),
	"quotes":      strings.Repeat(`"`, 1000),
	"backslashes": strings.Repeat(`\`, 1000),
	"nul":         strings.Repeat("\x00", 1000),
	"control":     strings.Repeat("\x1f", 1000),
	"newlines":    strings.Repeat("\n", 1000),
	"tabs":        strings.Repeat("\t", 1000),
	"invalidUTF8": strings.Repeat("\xff", 1000),
	"u2028":       strings.Repeat(" ", 300),
	"u2029":       strings.Repeat(" ", 300),
	"mixed":       strings.Repeat("a\xff\"\n \x00", 200),
	"multibyte":   strings.Repeat("é🙂", 300),
	"html":        strings.Repeat("<&>", 300), // HTML escaping is off: 1x
}

// Checked against the real renderer in both positions a string can occupy:
// value and key.
func TestEscapedLenNeverUnderchargesTheRenderer(t *testing.T) {
	for name, s := range hostileStrings {
		est := escapedLen(s)

		v := pcommon.NewValueMap()
		v.Map().PutStr("k", s)
		// {"k":"<value>"} — the framing is 8 bytes.
		if got := len(v.AsString()) - 8; est < got {
			t.Errorf("%s as a VALUE: escapedLen = %d, AsString renders %d (%.2fx undercharged)",
				name, est, got, float64(got)/float64(est))
		}

		k := pcommon.NewValueMap()
		k.Map().PutStr(s, "v")
		if got := len(k.AsString()) - 8; est < got {
			t.Errorf("%s as a KEY: escapedLen = %d, AsString renders %d (%.2fx undercharged)",
				name, est, got, float64(got)/float64(est))
		}
	}
}

// base64 rounds up, so a truncating estimate is low for any length that is not
// a multiple of three.
func TestBytesEstimateNeverUnderchargesBase64(t *testing.T) {
	for n := range 32 {
		v := pcommon.NewValueMap()
		v.Map().PutEmptyBytes("k").FromRaw(make([]byte, n))
		rem := maxChainBodyBytes
		renderedSizeOver(v, &rem, 0)
		charged := maxChainBodyBytes - rem
		if got := len(v.AsString()); charged < got {
			t.Errorf("%d-byte value: charged %d, AsString renders %d", n, charged, got)
		}
	}
}

// Random value trees against the real renderer, which cover the framing:
// braces, quotes, commas, and the `null` of an empty bytes value.
func TestRenderedSizeEstimateNeverUnderchargesTheRenderer(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260818)) // fixed seed: a failure must be reproducible
	strs := []string{"", "a", `"`, "\n", "\x00", "\xff", " ", "é", strings.Repeat("k", 17)}
	var build func(depth int) pcommon.Value
	build = func(depth int) pcommon.Value {
		switch n := rnd.Intn(7); {
		case n == 0 && depth < 4:
			v := pcommon.NewValueMap()
			for i := 0; i < rnd.Intn(4); i++ {
				build(depth + 1).CopyTo(v.Map().PutEmpty(strs[rnd.Intn(len(strs))]))
			}
			return v
		case n == 1 && depth < 4:
			v := pcommon.NewValueSlice()
			for i := 0; i < rnd.Intn(4); i++ {
				build(depth + 1).CopyTo(v.Slice().AppendEmpty())
			}
			return v
		case n == 2:
			return pcommon.NewValueInt(int64(rnd.Intn(1 << 30)))
		case n == 3:
			// Not rnd.Float64(): a negative value in [1e-6, 1e-5) is where
			// encoding/json uses its 'f' format and the sign costs a 25th
			// character, and Float64 almost never lands there.
			switch rnd.Intn(3) {
			case 0:
				return pcommon.NewValueDouble(-rnd.Float64() * 1e-5)
			case 1:
				return pcommon.NewValueDouble(rnd.Float64() * 1e-5)
			default:
				return pcommon.NewValueDouble(rnd.Float64())
			}
		case n == 4:
			return pcommon.NewValueBool(rnd.Intn(2) == 0)
		case n == 5:
			v := pcommon.NewValueBytes()
			v.Bytes().FromRaw(make([]byte, rnd.Intn(10)))
			return v
		default:
			return pcommon.NewValueStr(strs[rnd.Intn(len(strs))])
		}
	}
	const budget = 1 << 20
	for range 2000 {
		v := build(0)
		if v.Type() != pcommon.ValueTypeMap && v.Type() != pcommon.ValueTypeSlice {
			continue // chainBody only estimates structured bodies
		}
		rem := budget
		renderedSizeOver(v, &rem, 0)
		charged := budget - rem
		if got := len(v.AsString()); charged < got {
			t.Fatalf("charged %d, AsString renders %d for %s", charged, got, v.AsString())
		}
	}
}

// The random tree's bools, ints and bytes over-charge enough to hide a
// per-entry shortfall elsewhere. A body of only the widest-rendering scalar, a
// negative float64 in [1e-6, 1e-5), accumulates it.
func TestScalarChargeCoversTheWidestRenderedNumber(t *testing.T) {
	const entries = 30000
	m := pcommon.NewValueMap()
	for i := range entries {
		m.Map().PutDouble(fmt.Sprintf("k%05d", i), -1.2345678901234567e-6)
	}
	const budget = 1 << 30
	rem := budget
	renderedSizeOver(m, &rem, 0)
	charged := budget - rem
	if got := len(m.AsString()); charged < got {
		t.Fatalf("charged %d, AsString renders %d: the scalar arm under-charges by %d over %d entries",
			charged, got, got-charged, entries)
	}
}

// chainBody must refuse a body whose rendering exceeds the bound, in either
// position.
func TestHostileBodyRenderingIsRefusedByTheBound(t *testing.T) {
	const fill = maxChainBodyBytes - 4096 // a body the estimate would pass at 1x
	for name, tc := range map[string]struct{ key, val string }{
		"invalid UTF-8 value": {"k", strings.Repeat("\xff", fill)},
		"NUL key":             {strings.Repeat("\x00", fill), "v"},
		"quoted key":          {strings.Repeat(`"`, fill), "v"},
		"U+2028 value":        {"k", strings.Repeat(" ", fill/3)},
	} {
		lr := plog.NewLogRecord()
		lr.Body().SetEmptyMap().PutStr(tc.key, tc.val)
		body, ok := chainBody(lr)
		if ok {
			t.Errorf("%s: chainBody admitted a body rendering to %d bytes, %.2fx the %d bound",
				name, len(body), float64(len(body))/float64(maxChainBodyBytes), maxChainBodyBytes)
		}
	}
}

// Over-charging
// , \r and \t would refuse ordinary multi-line bodies well below the bound.
func TestOrdinaryStructuredBodyStillPassesTheBound(t *testing.T) {
	lr := plog.NewLogRecord()
	m := lr.Body().SetEmptyMap()
	m.PutStr("msg", strings.Repeat("a line of log text\n", 20000)) // ~380 KiB, mostly newlines
	m.PutStr("level", "error")
	m.PutInt("code", 500)
	body, ok := chainBody(lr)
	if !ok {
		t.Fatalf("an ordinary %d-byte multi-line body was refused", m.Len())
	}
	if !strings.Contains(body, `"level":"error"`) {
		t.Errorf("body = %.80q...", body)
	}
}
