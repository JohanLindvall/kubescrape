// SPDX-License-Identifier: MIT

package cumagg

import (
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// The series key is rebuilt for every span and completed edge, so its encoding is
// worth measuring on its own. The shapes are the aggregators' real ones:
// spanmetrics keys (service, span name, kind, status); servicegraph keys (client,
// server, connection_type, virtual_node) plus a pair per configured dimension.
var (
	spanKeyParts  = []string{"checkout", "GET /api/v2/orders/{orderId}/shipments", "SPAN_KIND_SERVER", "STATUS_CODE_OK"}
	edgeKeyParts  = []string{"checkout", "orders", "database", "", "client_http.method", "GET", "server_db.system", "postgresql"}
	longKeyParts  = []string{"checkout", string(make([]byte, 200)), "SPAN_KIND_CLIENT", "STATUS_CODE_ERROR"}
	keyPartsCases = []struct {
		name  string
		parts []string
	}{{"span-metrics", spanKeyParts}, {"service-graph", edgeKeyParts}, {"long-value", longKeyParts}}
)

func BenchmarkAppendKeyPart(b *testing.B) {
	for _, tc := range keyPartsCases {
		b.Run(tc.name, func(b *testing.B) {
			var scratch [512]byte
			b.ReportAllocs()
			for b.Loop() {
				key := scratch[:0]
				for _, p := range tc.parts {
					key = AppendKeyPart(key, p)
				}
				sink = len(key)
			}
		})
	}
}

// The bound applied to a value on its way into a key and into a kept label.
var cutCases = []struct{ name, value string }{
	{"short", "GET /api/v2/orders/{orderId}/shipments"},
	{"at-bound", strings.Repeat("a", MaxLabelBytes)},
	{"over-ascii", strings.Repeat("a", 4*MaxLabelBytes)},
	{"over-mid-rune", strings.Repeat("a", MaxLabelBytes-1) + strings.Repeat("€", MaxLabelBytes)},
	{"over-invalid", strings.Repeat("\x80", 4*MaxLabelBytes)},
}

func BenchmarkAppendValueKeyPart(b *testing.B) {
	for _, tc := range cutCases {
		b.Run(tc.name, func(b *testing.B) {
			v := pcommon.NewValueStr(tc.value)
			var scratch [512]byte
			b.ReportAllocs()
			for b.Loop() {
				sink = len(AppendValueKeyPart(scratch[:0], v))
			}
		})
	}
}

func BenchmarkRetain(b *testing.B) {
	for _, tc := range cutCases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkStr = Retain(tc.value)
			}
		})
	}
}

var sink int

// The length prefix must keep the concatenation injective: ("a","bc") and
// ("ab","c") must not key the same. Nothing reads it back.
func TestKeyPartsAreInjective(t *testing.T) {
	seen := map[string][]string{}
	for _, parts := range [][]string{
		{"a", "bc"}, {"ab", "c"}, {"", "abc"}, {"abc", ""}, {"abc"},
		{"a", "b", "c"}, {"ab", ""}, {"", "ab"},
		// The length boundaries the encoding switches at.
		{strings127, "x"}, {strings128, "x"}, {strings129, "x"},
		{strings127 + "x"}, {strings128 + "x"},
	} {
		var buf []byte
		for _, p := range parts {
			buf = AppendKeyPart(buf, p)
		}
		k := string(buf)
		if prev, ok := seen[k]; ok {
			t.Errorf("%q and %q build the same key", prev, parts)
		}
		seen[k] = parts
	}
}

var (
	strings127 = strconv.Itoa(0) + string(make([]byte, 126))
	strings128 = strconv.Itoa(0) + string(make([]byte, 127))
	strings129 = strconv.Itoa(0) + string(make([]byte, 128))
)
