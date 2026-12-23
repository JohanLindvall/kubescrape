// SPDX-License-Identifier: MIT

package logenrich

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// Apply runs once per exported log record. The lines cover the three enrich formats (json,
// logfmt, pattern) and a plain line with no format.

const (
	jsonLine = `{"level":"info","ts":"2026-07-24T10:00:00.123456Z","msg":"handled request",` +
		`"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331",` +
		`"path":"/api/v1/orders","status":200,"duration_ms":42.5}`
	logfmtLine = `level=info ts=2026-07-24T10:00:00.123456Z msg="handled request" ` +
		`trace_id=0af7651916cd43dd8448eb211c80319c span_id=b7ad6b7169203331 ` +
		`path=/api/v1/orders status=200 duration_ms=42.5`
	patternLine = `2026-07-24T10:00:00.123Z ERROR [My.App.Worker] handled request failed: ` +
		`System.InvalidOperationException: the operation is not valid`
	plainLine = `handled request path=/api/v1/orders in 42.5ms and returned the expected body`
)

func benchApply(b *testing.B, line string) {
	b.Helper()
	// One record, cleared per iteration: a fresh one would measure pdata's allocator.
	lr := plog.NewLogs().ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	b.ReportAllocs()
	for b.Loop() {
		lr.Attributes().Clear()
		Apply(lr, line)
	}
}

func BenchmarkApplyJSON(b *testing.B)    { benchApply(b, jsonLine) }
func BenchmarkApplyLogfmt(b *testing.B)  { benchApply(b, logfmtLine) }
func BenchmarkApplyPattern(b *testing.B) { benchApply(b, patternLine) }
func BenchmarkApplyPlain(b *testing.B)   { benchApply(b, plainLine) }

// The attribute map is reused so that only Apply's own allocations count; the tailer's
// TestIngestFlushAllocationBudget covers the rest.
func TestApplyAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds bookkeeping allocations")
	}
	for _, tc := range []struct {
		name string
		line string
		want float64
	}{
		{"json", jsonLine, 0},
		{"logfmt", logfmtLine, 0},
		{"pattern", patternLine, 0},
		{"plain", plainLine, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lr := plog.NewLogs().ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			got := testing.AllocsPerRun(200, func() {
				lr.Attributes().Clear()
				Apply(lr, tc.line)
			})
			if got > tc.want {
				t.Fatalf("Apply allocated %.0f per record, budget %.0f", got, tc.want)
			}
		})
	}
}
