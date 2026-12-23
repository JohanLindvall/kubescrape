// SPDX-License-Identifier: MIT

package otlpsplit

// Part-count bounds for the big-resource split:
//
// 1. a chunk carries across scope boundaries, so many small scopes (an SDK's
//    one per instrumentation library) do not each cost a part;
// 2. the per-chunk fixed cost counts the current scope only: counting every
//    scope could exceed the cap and make each leaf its own part.
//
// The cap and no-leaf-lost checks run alongside, so parts cannot be saved with
// over-cap chunks.

import (
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// idealParts is the payload's bytes over the cap. The tests allow slack over
// it: the order matters, not an exact packing.
func idealParts(size, maxBytes int) int { return (size + maxBytes - 1) / maxBytes }

func TestSplitLogsCarriesChunksAcrossScopes(t *testing.T) {
	const (
		scopes     = 64
		perScope   = 8
		bodyBytes  = 4000
		maxBytes   = 512 << 10
		slackParts = 2 // over the byte-ideal
	)
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "svc")
	for s := range scopes {
		sl := rl.ScopeLogs().AppendEmpty()
		sl.Scope().SetName(fmt.Sprintf("io.opentelemetry.instrumentation.lib-%d", s))
		for range perScope {
			sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("x", bodyBytes))
		}
	}
	size := logMarshaler.LogsSize(ld)
	if size <= maxBytes {
		t.Fatalf("test payload (%d bytes) does not exceed the cap", size)
	}
	parts := Logs(ld, maxBytes)
	want := idealParts(size, maxBytes) + slackParts
	if len(parts) > want {
		t.Errorf("%d parts for %d bytes at a %d cap (%d scopes); want <= %d — a scope boundary must not be a part boundary",
			len(parts), size, maxBytes, scopes, want)
	}
	records := 0
	for i, p := range parts {
		if got := logMarshaler.LogsSize(p); got > maxBytes {
			t.Errorf("part %d is %d bytes, over the %d cap", i, got, maxBytes)
		}
		records += p.LogRecordCount()
	}
	if want := scopes * perScope; records != want {
		t.Errorf("parts carry %d records, input had %d", records, want)
	}
}

func TestSplitTracesCarriesChunksAcrossScopes(t *testing.T) {
	const (
		scopes    = 48
		perScope  = 8
		padBytes  = 4000
		maxBytes  = 512 << 10
		slackPart = 2
	)
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "svc")
	for s := range scopes {
		ss := rs.ScopeSpans().AppendEmpty()
		ss.Scope().SetName(fmt.Sprintf("lib-%d", s))
		for range perScope {
			sp := ss.Spans().AppendEmpty()
			sp.SetName("span")
			sp.Attributes().PutStr("pad", strings.Repeat("x", padBytes))
		}
	}
	size := traceMarshaler.TracesSize(td)
	if size <= maxBytes {
		t.Fatalf("test payload (%d bytes) does not exceed the cap", size)
	}
	parts := Traces(td, maxBytes)
	if want := idealParts(size, maxBytes) + slackPart; len(parts) > want {
		t.Errorf("%d parts for %d bytes at a %d cap (%d scopes); want <= %d",
			len(parts), size, maxBytes, scopes, want)
	}
	spans := 0
	for i, p := range parts {
		if got := traceMarshaler.TracesSize(p); got > maxBytes {
			t.Errorf("part %d is %d bytes, over the %d cap", i, got, maxBytes)
		}
		spans += p.SpanCount()
	}
	if want := scopes * perScope; spans != want {
		t.Errorf("parts carry %d spans, input had %d", spans, want)
	}
}

func TestSplitMetricsCarriesChunksAcrossScopes(t *testing.T) {
	const (
		scopes    = 48
		perScope  = 8
		padBytes  = 4000
		maxBytes  = 512 << 10
		slackPart = 2
	)
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "svc")
	for s := range scopes {
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(fmt.Sprintf("lib-%d", s))
		for range perScope {
			m := sm.Metrics().AppendEmpty()
			m.SetName("m")
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetDoubleValue(1)
			dp.Attributes().PutStr("pad", strings.Repeat("x", padBytes))
		}
	}
	size := metricMarshaler.MetricsSize(md)
	if size <= maxBytes {
		t.Fatalf("test payload (%d bytes) does not exceed the cap", size)
	}
	parts := Metrics(md, maxBytes)
	if want := idealParts(size, maxBytes) + slackPart; len(parts) > want {
		t.Errorf("%d parts for %d bytes at a %d cap (%d scopes); want <= %d",
			len(parts), size, maxBytes, scopes, want)
	}
	points := 0
	for i, p := range parts {
		if got := metricMarshaler.MetricsSize(p); got > maxBytes {
			t.Errorf("part %d is %d bytes, over the %d cap", i, got, maxBytes)
		}
		points += p.DataPointCount()
	}
	if want := scopes * perScope; points != want {
		t.Errorf("parts carry %d data points, input had %d", points, want)
	}
}

// buildFatScopeLogs is what a `logAttributes` rule with `target: scope` on a
// long field produces: many scopes, each with a large attribute, and ordinary
// records.
func buildFatScopeLogs(scopes, perScope, scopeAttrBytes, bodyBytes int) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "svc")
	for s := range scopes {
		sl := rl.ScopeLogs().AppendEmpty()
		sl.Scope().SetName(fmt.Sprintf("scope-%d", s))
		sl.Scope().Attributes().PutStr("scope.pad", strings.Repeat("s", scopeAttrBytes))
		for range perScope {
			sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("x", bodyBytes))
		}
	}
	return ld
}

func TestSplitLogsBaseCountsOnlyTheCurrentScope(t *testing.T) {
	const (
		scopes   = 400
		perScope = 5
		maxBytes = 64 << 10
	)
	ld := buildFatScopeLogs(scopes, perScope, 1000, 64)
	size := logMarshaler.LogsSize(ld)
	if size <= maxBytes {
		t.Fatalf("test payload (%d bytes) does not exceed the cap", size)
	}
	parts := Logs(ld, maxBytes)
	if want := idealParts(size, maxBytes) + 2; len(parts) > want {
		t.Errorf("%d parts for %d bytes at a %d cap; want <= %d (a chunk must be charged for the scope it holds, not for every scope of the resource)",
			len(parts), size, maxBytes, want)
	}
	records := 0
	for i, p := range parts {
		if got := logMarshaler.LogsSize(p); got > maxBytes {
			t.Errorf("part %d is %d bytes, over the %d cap", i, got, maxBytes)
		}
		records += p.LogRecordCount()
	}
	if want := scopes * perScope; records != want {
		t.Errorf("parts carry %d records, input had %d", records, want)
	}
}
