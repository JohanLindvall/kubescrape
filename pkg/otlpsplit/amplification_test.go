// SPDX-License-Identifier: MIT

package otlpsplit

import (
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// One push from an unauthenticated sender whose framing is just under the cap,
// with very many tiny records, must not become a part per record that each
// re-carries that framing.
//
// These shapes abandon the split at its first decision (splitPaysOff), so the
// resource ships as one part of the input's size. A split that runs part of
// the way, or never abandons, is held to the larger constant minChunkRoomDiv
// derives, pinned in amplification_bound_test.go.

// shippedWhole asserts one part of exactly the input's size: no framing
// re-copied.
func shippedWhole(t *testing.T, parts, total, in int) {
	t.Helper()
	if parts != 1 || total != in {
		t.Fatalf("%d parts totalling %d bytes for a %d-byte input (%.2fx); an abandon at the first decision ships the input as ONE part of the same size",
			parts, total, in, float64(total)/float64(in))
	}
}

// nearCapAttr is a value that, once framed, leaves less than one chunk's worth
// of room under the cap.
func nearCapAttr(maxBytes int) string { return strings.Repeat("a", maxBytes-2048) }

func totalLogBytes(parts []plog.Logs) int {
	var m plog.ProtoMarshaler
	total := 0
	for _, p := range parts {
		total += m.LogsSize(p)
	}
	return total
}

func TestNearCapResourceFramingDoesNotAmplifyLogs(t *testing.T) {
	const maxBytes = 1 << 20
	const records = 20000

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("sender.chosen", nearCapAttr(maxBytes))
	sl := rl.ScopeLogs().AppendEmpty()
	for range records {
		sl.LogRecords().AppendEmpty()
	}

	var m plog.ProtoMarshaler
	in := m.LogsSize(ld)
	parts, rep := LogsWithReport(ld, maxBytes)

	shippedWhole(t, len(parts), totalLogBytes(parts), in)
	if rep.Abandoned != 1 {
		t.Fatalf("abandoned split not reported: %+v (parts=%d)", rep, len(parts))
	}
	// Nothing is lost here: the part ships whole, and the collector's rejection
	// is what the report warns about.
	got := 0
	for _, p := range parts {
		for i := 0; i < p.ResourceLogs().Len(); i++ {
			for j := 0; j < p.ResourceLogs().At(i).ScopeLogs().Len(); j++ {
				got += p.ResourceLogs().At(i).ScopeLogs().At(j).LogRecords().Len()
			}
		}
	}
	if got != records {
		t.Fatalf("records lost or duplicated: got %d want %d", got, records)
	}
}

// The scope is re-copied per chunk like the resource, so a near-cap scope name
// has the same effect.
func TestNearCapScopeFramingDoesNotAmplifyLogs(t *testing.T) {
	const maxBytes = 1 << 20
	const records = 20000

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("k8s.namespace.name", "team-a")
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().Attributes().PutStr("sender.chosen", nearCapAttr(maxBytes))
	for range records {
		sl.LogRecords().AppendEmpty()
	}

	var m plog.ProtoMarshaler
	in := m.LogsSize(ld)
	parts, rep := LogsWithReport(ld, maxBytes)
	shippedWhole(t, len(parts), totalLogBytes(parts), in)
	if rep.Abandoned != 1 {
		t.Fatalf("abandoned split not reported: %+v (parts=%d)", rep, len(parts))
	}
}

func TestNearCapResourceFramingDoesNotAmplifyTraces(t *testing.T) {
	const maxBytes = 1 << 20
	const spans = 20000

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("sender.chosen", nearCapAttr(maxBytes))
	ss := rs.ScopeSpans().AppendEmpty()
	for range spans {
		ss.Spans().AppendEmpty()
	}

	var m ptrace.ProtoMarshaler
	in := m.TracesSize(td)
	parts, rep := TracesWithReport(td, maxBytes)
	total := 0
	for _, p := range parts {
		total += m.TracesSize(p)
	}
	shippedWhole(t, len(parts), total, in)
	if rep.Abandoned != 1 {
		t.Fatalf("abandoned split not reported: %+v (parts=%d)", rep, len(parts))
	}
}

func TestNearCapResourceFramingDoesNotAmplifyMetrics(t *testing.T) {
	const maxBytes = 1 << 20
	const points = 20000

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("sender.chosen", nearCapAttr(maxBytes))
	sm := rm.ScopeMetrics().AppendEmpty()
	g := sm.Metrics().AppendEmpty()
	g.SetName("q")
	dps := g.SetEmptyGauge().DataPoints()
	for i := range points {
		dps.AppendEmpty().SetIntValue(int64(i))
	}

	var m pmetric.ProtoMarshaler
	in := m.MetricsSize(md)
	parts, rep := MetricsWithReport(md, maxBytes)
	total := 0
	for _, p := range parts {
		total += m.MetricsSize(p)
	}
	shippedWhole(t, len(parts), total, in)
	if rep.Abandoned == 0 {
		t.Fatalf("abandoned split not reported: %+v (parts=%d)", rep, len(parts))
	}
}

// The data-point splitter re-copies the metric shell per chunk, and a sender
// chooses the description, so a small resource with a large descriptor has the
// same effect.
func TestNearCapMetricShellDoesNotAmplify(t *testing.T) {
	const maxBytes = 1 << 20
	const points = 20000

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("k8s.namespace.name", "team-a")
	sm := rm.ScopeMetrics().AppendEmpty()
	g := sm.Metrics().AppendEmpty()
	g.SetName("q")
	g.SetDescription(nearCapAttr(maxBytes))
	dps := g.SetEmptyGauge().DataPoints()
	for i := range points {
		dps.AppendEmpty().SetIntValue(int64(i))
	}

	var m pmetric.ProtoMarshaler
	in := m.MetricsSize(md)
	parts, rep := MetricsWithReport(md, maxBytes)
	total := 0
	for _, p := range parts {
		total += m.MetricsSize(p)
	}
	shippedWhole(t, len(parts), total, in)
	if rep.Abandoned == 0 {
		t.Fatalf("abandoned split not reported: %+v (parts=%d)", rep, len(parts))
	}
	got := 0
	for _, p := range parts {
		got += p.DataPointCount()
	}
	if got != points {
		t.Fatalf("data points lost or duplicated: got %d want %d", got, points)
	}
}

// Framing comfortably under the cap must still split: honest producers'
// resource attributes are Kubernetes metadata, and they must not reach the
// abandon guard.
func TestOrdinaryFramingStillSplitsCleanly(t *testing.T) {
	const maxBytes = 1 << 20

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	// A generous but realistic resource: ~16 KiB of annotations against a 1 MiB
	// cap.
	rl.Resource().Attributes().PutStr("k8s.pod.annotation.config", strings.Repeat("y", 16<<10))
	sl := rl.ScopeLogs().AppendEmpty()
	for range 4000 {
		sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("z", 2000))
	}

	var m plog.ProtoMarshaler
	parts, rep := LogsWithReport(ld, maxBytes)
	if rep.Abandoned != 0 || rep.Oversize != 0 {
		t.Fatalf("guard fired on an ordinary payload: %+v", rep)
	}
	if len(parts) < 2 {
		t.Fatalf("expected a real split, got %d parts", len(parts))
	}
	for i, p := range parts {
		if sz := m.LogsSize(p); sz > maxBytes {
			t.Fatalf("part %d = %d bytes, over the %d cap", i, sz, maxBytes)
		}
	}
}
