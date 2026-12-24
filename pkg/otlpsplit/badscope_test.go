// SPDX-License-Identifier: MIT

package otlpsplit

import (
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// scopeSpec is one scope of a single-resource payload: the size of its own
// attributes, and its leaves.
type scopeSpec struct {
	attr, leaves, leafBytes int
}

// splitScopes builds one resource with the scopes in every signal, splits it,
// and hands each result to check.
func splitScopes(t *testing.T, resAttr int, scopes []scopeSpec, maxBytes int, check func(t *testing.T, in, wantLeaves int, sizes, leaves []int, rep Report)) {
	t.Helper()
	fill := func(name func(string), attrs pcommon.Map, i int) {
		name(fmt.Sprintf("scope-%d", i))
		attrs.PutStr("pad", strings.Repeat("a", scopes[i].attr))
	}
	resPad := strings.Repeat("r", resAttr)
	want := 0
	for _, sc := range scopes {
		want += sc.leaves
	}

	t.Run("logs", func(t *testing.T) {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("pad", resPad)
		for i, sc := range scopes {
			sl := rl.ScopeLogs().AppendEmpty()
			fill(sl.Scope().SetName, sl.Scope().Attributes(), i)
			for range sc.leaves {
				sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("b", sc.leafBytes))
			}
		}
		parts, rep := LogsWithReport(ld, maxBytes)
		var sizes, leaves []int
		for _, p := range parts {
			sizes = append(sizes, logMarshaler.LogsSize(p))
			leaves = append(leaves, p.LogRecordCount())
		}
		check(t, logMarshaler.LogsSize(ld), want, sizes, leaves, rep)
	})
	t.Run("metrics", func(t *testing.T) {
		md := pmetric.NewMetrics()
		rm := md.ResourceMetrics().AppendEmpty()
		rm.Resource().Attributes().PutStr("pad", resPad)
		for i, sc := range scopes {
			sm := rm.ScopeMetrics().AppendEmpty()
			fill(sm.Scope().SetName, sm.Scope().Attributes(), i)
			for range sc.leaves {
				m := sm.Metrics().AppendEmpty()
				m.SetName("m")
				m.SetEmptyGauge().DataPoints().AppendEmpty().Attributes().PutStr("pad", strings.Repeat("b", sc.leafBytes))
			}
		}
		parts, rep := MetricsWithReport(md, maxBytes)
		var sizes, leaves []int
		for _, p := range parts {
			sizes = append(sizes, metricMarshaler.MetricsSize(p))
			leaves = append(leaves, p.DataPointCount())
		}
		check(t, metricMarshaler.MetricsSize(md), want, sizes, leaves, rep)
	})
	t.Run("traces", func(t *testing.T) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("pad", resPad)
		for i, sc := range scopes {
			ss := rs.ScopeSpans().AppendEmpty()
			fill(ss.Scope().SetName, ss.Scope().Attributes(), i)
			for range sc.leaves {
				ss.Spans().AppendEmpty().SetName(strings.Repeat("b", sc.leafBytes))
			}
		}
		parts, rep := TracesWithReport(td, maxBytes)
		var sizes, leaves []int
		for _, p := range parts {
			sizes = append(sizes, traceMarshaler.TracesSize(p))
			leaves = append(leaves, p.SpanCount())
		}
		check(t, traceMarshaler.TracesSize(td), want, sizes, leaves, rep)
	})
}

// One scope whose framing leaves too little room to split must not take the
// scopes before and after it over the cap. Its own few leaves fit a part, so
// every leaf here is deliverable.
func TestOneOversizedScopeLeavesTheOthersDeliverable(t *testing.T) {
	scopes := []scopeSpec{
		{attr: 16, leaves: 1500, leafBytes: 1000},
		{attr: 2900 << 10, leaves: 10, leafBytes: 1000},
		{attr: 16, leaves: 2000, leafBytes: 1000},
	}
	splitScopes(t, 64, scopes, DefaultMaxBytes, func(t *testing.T, in, want int, sizes, leaves []int, rep Report) {
		delivered, total := 0, 0
		for i, sz := range sizes {
			total += sz
			if sz <= DefaultMaxBytes {
				delivered += leaves[i]
			}
		}
		if delivered != want {
			t.Errorf("%d of %d leaves are in parts within the cap (part sizes %v)", delivered, want, sizes)
		}
		if rep != (Report{}) {
			t.Errorf("report = %+v, want nothing over the cap", rep)
		}
		if total > nextFitBound*in {
			t.Errorf("parts total %d bytes for a %d-byte input, over the %dx bound", total, in, nextFitBound)
		}
	})
}

// A scope that no split can help costs only itself: its over-cap part is
// reported, and the other scopes stay within the cap.
func TestAnUndeliverableScopeCostsOnlyItself(t *testing.T) {
	scopes := []scopeSpec{
		{attr: 16, leaves: 100, leafBytes: 1000},
		{attr: 2 * boundCap, leaves: 7, leafBytes: 1000},
		{attr: 16, leaves: 100, leafBytes: 1000},
	}
	splitScopes(t, 64, scopes, boundCap, func(t *testing.T, _, want int, sizes, leaves []int, rep Report) {
		delivered := 0
		for i, sz := range sizes {
			if sz <= boundCap {
				delivered += leaves[i]
			}
		}
		if delivered != want-7 {
			t.Errorf("%d leaves are in parts within the cap, want %d (part sizes %v)", delivered, want-7, sizes)
		}
		if rep != (Report{Abandoned: 1}) {
			t.Errorf("report = %+v, want one abandoned part", rep)
		}
	})
}

// Every scope tips a resource near the threshold over it. A part per scope
// would copy the resource framing 400 times, so they must share one.
func TestManySmallScopesNearTheThresholdStayWithinBound(t *testing.T) {
	scopes := make([]scopeSpec, 400)
	for i := range scopes {
		scopes[i] = scopeSpec{attr: 512, leaves: 1, leafBytes: 16}
	}
	splitScopes(t, len(insideThreshold(boundCap)), scopes, boundCap, func(t *testing.T, in, want int, sizes, leaves []int, _ Report) {
		total, got := 0, 0
		for i, sz := range sizes {
			total += sz
			got += leaves[i]
		}
		if got != want {
			t.Errorf("%d of %d leaves shipped", got, want)
		}
		if total > nextFitBound*in {
			t.Errorf("%d parts total %d bytes for a %d-byte input (%.1fx), over the %dx bound",
				len(sizes), total, in, float64(total)/float64(in), nextFitBound)
		}
	})
}
