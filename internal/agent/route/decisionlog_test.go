// SPDX-License-Identifier: MIT

package route

// The Debug line must answer why a tenant's logs did not take a route: a route
// that matched nothing and one that was never consulted must not look the same.

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// debugRouter builds a router whose Debug output the test can read.
func debugRouter(def Exporter, dests []Destination) (*Router, func() string) {
	var buf bytes.Buffer
	r := New(def, dests)
	r.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return r, buf.String
}

// The line names the attribute read, the glob that matched, each group's
// destination and why a resource fell to the default: a missing
// k8s.namespace.name needs a script marker, a namespace that matches nothing
// needs another glob.
func TestRoutingDecisionIsExplainedAtDebug(t *testing.T) {
	r, dump := debugRouter(&capDest{}, []Destination{
		{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}},
		{Name: "tenant-b", Namespaces: []string{"team-b"}, Exporter: &capDest{}},
	})
	ld := nsLogs("team-a-one", "kube-system", "team-b")
	// No namespace attribute at all, like self-metrics and node resources.
	rl := ld.ResourceLogs().AppendEmpty()
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("no namespace")

	if err := r.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	out := dump()
	for _, want := range []string{
		"signal=logs",
		"resources=4",
		"attr=k8s.namespace.name",
		"routed=2",
		"defaulted=2",
		`byRoute="tenant-a=1,tenant-b=1"`,
		"namespaceGlob=2",
		"noGlobMatched=1",
		"noNamespaceAttribute=1",
		"team-a-one:tenant-a[namespaceGlob=team-a-*]",
		"kube-system:default[noGlobMatched]",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the routing decision line does not carry %q:\n%s", want, out)
		}
	}
	// slog writes level= itself; a second pair of that name destroys the
	// record's severity for a logfmt reader.
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		if n := strings.Count(line, " level="); n != 1 {
			t.Errorf("line has %d ` level=` pairs, want exactly 1 (slog's own): %q", n, line)
		}
	}
}

// The line must say that no split happened, or a missing part reads like a
// group delivered empty.
func TestAllDefaultExportSaysWhyAtDebug(t *testing.T) {
	r, dump := debugRouter(&capDest{}, []Destination{
		{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}},
	})
	if err := r.ExportLogs(context.Background(), nsLogs("prod", "prod")); err != nil {
		t.Fatal(err)
	}
	out := dump()
	for _, want := range []string{"no split", "signal=logs", "routed=0", "defaulted=2", "noGlobMatched=2", `byRoute="tenant-a=0"`} {
		if !strings.Contains(out, want) {
			t.Errorf("the all-default line does not carry %q:\n%s", want, out)
		}
	}
}

// Without the signal the line cannot be matched to the producer that emitted
// the payload.
func TestEverySignalNamesItselfInTheDecisionLine(t *testing.T) {
	for _, tc := range []struct {
		signal string
		export func(*Router) error
	}{
		{"logs", func(r *Router) error { return r.ExportLogs(context.Background(), nsLogs("team-a-one")) }},
		{"metrics", func(r *Router) error { return r.ExportMetrics(context.Background(), nsMetrics("team-a-one")) }},
		{"traces", func(r *Router) error { return r.ExportTraces(context.Background(), nsTraces("team-a-one")) }},
	} {
		r, dump := debugRouter(&capDest{}, []Destination{
			{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}},
		})
		if err := tc.export(r); err != nil {
			t.Fatalf("%s: %v", tc.signal, err)
		}
		if out := dump(); !strings.Contains(out, "signal="+tc.signal) {
			t.Errorf("%s export did not name its signal:\n%s", tc.signal, out)
		}
	}
}

// The narration scans the globs while the split asks the memo, so this pins
// that narrating never changes where a resource goes. match runs twice to
// compare the memo's answer as well as the scan's.
func TestNarratedDecisionIsTheRoutingDecision(t *testing.T) {
	type resource struct {
		name   string
		attrs  func(pcommon.Map)
		reason string // the branch decide must name on the routed Router
	}
	resources := []resource{
		{"marker naming a route beats the namespace", func(m pcommon.Map) {
			m.PutStr(ScriptMarker, "tenant-b")
			m.PutStr(namespaceAttr, "team-a-one")
		}, "scriptMarker"},
		{"marker naming no route", func(m pcommon.Map) { m.PutStr(ScriptMarker, "nope") }, "scriptMarkerNamesNoRoute"},
		{"non-string marker", func(m pcommon.Map) { m.PutInt(ScriptMarker, 7) }, "scriptMarkerNamesNoRoute"},
		{"no namespace attribute", func(pcommon.Map) {}, "noNamespaceAttribute"},
		{"glob hit", func(m pcommon.Map) { m.PutStr(namespaceAttr, "team-a-one") }, "namespaceGlob"},
		{"exact hit on the second route", func(m pcommon.Map) { m.PutStr(namespaceAttr, "team-b") }, "namespaceGlob"},
		{"glob hit past a malformed glob", func(m pcommon.Map) { m.PutStr(namespaceAttr, "team-c") }, "namespaceGlob"},
		{"glob miss", func(m pcommon.Map) { m.PutStr(namespaceAttr, "kube-system") }, "noGlobMatched"},
		{"non-string namespace", func(m pcommon.Map) { m.PutInt(namespaceAttr, 5) }, "noGlobMatched"},
	}
	routers := map[string]*Router{
		"routed": New(&capDest{}, []Destination{
			{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}},
			{Name: "tenant-b", Namespaces: []string{"team-b"}, Exporter: &capDest{}},
			{Name: "tenant-c", Namespaces: []string{"[", "team-c"}, Exporter: &capDest{}},
		}),
		"destination-less": New(&capDest{}, nil),
	}
	before := obs.RouteUnknown.Value()
	for rname, r := range routers {
		for _, tc := range resources {
			res := pcommon.NewResource()
			tc.attrs(res.Attributes())
			v := r.decide(res.Attributes(), true)
			for pass := range 2 { // the scan, then the memo
				if want, _ := r.match(res, false); v.idx != want {
					t.Errorf("%s router, %s (pass %d): the narrated decision says destination %d, match() routes to %d",
						rname, tc.name, pass, v.idx, want)
				}
			}
			if rname == "routed" && v.reason != tc.reason {
				t.Errorf("%s router, %s: the narrated decision names branch %q, want %q", rname, tc.name, v.reason, tc.reason)
			}
		}
	}
	if got := obs.RouteUnknown.Value() - before; got != 0 {
		t.Errorf("explaining a routing decision moved kubescrape_routed_unknown_total by %v; the narration must move no counter", got)
	}
}

// The routed, defaulted and byRoute counts must be the destinations split used,
// not the narration's own derivation. The answers here disagree with it, so a
// line counting its own shows the wrong numbers.
func TestDecisionLineCountsWhatSplitDecided(t *testing.T) {
	dests := []Destination{{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}}}
	ld := nsLogs("team-a-one", "kube-system") // decided: tenant-a, then default
	res := func(i int) pcommon.Resource { return ld.ResourceLogs().At(i).Resource() }

	for _, tc := range []struct {
		name   string
		groups []int
		whole  int
		want   []string
	}{
		{"split", []int{-1, -1}, -1, []string{"routed=0", "defaulted=2", `byRoute="tenant-a=0"`, "routing split this export"}},
		{"fast path to one route", nil, 0, []string{"routed=2", "defaulted=0", `byRoute="tenant-a=2"`, "route=tenant-a"}},
		{"fast path to the default chain", nil, -1, []string{"routed=0", "defaulted=2", `byRoute="tenant-a=0"`, "default chain (no split)"}},
	} {
		r, dump := debugRouter(&capDest{}, dests)
		r.explainExport("logs", 2, res, tc.groups, tc.whole)
		out := dump()
		for _, want := range tc.want {
			if !strings.Contains(out, want) {
				t.Errorf("%s: the decision line does not carry %q — it is counting something other than split's answer:\n%s", tc.name, want, out)
			}
		}
		// The reasons stay the narration's: they name the branch, not the
		// count.
		if !strings.Contains(out, "namespaceGlob=1") || !strings.Contains(out, "noGlobMatched=1") {
			t.Errorf("%s: the reasons histogram lost the decided branches:\n%s", tc.name, out)
		}
	}
}

// slog evaluates arguments eagerly, so the narration must be built only when
// Debug is on. TestAllDefaultExportIsAllocationFree covers the fast path; the
// split path allocates anyway, so only a budget can show it.
func TestTheDecisionLineIsNotBuiltBelowDebug(t *testing.T) {
	var buf bytes.Buffer
	r := New(&capDest{}, []Destination{{Name: "tenant-a", Namespaces: []string{"team-a-*"}, Exporter: &capDest{}}})
	r.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ld := nsLogs("team-a-one", "kube-system")
	if err := r.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Errorf("routing logged at Info:\n%s", buf.String())
	}
	if testrace.Enabled {
		return // the detector changes escape analysis and adds bookkeeping allocations
	}
	// splitInfoAllocs is what the split's copies cost, as measured. Do not
	// raise it because the narration started running at Info.
	const splitInfoAllocs = 24
	got := testing.AllocsPerRun(20, func() {
		if err := r.ExportLogs(context.Background(), ld); err != nil {
			t.Fatal(err)
		}
	})
	if got > splitInfoAllocs {
		t.Errorf("split export at Info = %.0f allocs, want <= %d: the Debug narration is being built for a record nothing renders", got, splitInfoAllocs)
	}
}

// nsMetrics/nsTraces are nsLogs' siblings for the other two signals.
func nsMetrics(namespaces ...string) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for _, ns := range namespaces {
		rm := md.ResourceMetrics().AppendEmpty()
		rm.Resource().Attributes().PutStr("k8s.namespace.name", ns)
		m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("m")
		m.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	}
	return md
}

func nsTraces(namespaces ...string) ptrace.Traces {
	td := ptrace.NewTraces()
	for _, ns := range namespaces {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("k8s.namespace.name", ns)
		rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("s")
	}
	return td
}
