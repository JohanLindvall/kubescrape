// SPDX-License-Identifier: MIT

package cumagg_test

import (
	"context"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/spanmetrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// Both config surfaces must refuse a negative staleAfter. Clamped to zero it
// would disable eviction and turn the cardinality cap into a one-way latch. The
// test sits outside both packages because their agreement is the property.
func TestNegativeStaleAfterRejectedByBothConfigSurfaces(t *testing.T) {
	for _, value := range []string{"-15m", "-1s", "-1ns"} {
		t.Run(value, func(t *testing.T) {
			sgErr := (&servicegraph.Config{StaleAfter: value}).Validate()
			smErr := spanmetrics.Config{StaleAfter: value}.Validate()
			if sgErr == nil {
				t.Errorf("serviceGraph.staleAfter accepted %q", value)
			}
			if smErr == nil {
				t.Errorf("traceMetrics.staleAfter accepted %q (the clamp is back: a negative "+
					"value disables eviction and the cardinality cap becomes a one-way latch)", value)
			}
			if sgErr == nil || smErr == nil {
				return
			}
			// Same shape of message, each naming its OWN config path.
			for _, c := range []struct {
				name, field string
				err         error
			}{
				{"serviceGraph", "serviceGraph.staleAfter", sgErr},
				{"traceMetrics", "traceMetrics.staleAfter", smErr},
			} {
				for _, want := range []string{c.field, value, "negative", `"0"`} {
					if !strings.Contains(c.err.Error(), want) {
						t.Errorf("%s error %q does not name %q", c.name, c.err, want)
					}
				}
			}
		})
	}
}

// An empty dimension name would render an attribute with an empty KEY on every
// point. Both surfaces must drop it and report it through DimensionWarnings,
// which -check-config prints.
func TestEmptyDimensionIsDroppedAndReportedByBothSurfaces(t *testing.T) {
	dims := []string{"http.route", ""}
	sg := (&servicegraph.Config{Dimensions: dims}).DimensionWarnings()
	sm := spanmetrics.Config{Dimensions: dims}.DimensionWarnings()
	for _, c := range []struct {
		name, field string
		warns       []string
	}{
		{"serviceGraph", `serviceGraph.dimensions[1] ""`, sg},
		{"traceMetrics", `traceMetrics.dimensions[1] ""`, sm},
	} {
		if len(c.warns) != 1 || !strings.Contains(c.warns[0], c.field) || !strings.Contains(c.warns[0], "empty") {
			t.Errorf("%s: warnings = %q, want one naming %s as empty", c.name, c.warns, c.field)
		}
	}

	// And the empty name never reaches a rendered point.
	g := spanmetrics.New(spanmetrics.Config{Dimensions: dims})
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetName("GET /")
	g.Consume(td)
	exp := &captureMetrics{}
	if err := g.Export(context.Background(), exp, pcommon.NewResource()); err != nil {
		t.Fatal(err)
	}
	if exp.md.ResourceMetrics().Len() == 0 {
		t.Fatal("nothing exported")
	}
	ms := exp.md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := 0; i < ms.Len(); i++ {
		m := ms.At(i)
		var attrs pcommon.Map
		switch m.Type() {
		case pmetric.MetricTypeSum:
			attrs = m.Sum().DataPoints().At(0).Attributes()
		case pmetric.MetricTypeHistogram:
			attrs = m.Histogram().DataPoints().At(0).Attributes()
		default:
			continue
		}
		if _, ok := attrs.Get(""); ok {
			t.Errorf("%s carries an attribute with an empty key: %v", m.Name(), attrs.AsRaw())
		}
	}
}

// The same list yields the same verdicts on both surfaces, entry for entry,
// differing only in the section named (neither list here meets a built-in).
func TestDimensionRulesAgreeAcrossBothSurfaces(t *testing.T) {
	dims := []string{"", "x", "x"}
	sg := (&servicegraph.Config{Dimensions: dims}).DimensionWarnings()
	sm := spanmetrics.Config{Dimensions: dims}.DimensionWarnings()
	if len(sg) != 2 || len(sm) != 2 {
		t.Fatalf("want the empty entry and the repeat reported on both surfaces, got serviceGraph %q and traceMetrics %q", sg, sm)
	}
	for i := range sg {
		if a, b := strings.TrimPrefix(sg[i], "serviceGraph."), strings.TrimPrefix(sm[i], "traceMetrics."); a != b {
			t.Errorf("the surfaces disagree on entry %d:\n  serviceGraph: %s\n  traceMetrics: %s", i, sg[i], sm[i])
		}
	}
}

// captureMetrics keeps the last exported payload.
type captureMetrics struct{ md pmetric.Metrics }

func (c *captureMetrics) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.md = pmetric.NewMetrics()
	md.CopyTo(c.md)
	return nil
}

// Valid values, "0 disables it" included, also read identically on both surfaces.
func TestStaleAfterSpellingsAgree(t *testing.T) {
	for _, value := range []string{"", "0", "0s", "5m", "15m"} {
		if err := (&servicegraph.Config{StaleAfter: value}).Validate(); err != nil {
			t.Errorf("serviceGraph.staleAfter %q rejected: %v", value, err)
		}
		if err := (spanmetrics.Config{StaleAfter: value}).Validate(); err != nil {
			t.Errorf("traceMetrics.staleAfter %q rejected: %v", value, err)
		}
	}
	for _, value := range []string{"fifteen minutes", "15", "m15"} {
		if err := (&servicegraph.Config{StaleAfter: value}).Validate(); err == nil {
			t.Errorf("serviceGraph.staleAfter accepted the unparseable %q", value)
		}
		if err := (spanmetrics.Config{StaleAfter: value}).Validate(); err == nil {
			t.Errorf("traceMetrics.staleAfter accepted the unparseable %q", value)
		}
	}
}

// captureExporter keeps the last payload a Store.Export sent.
type captureExporter struct{ md pmetric.Metrics }

func (c *captureExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.md = md
	return nil
}

// Both trace-tier families must carry a scope VERSION as well as a name: queries
// group by otel_scope_version, and METRICS.md promises it on every payload.
func TestBothTraceTierFamiliesCarryAScopeVersion(t *testing.T) {
	sg := servicegraph.NewRegistry(servicegraph.Config{}, nil)
	sg.Record(servicegraph.Edge{
		ClientService: "frontend", ServerService: "checkout",
		ClientSeconds: 0.15, ServerSeconds: 0.05,
		HaveClient: true, HaveServer: true,
	})

	sm := spanmetrics.New(spanmetrics.Config{})
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "frontend")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("GET /x")
	span.SetKind(ptrace.SpanKindServer)
	sm.Consume(td)

	for _, c := range []struct {
		what   string
		export func(context.Context, cumagg.Exporter, pcommon.Resource) error
	}{
		{"servicegraph", sg.Export},
		{"spanmetrics", sm.Export},
	} {
		exp := &captureExporter{}
		if err := c.export(context.Background(), exp, pcommon.NewResource()); err != nil {
			t.Fatalf("%s export: %v", c.what, err)
		}
		if exp.md.ResourceMetrics().Len() == 0 {
			t.Fatalf("%s exported nothing; the test cannot see the scope", c.what)
		}
		scope := exp.md.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope()
		if scope.Name() == "" {
			t.Errorf("%s scope has no name", c.what)
		}
		if scope.Version() != obs.ScopeVersion {
			t.Errorf("%s scope version = %q, want the build version %q — a versionless scope "+
				"drops this family out of every otel_scope_version query",
				c.what, scope.Version(), obs.ScopeVersion)
		}
	}
}
