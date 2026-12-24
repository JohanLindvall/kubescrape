// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// textConvert is protoConvert's text-front twin, so one shape can be fed to both fronts and
// their verdicts compared.
func textConvert(t *testing.T, body string) map[string]pmetric.Metric {
	t.Helper()
	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets:  staticTargets{},
		Exporter: exp, StartTime: time.Now(),
	})
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	if _, err := s.parseAndExport(context.Background(), strings.NewReader(body), false, false, cb, pipelineTargets, "t"); err != nil {
		t.Fatal(err)
	}
	out := map[string]pmetric.Metric{}
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := range rms.Len() {
			ms := rms.At(i).ScopeMetrics().At(0).Metrics()
			for j := range ms.Len() {
				out[ms.At(j).Name()] = ms.At(j)
			}
		}
	}
	return out
}

// Both fronts must refuse a duplicate label name. labelValue takes the FIRST pair while
// pcommon.Map exports the LAST, so a drop rule would match a value the export does not
// carry, and a bucket row's own `le` would shadow the synthesized one.
func TestProtoRejectsDuplicateLabelNames(t *testing.T) {
	dup := &dto.MetricFamily{
		Name: new("dup_gauge"),
		Type: dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{
				{Name: new("a"), Value: new("keep")},
				{Name: new("a"), Value: new("drop_me")},
			},
			Gauge: &dto.Gauge{Value: new(1.0)},
		}},
	}
	good := &dto.MetricFamily{
		Name:   new("good_gauge"),
		Type:   dto.MetricType_GAUGE.Enum(),
		Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: new(3.0)}}},
	}
	got, malformed := protoConvert(t, dup, good)
	if _, ok := got["dup_gauge"]; ok {
		t.Error("a metric with a repeated label name was exported")
	}
	if _, ok := got["good_gauge"]; !ok {
		t.Errorf("the well-formed family was lost; got %v", slices.Sorted(maps.Keys(got)))
	}
	if malformed != 1 {
		t.Errorf("malformed = %d, want 1", malformed)
	}
	// The text front's verdict on the identical shape.
	if text := textConvert(t, "dup_gauge{a=\"keep\",a=\"drop_me\"} 1\ngood_gauge 3\n"); len(text) != 1 {
		t.Errorf("text front exported %v, want only good_gauge", slices.Sorted(maps.Keys(text)))
	}
}

// The split and cadvisor batchers create one ScopeMetrics per described object, so an
// uncharged scope field is thousands of uncounted bytes per scrape. The version is far
// shorter under `go test` than in a shipped build, so the assertion is made with a
// build-sized one.
func TestScopeVersionChargedToSizeEstimate(t *testing.T) {
	// obs.BuildVersion() is a raw 40-hex vcs.revision in shipped builds.
	defer func(old string) { obs.ScopeVersion = old }(obs.ScopeVersion)
	obs.ScopeVersion = strings.Repeat("a", 40)
	bt := newBatcher(func(r pcommon.Resource) {
		r.Attributes().PutStr("k8s.node.name", "node-1")
	}, time.Unix(1, 0), time.Unix(2, 0))
	// A point-less batch isolates the per-resource charge.
	est := bt.size()
	var m pmetric.ProtoMarshaler
	if enc := m.MetricsSize(bt.take()); est < enc {
		t.Fatalf("per-resource estimate %d < encoded %d: the split and cadvisor batchers charge this once per described object, so an under-charge is thousands of uncounted bytes per scrape", est, enc)
	}
}

// `le` and `quantile` are synthesized after protoLabels has run, where its duplicate scan
// cannot see a collision with the target's own label; accepting one collapses every bucket
// into a single bound with wrong counts.
func TestProtoRejectsSynthesizedLabelCollision(t *testing.T) {
	hist := &dto.MetricFamily{
		Name: new("rpc_seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{{Name: new("le"), Value: new("0.1")}},
			Histogram: &dto.Histogram{
				SampleCount: new(uint64(11)), SampleSum: new(1.5),
				Bucket: []*dto.Bucket{
					{UpperBound: new(1.0), CumulativeCount: new(uint64(5))},
					{UpperBound: new(2.0), CumulativeCount: new(uint64(9))},
					{UpperBound: new(math.Inf(1)), CumulativeCount: new(uint64(11))},
				},
			},
		}},
	}
	summ := &dto.MetricFamily{
		Name: new("rpc_summary"),
		Type: dto.MetricType_SUMMARY.Enum(),
		Metric: []*dto.Metric{{
			Label: []*dto.LabelPair{{Name: new("quantile"), Value: new("0.5")}},
			Summary: &dto.Summary{
				SampleCount: new(uint64(2)), SampleSum: new(1.0),
				Quantile: []*dto.Quantile{{Quantile: new(0.99), Value: new(0.4)}},
			},
		}},
	}
	got, malformed := protoConvert(t, hist, summ)
	if len(got) != 0 {
		t.Errorf("exported %v, want nothing", slices.Sorted(maps.Keys(got)))
	}
	if malformed != 2 {
		t.Errorf("malformed = %d, want 2 (one per rejected metric)", malformed)
	}
}

// Protobuf strings carry the same bytes as the text format, and a strict receiver
// refuses the whole export for one invalid string.
func TestProtoInvalidUTF8FollowsTheTextRules(t *testing.T) {
	gauge := func(name string, labels ...*dto.LabelPair) *dto.MetricFamily {
		return &dto.MetricFamily{
			Name: &name, Type: dto.MetricType_GAUGE.Enum(),
			Metric: []*dto.Metric{{Label: labels, Gauge: &dto.Gauge{Value: new(1.0)}}},
		}
	}
	described := gauge("described")
	described.Help, described.Unit = new("Caf\xe9"), new("\xb5s")
	mixed := gauge("mixed", &dto.LabelPair{Name: new("path"), Value: new("/caf\xe9")})
	mixed.Metric = append(mixed.Metric, gauge("", &dto.LabelPair{Name: new("path"), Value: new("/ok")}).Metric...)
	badFamily := gauge("caf\xe9")
	badFamily.Metric = append(badFamily.Metric, badFamily.Metric...)

	got, malformed := protoConvert(t,
		badFamily, // two metrics
		gauge("bad_label", &dto.LabelPair{Name: new("caf\xe9"), Value: new("v")}),
		mixed,
		described,
		gauge("métrique.a", &dto.LabelPair{Name: new("é.b"), Value: new("ö")}),
	)
	want := []string{"described", "mixed", "métrique.a"}
	if names := slices.Sorted(maps.Keys(got)); !slices.Equal(names, want) {
		t.Fatalf("exported %q, want %q", names, want)
	}
	if malformed != 4 {
		t.Errorf("malformed = %d, want 4 (one per rejected metric)", malformed)
	}
	if n := got["mixed"].Gauge().DataPoints().Len(); n != 1 {
		t.Errorf("mixed has %d points, want only the valid one", n)
	}
	if d := got["described"]; d.Description() != "Caf\uFFFD" || d.Unit() != "\uFFFDs" {
		t.Errorf("description = %q unit = %q, want invalid bytes replaced by U+FFFD", d.Description(), d.Unit())
	}
}
