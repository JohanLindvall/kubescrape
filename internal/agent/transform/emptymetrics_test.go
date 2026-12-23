// SPDX-License-Identifier: MIT

package transform

import (
	"context"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/pdatacheck"
)

// An untyped metric has no points and must be pruned like any other empty one,
// or it ships a bare name and description. An emptied and an untouched metric
// beside it tell the three verdicts apart.
func TestAnUntypedMetricIsPrunedLikeAnyOtherEmptyOne(t *testing.T) {
	prog, err := Compile([]byte(`
metrics: |
  def transform(batch):
      for m in batch:
          if m.name == "emptied":
              for dp in m.datapoints:
                  dp.drop()
`))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)

	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	sm.Metrics().AppendEmpty().SetName("untyped")
	emptied := sm.Metrics().AppendEmpty()
	emptied.SetName("emptied")
	emptied.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	kept := sm.Metrics().AppendEmpty()
	kept.SetName("kept")
	kept.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(2)

	if err := w.ExportMetrics(context.Background(), md); err != nil {
		t.Fatal(err)
	}
	if len(next.metrics) != 1 {
		t.Fatalf("exports = %d, want 1", len(next.metrics))
	}
	out := next.metrics[0]
	if bad := pdatacheck.EmptyMetrics(out); len(bad) > 0 {
		t.Errorf("empty metrics survived the transform: %v", bad)
	}

	var names []string
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				names = append(names, ms.At(k).Name())
			}
		}
	}
	if len(names) != 1 || names[0] != "kept" {
		t.Errorf("forwarded metrics = %v, want exactly [kept]", names)
	}
}

// A payload pruned to nothing is acked without a send, and its scope and
// resource go too.
func TestAPayloadOfOnlyUntypedMetricsIsAckedWithoutASend(t *testing.T) {
	prog, err := Compile([]byte("metrics: |\n  def transform(batch):\n      pass\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)

	md := pmetric.NewMetrics()
	md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetName("untyped")

	if err := w.ExportMetrics(context.Background(), md); err != nil {
		t.Fatalf("must be acked, not failed: %v", err)
	}
	if len(next.metrics) != 0 {
		t.Errorf("exports = %d, want 0", len(next.metrics))
	}
}
