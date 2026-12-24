// SPDX-License-Identifier: MIT

package transform

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.starlark.net/starlark"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
)

// A script sees a sized host value as false when it is empty and every other one as
// true, and gets the Hash message when it uses one as a dict key.
func TestHostValueTruthAndHash(t *testing.T) {
	filled := pcommon.NewMap()
	filled.PutStr("k", "v")
	gauge := pmetric.NewMetric()
	gauge.SetEmptyGauge().DataPoints().AppendEmpty()

	const plain, attributes = "unhashable", "attributes are unhashable"
	for _, tc := range []struct {
		name  string
		v     starlark.Value
		truth bool
		hash  string
	}{
		{"attrs empty", attrsView{pcommon.NewMap()}, false, attributes},
		{"attrs", attrsView{filled}, true, attributes},
		{"read-only attrs empty", roAttrsView{pcommon.NewMap()}, false, attributes},
		{"read-only attrs", roAttrsView{filled}, true, attributes},
		{"datapoints empty", &datapoints{m: pmetric.NewMetric()}, false, plain},
		{"datapoints", &datapoints{m: gauge}, true, plain},
		{"labels empty", stringMapView{}, false, plain},
		{"labels", stringMapView{m: map[string]string{"k": "v"}}, true, plain},
		{"sample spans empty", &sampleSpans{}, false, plain},
		{"sample spans", &sampleSpans{spans: make([]tailsample.Span, 1)}, true, plain},
		{"drop", dropFn{}, true, plain},
		{"log batch", &logBatch{}, true, plain},
		{"log record", &logRecord{}, true, plain},
		{"trace batch", &traceBatch{}, true, plain},
		{"span", &spanObj{}, true, plain},
		{"metric batch", &metricBatch{}, true, plain},
		{"metric", &metricObj{}, true, plain},
		{"datapoint", &dpObj{}, true, plain},
		{"target", &targetObj{}, true, plain},
		{"trace", &traceView{}, true, plain},
		{"sample span", &sampleSpanObj{}, true, plain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := bool(tc.v.Truth()); got != tc.truth {
				t.Errorf("Truth() = %v, want %v", got, tc.truth)
			}
			if _, err := tc.v.Hash(); err == nil || err.Error() != tc.hash {
				t.Errorf("Hash() error = %v, want %q", err, tc.hash)
			}
		})
	}
}
