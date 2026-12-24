// SPDX-License-Identifier: MIT

// Package pdatacheck holds shape assertions about OTLP payloads that more than one
// package's tests need; nothing in production calls it.
//
// A metric with no data points must never be exported: it is legal OTLP, so nothing
// downstream rejects or counts it, and it costs bytes on every export.
package pdatacheck

import (
	"fmt"

	"go.opentelemetry.io/collector/pdata/pmetric"
)

// EmptyMetrics returns a path-qualified name for every metric in md carrying zero
// data points, untyped metrics included, in payload order.
func EmptyMetrics(md pmetric.Metrics) []string {
	var out []string
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				m := ms.At(k)
				if metricPointCount(m) > 0 {
					continue
				}
				out = append(out, fmt.Sprintf("rm[%d]/sm[%d]/metric[%d] %q (type %s)",
					i, j, k, m.Name(), m.Type()))
			}
		}
	}
	return out
}

// metricPointCount is the number of data points on m. It is deliberately a copy of
// otlpsplit.DataPointCount: tests use this package as the oracle for code that
// counts through that one, so sharing it would hide a missing case.
func metricPointCount(m pmetric.Metric) int {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		return m.Gauge().DataPoints().Len()
	case pmetric.MetricTypeSum:
		return m.Sum().DataPoints().Len()
	case pmetric.MetricTypeHistogram:
		return m.Histogram().DataPoints().Len()
	case pmetric.MetricTypeExponentialHistogram:
		return m.ExponentialHistogram().DataPoints().Len()
	case pmetric.MetricTypeSummary:
		return m.Summary().DataPoints().Len()
	default:
		return 0
	}
}
