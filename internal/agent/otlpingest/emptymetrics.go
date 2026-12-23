// SPDX-License-Identifier: MIT

package otlpingest

// Empty-metric pruning at first receipt.
//
// A metric with no data points is legal OTLP, so nothing downstream rejects or
// counts it, yet it costs bytes on every hop. The removal is counted and warned
// because nothing else would report the sender's instrumentation bug.
//
// It runs after the ingest admit hook, which decides on what the sender sent, and
// before the all-rejected check, so a push of only empty metrics is acked without
// a send. The trace tier's internal receiver does not prune: its payloads were
// pruned when an application pushed them.

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

const emptyMetricWarnEvery = time.Minute

// dropEmptyMetrics removes every metric in md that carries no data points, then
// the scopes and resources left (or received) with nothing in them, and returns
// the number of metrics removed.
func dropEmptyMetrics(md pmetric.Metrics) int {
	dropped := 0
	// Built once: a closure per ScopeMetrics would allocate in proportion to the
	// sender's structure.
	dropMetric := func(m pmetric.Metric) bool {
		if otlpsplit.DataPointCount(m) > 0 {
			return false
		}
		dropped++
		return true
	}
	dropScope := func(sm pmetric.ScopeMetrics) bool { return sm.Metrics().Len() == 0 }
	dropResource := func(rm pmetric.ResourceMetrics) bool { return rm.ScopeMetrics().Len() == 0 }

	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			sms.At(j).Metrics().RemoveIf(dropMetric)
		}
		sms.RemoveIf(dropScope)
	}
	rms.RemoveIf(dropResource)
	return dropped
}

func (s *Server) pruneEmptyMetrics(md pmetric.Metrics) {
	n := dropEmptyMetrics(md)
	if n == 0 {
		return
	}
	obs.IngestEmptyMetricsDropped.Add(float64(n))
	if s.emptyMetricWarns.Allow(emptyMetricWarnEvery) {
		s.log.Warn("ingest: a sender pushed metrics carrying no data points; dropped at receipt so they cost nothing downstream. Nothing rejects an empty metric, so this is the only report of it — the sender's instrumentation is creating metric descriptors it never records into",
			"dropped", n)
	}
}
