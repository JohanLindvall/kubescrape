// SPDX-License-Identifier: MIT

// Package obs holds the self-observability metrics of both binaries. They are
// pushed over OTLP by default (Registry.Run); with -self-metrics-interval=0 they
// are served on -metrics-listen's /metrics instead (runtime.go), so the two never
// both deliver. New failure paths should count into a metric here.
package obs

import (
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// Registry collects every metric this package declares (the metrics_*.go files,
// one per subsystem).
var Registry = metrics.NewRegistry()

// durationBuckets time operations bounded by a timeout of 15s by default
// (-scrape-timeout, -otlp-timeout). The bounds must run past it: a quantile in the
// +Inf bucket reads as the highest finite bound, so an alert near the timeout could
// never fire.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 60}

func init() {
	// Pushed down because internal/metrics cannot import obs.
	metrics.SetScopeVersion(BuildVersion())

	// While Dump serves a scrape this value is one dump behind.
	Registry.CounterFunc("kubescrape_self_metrics_points_skipped_total",
		"Data points of this process's OWN metrics that were left out of the Prometheus /metrics response — either "+
			"because their stored label set failed to parse back (metrics.Registry.Dump) or because the "+
			"const-metric construction that turns a dumped point into an exposition refused it (obs's "+
			"registryCollector: an invalid metric or label NAME, a label VALUE that is not valid UTF-8, a "+
			"label-count mismatch, a series kind the bridge has no mapping for). ONE counter for both layers "+
			"because both drop a point from the SAME response and the remedy is the same; the throttled WARN "+
			"beside it names the metric and says which layer refused. It matters because of WHERE the loss lands "+
			"— the Prometheus /metrics exposition this process serves for itself, which is the delivery path when "+
			"-self-metrics-interval=0 and the signal an operator uses to diagnose everything else. A skipped point "+
			"is simply ABSENT from the response, so without this counter the operator's own telemetry shrinks "+
			"invisibly. There is no second copy to fall back on: /metrics carries kubescrape_* metrics exactly when "+
			"the OTLP self-metrics push is off, so a skipped point is not delivered anywhere until its cause is "+
			"fixed. This should never move: the names of these "+
			"series come from code, and so do most label values. The exceptions are operator-supplied strings, such "+
			"as a readiness gate named after a flag value (argv is not guaranteed to be UTF-8), which is what a "+
			"non-UTF-8 refusal points at; any other nonzero value is a bug in kubescrape — memory corruption in the "+
			"label round-trip, or a name the exposition cannot carry.",
		func() float64 { return float64(Registry.SkippedPoints()) })
}
