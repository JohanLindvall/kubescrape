// SPDX-License-Identifier: MIT

package metrics

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
)

var metricsMarshaler pmetric.ProtoMarshaler

// Run exports the set's metrics to exp every interval until ctx is done. The caller
// must Export once more after every producer has stopped, EmitDirect's callers included,
// or the last window's samples are lost.
func (s *DynamicMetricSet) Run(ctx context.Context, exp Exporter, interval time.Duration, maxBytes int) {
	if interval <= 0 {
		// time.NewTicker panics on a non-positive duration, which the flag allows.
		// Warn, because the set otherwise looks as if it works: lines are matched
		// and observed, and nothing is ever sent.
		s.logger().Warn("log-derived metrics are observed but never exported: the export interval is zero",
			"interval", interval, "flag", "-logs-metrics-interval", "rules", s.Count)
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		s.noteExport(s.export(ctx, exp, maxBytes))
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// noteExport reports export cycles as TRANSITIONS: the first failure warns, repeats
// are restated every reWarnInterval, and recovery is one Info.
//
// dropped counts resources in permanently rejected chunks. The wording
// branches on it, because the claim that samples are retained is then false.
func (s *DynamicMetricSet) noteExport(dropped int, err error) {
	s.exportMu.Lock()
	if err != nil {
		now := time.Now()
		_, loud := s.exportOutage.Fail(now, reWarnInterval)
		n, lasted := s.exportOutage.Failures(), s.exportOutage.Lasted(now)
		s.exportMu.Unlock()
		if loud {
			if dropped > 0 {
				s.logger().Warn("exporting log metrics failed; part of the payload was rejected PERMANENTLY and those observations are LOST, "+
					"and any remaining undelivered samples are retained and re-offered",
					"error", err, "failures", n, "outage", lasted, "resources", dropped)
				return
			}
			s.logger().Warn("exporting log metrics failed; the undelivered samples are retained and re-offered",
				"error", err, "failures", n, "outage", lasted)
			return
		}
		s.logger().Debug("exporting log metrics failed", "error", err, "failures", n, "resources", dropped)
		return
	}
	n, lasted, recovered := s.exportOutage.Recover(time.Now())
	s.exportMu.Unlock()
	if recovered {
		s.logger().Info("exporting log metrics succeeded again", "failures", n, "outage", lasted)
	}
}

// logger resolves slog.Default() at the call when no logger was set, so that a set
// built before the process installs its handler still logs through it.
func (s *DynamicMetricSet) logger() *slog.Logger {
	if s.log == nil {
		return slog.Default()
	}
	return s.log
}

// seriesSamples pairs a series with the samples that belong to one resource.
type seriesSamples struct {
	series  *series
	samples []sample
	// ts is when the samples were SNAPSHOTTED, and the timestamp they render at. A
	// retained generation keeps its own: restamping it would put two values of one
	// series under one timestamp in a single payload.
	ts time.Time
}

// Export sends the current value of every configured metric as OTLP, with one
// ResourceMetrics per distinct log resource, in chunks under maxBytes (0 = a single
// payload).
func (s *DynamicMetricSet) Export(ctx context.Context, exp Exporter, maxBytes int) error {
	_, err := s.export(ctx, exp, maxBytes)
	return err
}

// export also counts resources in chunks with a permanent rejection, including
// any delivered part. It returns this count instead of storing it in a field
// because the shutdown flush can overlap Run's cycle.
func (s *DynamicMetricSet) export(ctx context.Context, exp Exporter, maxBytes int) (int, error) {
	if s == nil {
		return 0, nil
	}
	s.exportMu.Lock()
	defer s.exportMu.Unlock()
	ts := time.Now()
	byResource, order := s.groupByResource(ts)
	// Re-offer what a previous export failed to deliver and the store no longer
	// holds, which makes this at-least-once (see retain).
	order = s.mergeRetry(byResource, order)

	md := pmetric.NewMetrics()
	size := 0 // accumulated payload size
	// A chunk failure does not abort the export: the other chunks hold different
	// resources. Each failed chunk's samples are retained by itself.
	var firstErr error
	// permErr is the first PERMANENT rejection, returned in preference to firstErr
	// so that the "observations are LOST" warning carries the matching error.
	var permErr error
	// chunk names the resources rendered into md since the last flush.
	var chunk []string
	droppedPermanently := 0
	flush := func() {
		if md.ResourceMetrics().Len() == 0 {
			return
		}
		if err := exp.ExportMetrics(ctx, md); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			partial := partlyDelivered(err)
			rearmChunk(byResource, chunk, !partial)
			if s.permanent != nil && s.permanent(err) {
				// It cannot become deliverable, so retaining it would re-send it
				// forever.
				if permErr == nil {
					permErr = err
				}
				n := chunkSamples(byResource, chunk)
				s.drops.addRetained(uint64(n))
				droppedPermanently += len(chunk)
				msg := "dropping a permanently rejected log-metrics chunk"
				if partial {
					msg = "permanent rejection after partial delivery of a log-metrics chunk (loss counts are upper bounds)"
				}
				// Throttled: the store re-renders the same live series into the
				// same refused chunk at every interval.
				if s.permanentWarn.Allow(reWarnInterval) {
					s.logger().Error(msg,
						"resources", len(chunk), "samples", n, "dropped", s.drops.Retained(), "error", err)
				} else {
					s.logger().Debug(msg,
						"resources", len(chunk), "samples", n, "error", err)
				}
			} else {
				s.retain(byResource, chunk)
			}
		}
		md.ResourceMetrics().RemoveIf(func(pmetric.ResourceMetrics) bool { return true })
		chunk = chunk[:0]
		size = 0
	}

	scratch := pmetric.NewMetrics()
	for _, resStr := range order {
		// Render into a scratch payload first, so that the chunk is flushed BEFORE
		// it would exceed maxBytes.
		scratch.ResourceMetrics().RemoveIf(func(pmetric.ResourceMetrics) bool { return true })
		rm := scratch.ResourceMetrics().AppendEmpty()
		putLabels(rm.Resource().Attributes(), resStr)
		scope := rm.ScopeMetrics().AppendEmpty()
		setScope(scope, ScopeName)
		for _, ss := range byResource[resStr] {
			renderSeries(scope, ss.series, ss.samples, ss.ts)
		}
		rmSize := metricsMarshaler.MetricsSize(scratch)
		if maxBytes > 0 && size > 0 && size+rmSize > maxBytes {
			flush()
		}
		scratch.ResourceMetrics().MoveAndAppendTo(md.ResourceMetrics())
		chunk = append(chunk, resStr)
		size += rmSize
	}
	flush()
	if permErr != nil {
		return droppedPermanently, permErr
	}
	return droppedPermanently, firstErr
}

// rearmChunk re-arms the live series of a failed chunk, whichever way it failed: the
// store still holds their values, so the next export re-reads them (series.rearm).
func rearmChunk(byResource map[string][]seriesSamples, chunk []string, baseline bool) {
	for _, resStr := range chunk {
		for _, ss := range byResource[resStr] {
			ss.series.rearm(ss.samples, baseline)
		}
	}
}

// partlyDelivered reports whether a failed export delivered some of its payload; the
// error does not say which part. The interface is otlpexport's MarkPartlyDelivered, whose
// package cannot be imported here.
func partlyDelivered(err error) bool {
	var mark interface{ PartlyDelivered() }
	return errors.As(err, &mark)
}

// chunkSamples counts the samples a chunk's resources carry, the unit of
// kubescrape_log_metrics_dropped_undelivered_total.
func chunkSamples(byResource map[string][]seriesSamples, chunk []string) int {
	n := 0
	for _, resStr := range chunk {
		for _, ss := range byResource[resStr] {
			n += len(ss.samples)
		}
	}
	return n
}

// WithPermanentClassifier installs the export-error classifier; nil means every
// failure is transient and retained. It is injected because importing the exporter
// would be a cycle through obs.
func WithPermanentClassifier(f func(error) bool) Option {
	return func(c *setConfig) { c.permanent = f }
}

// maxRetainedResources bounds the resources in the re-offer buffer, so that a
// collector outage cannot exhaust memory. Past it the stalest are dropped and counted
// (stalestRetained).
const maxRetainedResources = 4096

// maxRetainedSamples bounds the retained samples across all resources, about 20 MB
// at worst. Past it the oldest generations are dropped (evictOldestGenerations).
const maxRetainedSamples = 50_000

// retain handles a transiently failed chunk. Only FINAL samples are kept: the store
// re-reads live series, and copying them every failed cycle would evict final values
// that have no other copy. The cost is a live series' intermediate points across an
// outage.
//
// Retain SAMPLES, never rendered pdata. The agent marks this set's exports as a
// transform handoff, so a script may have mutated the payload in place, and
// re-offering it would run the script over its own output.
func (s *DynamicMetricSet) retain(byResource map[string][]seriesSamples, chunk []string) {
	for _, resStr := range chunk {
		for _, ss := range byResource[resStr] {
			kept := finalSamples(ss.samples)
			if len(kept) == 0 {
				continue
			}
			if s.retryBy == nil {
				s.retryBy = map[string][]seriesSamples{}
			}
			if _, ok := s.retryBy[resStr]; !ok {
				s.retryOrder = append(s.retryOrder, resStr)
			}
			s.retryBy[resStr] = append(s.retryBy[resStr], seriesSamples{series: ss.series, samples: kept, ts: ss.ts})
			s.retainedSamples += len(kept)
		}
	}
	evicted, lastVictim := 0, ""
	for len(s.retryOrder) > maxRetainedResources {
		i := s.stalestRetained()
		victim := s.retryOrder[i]
		s.retryOrder = slices.Delete(s.retryOrder, i, i+1)
		n := 0
		for _, e := range s.retryBy[victim] {
			n += len(e.samples)
		}
		s.retainedSamples -= n
		delete(s.retryBy, victim)
		evicted, lastVictim = evicted+n, victim
	}
	if s.retainedSamples > maxRetainedSamples {
		n, victim := s.evictOldestGenerations()
		evicted += n
		if victim != "" {
			lastVictim = victim
		}
	}
	if evicted == 0 {
		return
	}
	s.drops.addRetained(uint64(evicted))
	// This is loss: say which resource and which bound. Throttled, because a deep
	// outage evicts on every cycle.
	if s.evictWarn.Allow(reWarnInterval) {
		s.logger().Warn("dropping undelivered log-metrics samples: the re-offer buffer is full, so these observations are lost",
			"dropped", evicted, "resource", lastVictim,
			"resources", len(s.retryOrder), "maxResources", maxRetainedResources,
			"samples", s.retainedSamples, "maxSamples", maxRetainedSamples)
	}
}

// finalSamples returns the samples a failed export must keep: the slice itself when
// all are final, a filtered copy when some are, nil when none is.
func finalSamples(samples []sample) []sample {
	n := 0
	for i := range samples {
		if samples[i].final {
			n++
		}
	}
	switch n {
	case 0:
		return nil
	case len(samples):
		return samples
	}
	out := make([]sample, 0, n)
	for i := range samples {
		if samples[i].final {
			out = append(out, samples[i])
		}
	}
	return out
}

// evictOldestGenerations drops retained generations, OLDEST SNAPSHOT FIRST, until the
// pile fits maxRetainedSamples, and reports how many samples it dropped and the last
// resource it took them from. Ties go to the resource that went quiet first. It drops
// generations, not resources, so that a busy resource loses only its oldest points.
func (s *DynamicMetricSet) evictOldestGenerations() (evicted int, lastVictim string) {
	type gen struct {
		ts, newest time.Time
		res        string
		i          int
	}
	var gens []gen
	for _, res := range s.retryOrder {
		newest := s.newestRetainedTS(res)
		for i, g := range s.retryBy[res] {
			gens = append(gens, gen{ts: g.ts, newest: newest, res: res, i: i})
		}
	}
	slices.SortFunc(gens, func(a, b gen) int {
		return cmp.Or(a.ts.Compare(b.ts), a.newest.Compare(b.newest), strings.Compare(a.res, b.res), cmp.Compare(a.i, b.i))
	})
	gone := map[string][]bool{}
	for _, g := range gens {
		if s.retainedSamples <= maxRetainedSamples {
			break
		}
		marks := gone[g.res]
		if marks == nil {
			marks = make([]bool, len(s.retryBy[g.res]))
			gone[g.res] = marks
		}
		marks[g.i] = true
		n := len(s.retryBy[g.res][g.i].samples)
		s.retainedSamples -= n
		evicted, lastVictim = evicted+n, g.res
	}
	for res, marks := range gone {
		kept := s.retryBy[res][:0]
		for i, g := range s.retryBy[res] {
			if !marks[i] {
				kept = append(kept, g)
			}
		}
		if len(kept) == 0 {
			delete(s.retryBy, res)
			continue
		}
		clear(s.retryBy[res][len(kept):])
		s.retryBy[res] = kept
	}
	s.retryOrder = slices.DeleteFunc(s.retryOrder, func(res string) bool {
		_, ok := s.retryBy[res]
		return !ok
	})
	return evicted, lastVictim
}

// stalestRetained picks the resource-cap eviction victim: the one whose freshest
// generation is oldest, with the resource string breaking ties. Position in
// retryOrder is not age: it is rebuilt in map order on every export.
func (s *DynamicMetricSet) stalestRetained() int {
	victim := 0
	newest := s.newestRetainedTS(s.retryOrder[0])
	for i := 1; i < len(s.retryOrder); i++ {
		ts := s.newestRetainedTS(s.retryOrder[i])
		if ts.Before(newest) || (ts.Equal(newest) && s.retryOrder[i] < s.retryOrder[victim]) {
			victim, newest = i, ts
		}
	}
	return victim
}

// newestRetainedTS is the snapshot time of a resource's freshest retained generation,
// which is the last one. A resource with none reads as infinitely stale.
func (s *DynamicMetricSet) newestRetainedTS(res string) time.Time {
	gens := s.retryBy[res]
	if len(gens) == 0 {
		return time.Time{}
	}
	return gens[len(gens)-1].ts
}

// mergeRetry folds previously undelivered samples into this export's grouping and
// clears the retention; whatever fails again is retained again.
func (s *DynamicMetricSet) mergeRetry(byResource map[string][]seriesSamples, order []string) []string {
	if len(s.retryOrder) == 0 {
		return order
	}
	for _, resStr := range s.retryOrder {
		if _, ok := byResource[resStr]; !ok {
			order = append(order, resStr)
		}
		// Prepended, because retained generations are older: points render in
		// ascending timestamp order.
		byResource[resStr] = append(s.retryBy[resStr], byResource[resStr]...)
	}
	s.retryBy, s.retryOrder = nil, nil
	s.retainedSamples = 0
	return order
}

// groupByResource snapshots each unique series at ts and groups its samples by
// resource, also returning the resource order.
func (s *DynamicMetricSet) groupByResource(ts time.Time) (map[string][]seriesSamples, []string) {
	byResource := map[string][]seriesSamples{}
	var order []string
	seen := make(map[*series]bool, len(s.rules))
	for _, rule := range s.rules {
		if rule.series.name == "" || seen[rule.series] {
			continue
		}
		seen[rule.series] = true
		perRes := map[string][]sample{}
		for _, samp := range rule.series.snapshot(ts) {
			perRes[samp.resource] = append(perRes[samp.resource], samp)
		}
		for resStr, samps := range perRes {
			if _, ok := byResource[resStr]; !ok {
				order = append(order, resStr)
			}
			byResource[resStr] = append(byResource[resStr], seriesSamples{series: rule.series, samples: samps, ts: ts})
		}
	}
	return byResource, order
}
