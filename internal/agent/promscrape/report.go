// SPDX-License-Identifier: MIT

package promscrape

// What a scrape cycle reports that is not a scrape failure (failures.go). Each
// condition is otherwise an absence, such as no targets or no exemplars, that
// nothing else would make visible.

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// emptyTargetsWarnEvery re-states "this node has no scrape targets". Longer than
// scrapeFailWarnEvery: it is a standing condition, not an incident.
const emptyTargetsWarnEvery = 30 * time.Minute

// emptyCause says why a node has no scrape targets.
type emptyCause uint8

const (
	notEmpty        emptyCause = iota
	emptyDiscovered            // the metadata service returned none
	emptyByHook                // TargetHook dropped every one
)

// reportTargetSet publishes the count of targets left after TargetHook and reports
// the set changing size (Debug) or being empty (Warn, then Info on recovery). An
// empty set leaves no other evidence, because no scrape runs and so none fails.
// discovered is the count before the hook.
//
// Call it only with a successfully fetched list: a failed fetch's empty slice
// would blame discovery for a metadata-service outage.
func (s *Scraper) reportTargetSet(discovered int, targets []kubemeta.ScrapeTarget) {
	n := len(targets)
	obs.ScrapeTargets.Set(float64(n))

	if s.lastTargetsSet && n != s.lastTargets && s.log.Enabled(context.Background(), slog.LevelDebug) {
		s.log.Debug("scrape target set changed",
			"node", s.cfg.Node, "targets", n, "previous", s.lastTargets, "bySource", targetSources(targets))
	}
	s.lastTargets, s.lastTargetsSet = n, true

	switch {
	case n == 0:
		cause := emptyDiscovered
		if discovered > 0 {
			cause = emptyByHook
		}
		if s.emptyTargets != cause {
			s.emptyTargets = cause
			s.emptyTargetWarn = logdedupe.Throttle{} // a fresh outage or cause says so at once
		}
		if !s.emptyTargetWarn.Allow(emptyTargetsWarnEvery) {
			return
		}
		if cause == emptyByHook {
			s.log.Warn("the transforms file's targets: hook dropped every scrape target of this node, so nothing is being scraped from pods or Services here",
				"node", s.cfg.Node, "targets", discovered,
				"note", "discovery works; check the drop() conditions in the transforms file's target(t) function")
			return
		}
		s.log.Warn("the metadata service returned NO scrape targets for this node, so nothing is being scraped from pods or Services here",
			"node", s.cfg.Node,
			"note", "annotate a pod or Service with prometheus.io/scrape=true, or check that the ServiceMonitor/PodMonitor selects a pod on THIS node and that the metadata service runs -servicemonitors; GET /v1/explain/{namespace}/{pod} on the metadata service says why one pod is not a target")
	case s.emptyTargets != notEmpty:
		s.emptyTargets = notEmpty
		s.log.Info("scrape targets discovered for this node", "node", s.cfg.Node, "targets", n)
	}
}

// targetSources is the by-source census, e.g. "pod=3,service=1".
func targetSources(targets []kubemeta.ScrapeTarget) string {
	counts := map[string]int{}
	for i := range targets {
		src := targets[i].Source
		if src == "" {
			src = "unknown"
		}
		counts[src]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Itoa(counts[k]))
	}
	return b.String()
}

// reportNegotiation says, at Debug, when a target served a format other than the
// one asked for. Nothing fails, but native histograms or exemplars would be
// missing with no other evidence. The Content-Type is the target's bytes, so it is
// clipped.
func (s *Scraper) reportNegotiation(t kubemeta.ScrapeTarget, askedProto bool, contentType string, openMetrics bool) {
	if !s.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	switch {
	case askedProto && !strings.Contains(contentType, protoContentType) && !openMetrics:
		s.log.Debug("target negotiated down from the protobuf exposition; native histograms will not be present",
			"url", t.URL, "monitor", t.Monitor, "contentType", clipForLog(contentType))
	case !askedProto && s.cfg.Exemplars && !openMetrics:
		s.log.Debug("target served classic text although OpenMetrics was offered; no exemplars will be scraped from it",
			"url", t.URL, "monitor", t.Monitor, "contentType", clipForLog(contentType))
	}
}

// cacheEvictWarnEvery throttles a bounded-cache eviction notice.
const cacheEvictWarnEvery = 30 * time.Minute

// warnCacheEviction reports a bounded per-target cache running at its cap, which
// costs work rather than data and moves no counter. Each cache has its own gate,
// so one cannot silence the other. Call it OUTSIDE the lock guarding the cache:
// logging is I/O and every scrape goroutine contends for that lock.
func (s *Scraper) warnCacheEviction(gate *logdedupe.Throttle, what string, entries int, note string) {
	if !gate.Allow(cacheEvictWarnEvery) {
		return
	}
	s.log.Warn("a bounded scrape cache is at its cap and is evicting; the entries are rebuilt on demand, so this costs work rather than data",
		"cache", what, "entries", entries, "note", note)
}
