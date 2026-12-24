// SPDX-License-Identifier: MIT

package promscrape

// The scrape session: the per-scrape harness every exposition pipeline runs on,
// and the two parse fronts that drive it, text (parseAndExport) and protobuf
// (scrapeProto). Shared policy belongs here, so the fronts cannot disagree.

import (
	"context"
	"io"

	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/promparse"
)

// The Accept headers scrapes are sent with. The response's Content-Type, never
// the offer, selects the parser.
const (
	acceptExposition  = "text/plain;version=0.0.4"
	acceptOpenMetrics = "application/openmetrics-text;version=1.0.0;q=1," + acceptExposition + ";q=0.5"
	acceptProto       = protoContentType + ";proto=io.prometheus.client.MetricFamily;encoding=delimited;q=1," +
		"application/openmetrics-text;version=1.0.0;q=0.8," + acceptExposition + ";q=0.5"
	acceptJSON = "application/json"
)

// defaultBatchBytes bounds one exported chunk below a collector's 4 MiB default
// receive limit, leaving room for the size estimate's error.
const defaultBatchBytes = 3 << 20

// scrapeSession owns the per-scrape state the text and protobuf fronts share.
// accept and keep run per sample and must not allocate, so state lives in fields
// and they are methods, never closures.
type scrapeSession struct {
	s        *Scraper
	ctx      context.Context
	cb       chunker
	conv     *converter
	pipeline string
	what     string
	// warnKey names what an operator would have to EDIT to stop a complaint:
	// warnTarget(t) for a discovered target, the endpoint for a kubelet scrape.
	warnKey string
	filter  *filterSession
	relabel *relabelFilter
	proto   bool // selects each front's log wording

	samples        int
	droppedFilter  int
	droppedRelabel int
	exportFailed   bool
	// badExemplars is the protobuf front's count of refused exemplars; the text
	// front's is on the parser. Not malformed: the samples were exported.
	badExemplars int
	// detail is the text parser's per-cause breakdown of the malformed count,
	// zero on the protobuf front.
	detail promparse.MalformedDetail
}

func (s *Scraper) newScrapeSession(ctx context.Context, cb chunker, pipeline, what, warnKey string, relabel *relabelFilter, proto bool) *scrapeSession {
	// Consumed: a chunk is never re-sent (exportFailed latches, and the next
	// cycle scrapes afresh), so the transform seam may run its script in place
	// and must count a failed chunk's drops now.
	ss := &scrapeSession{s: s, ctx: transform.Consumed(ctx), cb: cb, pipeline: pipeline, what: what, warnKey: warnKey, relabel: relabel, proto: proto}
	ss.filter = s.cfg.Filters.filterFor(pipeline).session()
	ss.conv = newConverter(cb, ss.exportIfFull)
	return ss
}

// chunkFull reports whether an accumulated chunk hit either batch bound.
func (s *Scraper) chunkFull(cb batch) bool {
	return cb.count() >= s.cfg.BatchPoints ||
		(s.cfg.BatchBytes > 0 && cb.size() >= s.cfg.BatchBytes)
}

func (ss *scrapeSession) full() bool { return ss.s.chunkFull(ss.cb) }

// exportChunk ships one accumulated chunk; every chunk of every pipeline must go
// through it. The failure is classified here because failureReason would read a
// collector error as `connect` or `other`, blaming a target that answered fine.
func (s *Scraper) exportChunk(ctx context.Context, cb batch) error {
	if err := s.cfg.Exporter.ExportMetrics(ctx, cb.take()); err != nil {
		return classify(reasonExport, err)
	}
	return nil
}

// export ships the accumulated chunk; a failure latches exportFailed so salvage
// does not retry.
func (ss *scrapeSession) export() error {
	if err := ss.s.exportChunk(ss.ctx, ss.cb); err != nil {
		ss.exportFailed = true
		return err
	}
	return nil
}

// exportIfFull is the converter's emit hook.
func (ss *scrapeSession) exportIfFull() error {
	if ss.full() {
		return ss.export()
	}
	return nil
}

// flushIfFull finishes the converter first. It is the protobuf front's mid-family
// flush: one MetricFamily holds all its series, so checking only between families
// would blow BatchBytes on a large native one.
func (ss *scrapeSession) flushIfFull() error {
	if !ss.full() {
		return nil
	}
	if err := ss.conv.finish(); err != nil {
		return err
	}
	// finish may have exported everything through exportIfFull, and an empty
	// payload costs an RPC and, with -buffer-dir, a durable queue record.
	if ss.cb.count() == 0 {
		return nil
	}
	return ss.export()
}

// keep applies the per-pipeline filter, then the endpoint's relabel chain. Drops
// are counted in fields because a WithLabelValues probe is too costly per sample.
func (ss *scrapeSession) keep(name string, labels []Label) bool {
	if !ss.filter.Keep(name, labels) {
		ss.droppedFilter++
		return false
	}
	if ss.relabel != nil && !ss.relabel.Keep(name, labels) {
		ss.droppedRelabel++
		return false
	}
	return true
}

// accept consumes one classic sample, from either front.
func (ss *scrapeSession) accept(sample Sample) error {
	ss.samples++
	if ss.s.cfg.MaxSamples > 0 && ss.samples > ss.s.cfg.MaxSamples {
		return ErrTooManySamples
	}
	if !ss.keep(sample.Name, sample.Labels) {
		return nil
	}
	return ss.conv.add(sample)
}

// countNative charges one native-histogram point against MaxSamples, because
// native points bypass accept.
func (ss *scrapeSession) countNative() error {
	ss.samples++
	if ss.s.cfg.MaxSamples > 0 && ss.samples > ss.s.cfg.MaxSamples {
		return ErrTooManySamples
	}
	return nil
}

// reportDropped tallies the drop counters. Defer it: an aborted scrape filtered
// samples too.
func (ss *scrapeSession) reportDropped() {
	if ss.droppedFilter > 0 {
		obs.ScrapeSamplesDropped.WithLabelValues(ss.pipeline, "filter").Add(float64(ss.droppedFilter))
	}
	if ss.droppedRelabel > 0 {
		obs.ScrapeSamplesDropped.WithLabelValues(ss.pipeline, "relabel").Add(float64(ss.droppedRelabel))
	}
	// Unlike the other two, nobody configured this drop, so it also warns.
	if ss.conv.dropped > 0 {
		obs.ScrapeSamplesDropped.WithLabelValues(ss.pipeline, "accumulator").Add(float64(ss.conv.dropped))
		ss.s.warnOnce("accbudget:"+ss.warnKey,
			"scrape family exceeded the converter's per-family memory budget; the samples past it were dropped",
			"target", ss.what, "dropped", ss.conv.dropped, "samples", ss.samples)
	}
}

// salvage exports the partially converted scrape after an abort. Every kind here
// is cumulative, so a partial scrape costs only the missing series. Skipped when
// the export itself failed, or when the context is done and no send can succeed:
// a read timeout mid-body therefore ships only the chunks already flushed, as
// Prometheus drops a timed-out scrape.
func (ss *scrapeSession) salvage() {
	if ss.exportFailed || ss.ctx.Err() != nil {
		return
	}
	if ferr := ss.conv.finish(); ferr == nil && ss.cb.count() > 0 {
		if eerr := ss.export(); eerr != nil {
			// Throttled per target, and not keyed by the error: otlpexport
			// narrates the collector's outage.
			if !ss.s.allowRepeatingWarn("salvage\x00" + ss.pipeline + "\x00" + ss.warnKey) {
				return
			}
			if ss.proto {
				ss.s.log.Warn("exporting partial proto scrape", "pipeline", ss.pipeline, "target", ss.what, "error", eerr)
			} else {
				ss.s.log.Warn("exporting partial scrape", "target", ss.what, "error", eerr)
			}
		}
	}
}

// reportMalformed counts and logs a scrape's rejected lines or families. It must
// run on the abort paths too, or the metric naming the cause never moves. The log
// line is once per (complaint, target); the metric is the ongoing signal.
func (ss *scrapeSession) reportMalformed(msg string, malformed int, abortErr error) {
	if malformed == 0 {
		return
	}
	obs.ScrapeMalformed.WithLabelValues(ss.pipeline).Add(float64(malformed))
	args := []any{"target", ss.what, "malformed", malformed, "samples", ss.samples}
	// The detail separates causes with different remedies; only nonzero ones are
	// logged.
	d := ss.detail
	if d.OverLongLines != 0 {
		args = append(args, "overLong", d.OverLongLines, "maxLineBytes", ss.s.cfg.MaxLineBytes,
			"note", "a line exceeded the per-line bound, which no flag raises: the target is emitting one enormous line (a runaway label value, or no newline)")
	}
	if d.TruncatedLines != 0 {
		args = append(args, "truncated", d.TruncatedLines)
	}
	if d.DuplicateLabels != 0 {
		args = append(args, "duplicateLabels", d.DuplicateLabels)
	}
	if d.TooManyLabels != 0 {
		args = append(args, "tooManyLabels", d.TooManyLabels)
	}
	if abortErr != nil {
		args = append(args, "error", abortErr)
	}
	ss.s.warnOnce(msg+":"+ss.warnKey, msg, args...)
}

// reportBadExemplars counts a scrape's unparseable exemplars, apart from
// malformed: that metric means data was dropped, and these samples were exported.
func (ss *scrapeSession) reportBadExemplars(n int) {
	if n == 0 {
		return
	}
	obs.ScrapeExemplarsMalformed.WithLabelValues(ss.pipeline).Add(float64(n))
	ss.s.warnOnce("exemplars:"+ss.warnKey, "scrape had malformed exemplars (samples exported without them)",
		"target", ss.what, "exemplars", n, "samples", ss.samples)
}

// parseAndExport streams one scrape body through the filter and the converter
// into cb, exporting chunks as they fill, and returns the number of samples
// parsed. `what` doubles as the warnOnce key, so it must be stable, as the
// kubelet endpoints' URLs are.
func (s *Scraper) parseAndExport(ctx context.Context, body io.Reader, openMetrics, withExemplars bool, cb chunker, pipeline, what string) (int, error) {
	return s.parseAndExportFiltered(ctx, body, openMetrics, withExemplars, cb, pipeline, what, what, nil)
}

// parseAndExportFiltered also applies a per-target relabel session (nil = none)
// and takes the target's warnOnce key.
func (s *Scraper) parseAndExportFiltered(ctx context.Context, body io.Reader, openMetrics, withExemplars bool, cb chunker, pipeline, what, warnKey string, relabel *relabelFilter) (int, error) {
	ss := s.newScrapeSession(ctx, cb, pipeline, what, warnKey, relabel, false)
	defer ss.reportDropped()
	parser := promparse.Get(promparse.Options{MaxLineBytes: s.cfg.MaxLineBytes, OpenMetrics: openMetrics, Exemplars: withExemplars})
	defer promparse.Put(parser)
	malformed, err := parser.Parse(body, ss.accept)
	// Read before Put hands the parser to the next scrape, and on the abort path
	// too.
	ss.reportBadExemplars(parser.MalformedExemplars())
	ss.detail = parser.MalformedDetail()
	if err != nil {
		ss.salvage()
		ss.reportMalformed("aborted scrape had malformed lines", malformed+ss.conv.malformed, err)
		return ss.samples, err
	}
	// Deferred, so a failing finish or export cannot swallow it and it includes
	// what finish adds to the converter's count.
	defer func() { ss.reportMalformed("scrape had malformed lines", malformed+ss.conv.malformed, nil) }()
	if err := ss.conv.finish(); err != nil {
		return ss.samples, err
	}
	if ss.cb.count() > 0 {
		if err := ss.export(); err != nil {
			return ss.samples, err
		}
	}
	return ss.samples, nil
}

// scrapeProto runs the protobuf front; only the targets pipeline uses it.
func (s *Scraper) scrapeProto(ctx context.Context, body io.Reader, cb chunker, relabel *relabelFilter, what, warnKey string) (int, error) {
	ss := s.newScrapeSession(ctx, cb, pipelineTargets, what, warnKey, relabel, true)
	defer ss.reportDropped()
	malformed, err := ss.parseProtoAndExport(body)
	ss.reportBadExemplars(ss.badExemplars)
	ss.reportMalformed("scrape had malformed proto families", malformed, nil)
	if err != nil {
		return ss.samples, err
	}
	if ss.cb.count() > 0 {
		return ss.samples, ss.export()
	}
	return ss.samples, nil
}
