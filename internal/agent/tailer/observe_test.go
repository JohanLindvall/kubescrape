// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/enrich"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// metricSum reads a log-derived counter's exported total.
type metricSum struct{ md []pmetric.Metrics }

func (c *metricSum) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	cp := pmetric.NewMetrics()
	md.CopyTo(cp)
	c.md = append(c.md, cp)
	return nil
}

func (c *metricSum) sum(name string) float64 {
	total := 0.0
	for _, md := range c.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					if m.Name() != name || m.Type() != pmetric.MetricTypeSum {
						continue
					}
					dps := m.Sum().DataPoints()
					// The last point: a counter's first export starts with synthetic zero
					// points that give rate() a baseline.
					if dps.Len() > 0 {
						total += dps.At(dps.Len() - 1).DoubleValue()
					}
				}
			}
		}
	}
	return total
}

// countingTailer adds a log-derived counter over every line and a drop rule, so one flush
// exercises both halves of the chain's observation.
func countingTailer(t *testing.T, dir string, exp *fakeExporter) (*Tailer, *metrics.DynamicMetricSet) {
	t.Helper()
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "log_lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=noise"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tl := driveTailer(dir, exp)
	tl.cfg.Chain.LogMetrics = set
	tl.cfg.Chain.Rules = rules
	return tl, set
}

// A failed export rewinds the file and the records are built again. Log metrics and
// rule-drop counts must not be multiplied by the rewinds of an outage. Delivery is at
// least once, observation once per record.
func TestTailerObservesOncePerRecordAcrossARewind(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 3} // exportWithRetry's whole budget: the batch rewinds
	tl, set := countingTailer(t, dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		timeNowCRI()+" stdout F keep one",
		timeNowCRI()+" stdout F noise two",
		timeNowCRI()+" stdout F keep three",
		timeNowCRI()+" stdout F noise four",
		timeNowCRI()+" stdout F keep five",
	)
	tl.scanDir(nil, false)
	dropped := obs.LogRulesDropped.Value()
	rewinds := obs.LogExportFailures.Value()
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 3 }, "the three kept records delivered")

	if got := obs.LogExportFailures.Value() - rewinds; got != 1 {
		t.Fatalf("precondition: want exactly one rewind, got %v", got)
	}
	if exp.attempts < 4 {
		t.Fatalf("precondition: want the batch re-sent after the rewind, attempts = %d", exp.attempts)
	}
	mexp := &metricSum{}
	if err := set.Export(ctx, mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("log_lines_total"); got != 5 {
		t.Errorf("log_lines_total = %v across a rewind, want 5 — the chain observes a "+
			"record once per DELIVERY, not once per pass over its bytes", got)
	}
	if got := obs.LogRulesDropped.Value() - dropped; got != 2 {
		t.Errorf("kubescrape_log_rules_dropped_total delta = %v, want 2: the two dropped "+
			"lines were re-counted when the rewind re-read them", got)
	}
}

// Suppressing the observation of a record that never went through the chain is worse than
// counting twice: it is silent.
//
// The rate limiter's verdict depends on the token bucket, so the pass after a rewind can
// admit a line that the first one dropped, below positions already reached. Observation is
// therefore remembered per entry, not up to a byte position.
//
// The test sets f.tokens by hand; RateLimit is too low for a refill to matter.
func TestRateDroppedLineAdmittedLaterIsStillObserved(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl, set := countingTailer(t, dir, exp)
	tl.cfg.RateLimit = 0.001 // no refill to speak of during the test
	tl.cfg.RateBurst = 3
	tl.cfg.RateDrop = true

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F keep one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // the bucket starts at the burst, so line 1 is admitted

	f := tl.files[filepath.Join(dir, logName)]
	if f == nil {
		t.Fatalf("the log file is not tracked: %v", tl.files)
	}
	dropped := obs.LogRulesDropped.Value()
	rateDropped := obs.LogRateLimited.WithLabelValues("drop").Value()

	f.tokens = 0
	writeLog(t, dir, timeNowCRI()+" stdout F keep two")
	tl.sweep(ctx, true) // no token: line 2 is dropped and never fed

	f.tokens = 1
	writeLog(t, dir, timeNowCRI()+" stdout F keep three")
	tl.sweep(ctx, true) // line 3 is admitted, past the dropped line

	if got := obs.LogRateLimited.WithLabelValues("drop").Value() - rateDropped; got != 1 {
		t.Fatalf("precondition: want exactly one rate-dropped line, got %v", got)
	}
	if len(tl.batch) != 2 {
		t.Fatalf("precondition: want lines 1 and 3 in the batch, got %v", bodies(tl))
	}

	exp.mu.Lock()
	exp.fail = 4 // exhaust exportWithRetry's budget: the file rewinds to 0
	exp.mu.Unlock()
	tl.flush(ctx)
	if f.frontier() != 0 {
		t.Fatalf("precondition: want a rewind to offset 0, committed = %d", f.frontier())
	}

	// The bucket is refilled, so the re-read admits the dropped line, at a position the
	// first pass had already passed.
	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	f.tokens = 3
	tl.sweep(ctx, true)
	tl.flush(ctx)

	delivered := exp.get()
	if len(delivered) != 3 {
		t.Fatalf("delivered %v, want all three lines", delivered)
	}
	mexp := &metricSum{}
	if err := set.Export(ctx, mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("log_lines_total"); got != 3 {
		t.Errorf("log_lines_total = %v for %d delivered records, want 3: the line the "+
			"first pass rate-DROPPED went through the chain for the first time on the "+
			"second pass, and a frontier covering it suppresses an observation that "+
			"never happened", got, len(delivered))
	}
	if got := obs.LogRulesDropped.Value() - dropped; got != 0 {
		t.Errorf("kubescrape_log_rules_dropped_total delta = %v, want 0 (no line matches "+
			"the drop rule here)", got)
	}
	// Everything is committed and cannot be re-read, so nothing is remembered: the set
	// must not grow with the file.
	if len(f.observed) != 0 {
		t.Errorf("%d observed identities retained after a full commit, want 0", len(f.observed))
	}
}

// An entry's identity is its byte range and its body: admitting or dropping an interior
// line gives a group a different body over the same range, and suppressing that second
// record would lose an observation.
func TestObservedIdentityIsPerEntryNotPerRange(t *testing.T) {
	f := &file{}
	f.tail = 1
	at := func(body string, start, end int64) entry {
		return entry{file: f, body: body, start: pos{seg: 1, off: start}, end: pos{seg: 1, off: end}}
	}
	first := at("panic: boom\ngoroutine 1 [running]:", 0, 60)
	f.observe(&first)

	if !f.alreadyObserved(first) {
		t.Fatal("the very entry that was observed is not recognised — an identity that " +
			"does not round-trip suppresses nothing at all")
	}
	// The same range, with one more line joined into the group.
	regrouped := at("panic: boom\nmain.main()\ngoroutine 1 [running]:", 0, 60)
	if f.alreadyObserved(regrouped) {
		t.Error("a DIFFERENT record over the same byte range was taken for the observed " +
			"one: its log metrics and its rules-drop would be lost")
	}
	// A truncation issues a fresh tail id: the bytes are new although the offsets repeat.
	next := first
	next.start.seg, next.end.seg = 2, 2
	if f.alreadyObserved(next) {
		t.Error("a later incarnation's entry was taken for the observed one")
	}
	// One byte off in either direction is a different entry.
	if f.alreadyObserved(at(first.body, 0, 61)) || f.alreadyObserved(at(first.body, 1, 60)) {
		t.Error("an entry over a different range was taken for the observed one")
	}
}

// End to end: a failed export keeps identities alive, and a truncation while the file is
// rewound to zero then reuses their byte ranges in the same segment. Only the body shows
// that the records are different.
func TestTruncatedFileIsObservedAgainAtTheSameOffsets(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 4} // exhaust the retry budget: the file rewinds
	tl, set := countingTailer(t, dir, exp)
	tl.cfg.FingerprintBytes = 0 // or the truncation is noticed and starts a new segment

	// Fixed width, unlike timeNowCRI, so the replacement lines land on exactly the same
	// ranges.
	ts := func() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z07:00") }
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		ts()+" stdout F keep one",
		ts()+" stdout F keep two",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	f := tl.files[filepath.Join(dir, logName)]
	if f == nil {
		t.Fatalf("the log file is not tracked: %v", tl.files)
	}
	if len(f.observed) != 2 {
		t.Fatalf("precondition: want the two rewound entries remembered, got %d", len(f.observed))
	}
	before := fileSize(t, filepath.Join(dir, logName))
	seg := f.tail

	if err := os.Truncate(filepath.Join(dir, logName), 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir,
		ts()+" stdout F keep AAA",
		ts()+" stdout F keep BBB",
	)
	if after := fileSize(t, filepath.Join(dir, logName)); after != before {
		t.Fatalf("precondition: the replacement lines must reuse the same byte ranges "+
			"(%d bytes, was %d)", after, before)
	}
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 2 }, "the post-truncation records")
	if f.tail != seg {
		t.Fatalf("precondition: this path must NOT issue a fresh segment id, or the "+
			"reused offsets are trivially distinguishable (%d -> %d)", seg, f.tail)
	}

	mexp := &metricSum{}
	if err := set.Export(ctx, mexp, 0); err != nil {
		t.Fatal(err)
	}
	// Two lines before the truncation, observed and then lost with it, and two after.
	if got := mexp.sum("log_lines_total"); got != 4 {
		t.Errorf("log_lines_total = %v, want 4: the replacement lines occupy the ranges "+
			"the rewound entries were observed under, and only their content says they "+
			"are different records", got)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// enrichedTotal sums kubescrape_log_enriched_total over the formats. In a healthy agent it
// equals kubescrape_log_entries_total.
func enrichedTotal() float64 {
	total := 0.0
	for _, format := range []string{
		enrich.FormatJSON, enrich.FormatLogfmt, enrich.FormatPattern,
		"none", // the label for a line enrich made nothing of
	} {
		total += obs.LogEnriched.WithLabelValues(format).Value()
	}
	return total
}

// Enrichment is counted in logenrich, below the chain, and must still count once per
// record: its total is read against kubescrape_log_entries_total, which counts deliveries.
func TestEnrichmentCountsOncePerRecordAcrossARewind(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 3} // exportWithRetry's whole budget: the batch rewinds
	tl := driveTailer(dir, exp)
	tl.cfg.Chain.Enrich = true

	tl.scanDir(tl.loadCheckpoints(), true)
	// Each body's zone-less timestamp loses to the CRI header's, which
	// kubescrape_log_enrich_time_rejected_total counts once per record.
	writeLog(t, dir,
		timeNowCRI()+" stdout F 2026-01-02 03:04:05 INFO one",
		timeNowCRI()+" stdout F 2026-01-02 03:04:06 INFO two",
		timeNowCRI()+" stdout F 2026-01-02 03:04:07 INFO three",
		timeNowCRI()+" stdout F 2026-01-02 03:04:08 INFO four",
		timeNowCRI()+" stdout F 2026-01-02 03:04:09 INFO five",
	)
	tl.scanDir(nil, false)
	enriched := enrichedTotal()
	rejected := obs.LogEnrichTimeRejected.Value()
	entries := obs.LogEntries.Value()
	rewinds := obs.LogExportFailures.Value()
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 5 }, "the five records delivered")

	if got := obs.LogExportFailures.Value() - rewinds; got != 1 {
		t.Fatalf("precondition: want exactly one rewind, got %v", got)
	}
	if exp.attempts < 4 {
		t.Fatalf("precondition: want the batch re-sent after the rewind, attempts = %d", exp.attempts)
	}
	if got := obs.LogEntries.Value() - entries; got != 5 {
		t.Fatalf("precondition: kubescrape_log_entries_total delta = %v, want 5", got)
	}

	if got := enrichedTotal() - enriched; got != 5 {
		t.Errorf("sum(kubescrape_log_enriched_total) delta = %v for 5 delivered records, want 5: "+
			"the rewind re-enriched the same records and counted them again, so the format "+
			"decomposition of kubescrape_log_entries_total reads as a multiple of it", got)
	}
	if got := obs.LogEnrichTimeRejected.Value() - rejected; got != 5 {
		t.Errorf("kubescrape_log_enrich_time_rejected_total delta = %v for 5 delivered records, want 5: "+
			"a refusal is a property of the record, so an operator cannot tell five displaced "+
			"timestamps from ten", got)
	}
}

// Scrubbing runs in Chain.Line, before the Input that carries Observed exists, so Line
// needs the flag too. The redaction is the same on both passes.
func TestScrubCountsOncePerRecordAcrossARewind(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 3} // exportWithRetry's whole budget: the batch rewinds
	tl := driveTailer(dir, exp)
	sc, err := logscrub.New(logscrub.Config{Rules: []logscrub.Rule{{Name: "rewind-probe", Regexp: `pin=\d+`}}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.Scrub = sc

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		timeNowCRI()+" stdout F login pin=1111",
		timeNowCRI()+" stdout F login pin=2222",
		timeNowCRI()+" stdout F login pin=3333",
	)
	tl.scanDir(nil, false)
	scrubbed := obs.LogScrubbed.WithLabelValues("rewind-probe").Value()
	rewinds := obs.LogExportFailures.Value()
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 3 }, "the three records delivered")

	if got := obs.LogExportFailures.Value() - rewinds; got != 1 {
		t.Fatalf("precondition: want exactly one rewind, got %v", got)
	}
	if exp.attempts < 4 {
		t.Fatalf("precondition: want the batch re-sent after the rewind, attempts = %d", exp.attempts)
	}
	for _, body := range exp.get() {
		if strings.Contains(body, "pin=") {
			t.Fatalf("a re-read record shipped unredacted: %q", body)
		}
	}
	if got := obs.LogScrubbed.WithLabelValues("rewind-probe").Value() - scrubbed; got != 3 {
		t.Errorf("kubescrape_log_scrubbed_total delta = %v for 3 delivered records, want 3: "+
			"the rewind re-scrubbed the same records and counted them again", got)
	}
}
