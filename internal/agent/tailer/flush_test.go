// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

func TestEnrichedRecords(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.Chain.Enrich = true
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir,
		`2026-07-05T10:00:00Z stdout F {"@t":"2026-01-02T03:04:05Z","level":"error","traceid":"0af7651916cd43dd8448eb211c80319c","msg":"boom"}`,
		"2026-07-05T10:00:01Z stdout F plain line",
	)
	testsupport.WaitFor(t, "2 log records", func() bool { return len(exp.get()) == 2 })

	lr, ok := exp.record(0)
	if !ok {
		t.Fatal("record 0 missing")
	}
	if lr.SeverityNumber() != plog.SeverityNumberError || lr.SeverityText() != "error" {
		t.Errorf("severity = %v %q", lr.SeverityNumber(), lr.SeverityText())
	}
	if !lr.Timestamp().AsTime().Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Errorf("timestamp = %v; want the line's own", lr.Timestamp().AsTime())
	}
	if lr.TraceID().IsEmpty() {
		t.Error("trace id not set")
	}

	lr, ok = exp.record(1)
	if !ok {
		t.Fatal("record 1 missing")
	}
	if !lr.Timestamp().AsTime().Equal(time.Date(2026, 7, 5, 10, 0, 1, 0, time.UTC)) {
		t.Errorf("plain-line timestamp = %v; want the CRI one", lr.Timestamp().AsTime())
	}
	if lr.SeverityNumber() != plog.SeverityNumberUnspecified {
		t.Errorf("plain-line severity = %v", lr.SeverityNumber())
	}
}

func TestFileAttributes(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.FileAttributes = true
	stop := startTailer(t, tl)
	defer stop()

	line0 := `2026-07-05T10:00:00Z stdout F hello`
	writeLog(t, dir, line0, `2026-07-05T10:00:01Z stdout F world`)
	testsupport.WaitFor(t, "2 records", func() bool { return len(exp.get()) == 2 })

	// log.file.position is where the record's first physical line starts.
	for i, want := range []int64{0, int64(len(line0) + 1)} {
		lr, ok := exp.record(i)
		if !ok {
			t.Fatalf("record %d missing", i)
		}
		if name, ok := lr.Attributes().Get("log.file.name"); !ok || name.Str() != logName {
			t.Errorf("record %d log.file.name = %v, want %s", i, name.AsRaw(), logName)
		}
		if pos, ok := lr.Attributes().Get("log.file.position"); !ok || pos.Int() != want {
			t.Errorf("record %d log.file.position = %v, want %d", i, pos.AsRaw(), want)
		}
	}
}

// Groups come out in the order their first record went in, whether or not its line
// lifted attributes.
func TestFlushGroupsInFirstRecordOrder(t *testing.T) {
	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: logattrs.TargetResource},
		{Key: "lib", Attribute: "lib", Target: logattrs.TargetScope},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl, first := benchTailer(t, Config{Chain: logchain.Config{LogAttrs: ex}})
	exp := &fakeExporter{}
	tl.cfg.Exporter = exp
	files := benchFiles(tl, first, 2)
	for _, l := range []struct {
		file int
		body string
	}{
		{1, `{"tenant":"a"}`},
		{0, `one`},
		{0, `{"lib":"x"}`},
		{1, `two`},
		{0, `three`},
		{1, `{"tenant":"a","lib":"x"}`},
		{0, `{"tenant":"a"}`},
		{0, `{"lib":"x","n":2}`},
		{1, `{"tenant":"a","n":2}`},
		{1, `four`},
	} {
		feedOne(tl, files[l.file], "2026-07-05T10:00:00Z stdout F "+l.body)
	}
	tl.flush(context.Background())

	var got [][]string
	for _, rl := range exp.full[0].ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			var bodies []string
			for _, lr := range sl.LogRecords().All() {
				bodies = append(bodies, lr.Body().Str())
			}
			got = append(got, bodies)
		}
	}
	want := [][]string{
		{`{"tenant":"a"}`, `{"tenant":"a","n":2}`},
		{`one`, `three`},
		{`{"lib":"x"}`, `{"lib":"x","n":2}`},
		{`two`, `four`},
		{`{"tenant":"a","lib":"x"}`},
		{`{"tenant":"a"}`},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("groups = %q, want %q", got, want)
	}
}

func TestLogAttrsGrouping(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: logattrs.TargetResource},
		{Key: "req", Target: logattrs.TargetLog},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogAttrs = ex
	stop := startTailer(t, tl)
	defer stop()

	// The tenant is a resource attribute, so A and B land in separate ResourceLogs.
	writeLog(t, dir,
		`2026-07-05T10:00:00Z stdout F {"tenant":"a","req":"r1"}`,
		`2026-07-05T10:00:01Z stdout F {"tenant":"b","req":"r2"}`,
		`2026-07-05T10:00:02Z stdout F {"tenant":"a","req":"r3"}`,
		`2026-07-05T10:00:03Z stdout F plain line`,
	)
	testsupport.WaitFor(t, "4 records", func() bool { return len(exp.get()) == 4 })

	exp.mu.Lock()
	tenantCounts := map[string]int{}
	for _, ld := range exp.full {
		for i := 0; i < ld.ResourceLogs().Len(); i++ {
			rl := ld.ResourceLogs().At(i)
			tenant := "<none>"
			if v, ok := rl.Resource().Attributes().Get("tenant.id"); ok {
				tenant = v.Str()
			}
			n := 0
			for j := 0; j < rl.ScopeLogs().Len(); j++ {
				n += rl.ScopeLogs().At(j).LogRecords().Len()
			}
			tenantCounts[tenant] += n
		}
	}
	exp.mu.Unlock() // record() below locks exp.mu itself
	if tenantCounts["a"] != 2 || tenantCounts["b"] != 1 || tenantCounts["<none>"] != 1 {
		t.Errorf("tenant record counts = %+v", tenantCounts)
	}
	lr, ok := exp.record(0)
	if !ok {
		t.Fatal("record 0 missing")
	}
	if v, ok := lr.Attributes().Get("req"); !ok || v.Str() != "r1" {
		t.Errorf("req attribute = %v", v.AsRaw())
	}
}

// The tailer's wiring of logchain.Resolver: metric values, labels and rule keys resolve
// record attributes first, then resource attributes.
func TestMetricResolverRecordAndResourceAttrs(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)

	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "dur", Attribute: "req.ms"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogAttrs = ex

	// The value comes from a record attribute, the label from a resource attribute.
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "req_ms_total", Type: metrics.CounterType, Value: "req.ms",
		Labels: []string{"pod=$k8s.pod.name"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogMetrics = set

	// A drop rule keyed on the record attribute.
	tl.cfg.Chain.Rules = mustLineFilter(t, []logline.LineRule{
		{Action: "drop", Match: []string{"req.ms=13"}},
	})

	dropped := obs.LogRulesDropped.Value()
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir,
		timeNowCRI()+` stdout F {"dur": 40, "msg": "a"}`,
		timeNowCRI()+` stdout F {"dur": 13, "msg": "unlucky"}`,
		timeNowCRI()+` stdout F {"dur": 2, "msg": "b"}`,
	)
	testsupport.WaitFor(t, "2 kept records", func() bool { return len(exp.get()) == 2 })
	testsupport.WaitFor(t, "1 rule-dropped record", func() bool { return obs.LogRulesDropped.Value()-dropped == 1 })

	// Metrics run before the rules, so all three lines count: 40+13+2.
	testsupport.WaitFor(t, "metric sum 55", func() bool { return countMetric(t, set, "req_ms_total") == 55 })

	expm := &capMetricsExporter{}
	if err := set.Export(t.Context(), expm, 0); err != nil {
		t.Fatal(err)
	}
	if !expm.hasLabel("req_ms_total", "pod", "pod1") {
		t.Fatal("label pod=pod1 (resource attribute) not resolved")
	}
}

func (c *capMetricsExporter) hasLabel(name, key, val string) bool {
	for _, md := range c.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					if m.Name() != name {
						continue
					}
					dps := m.Sum().DataPoints()
					for l := 0; l < dps.Len(); l++ {
						if v, ok := dps.At(l).Attributes().Get(key); ok && v.Str() == val {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func mustLineFilter(t *testing.T, rules []logline.LineRule) *logline.LineFilter {
	t.Helper()
	f, err := logline.NewLineFilter(rules)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// Offsets advance past dropped lines, so a restart does not re-read them, and log metrics
// still see every line.
func TestRulesDrop(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.statusEvery = 30 * time.Millisecond
	tl.cfg.Chain.Enrich = true
	tl.cfg.Chain.Rules = mustLineFilter(t, []logline.LineRule{
		{Action: "drop", Match: []string{"__severity__=debug"}},
	})
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "lines_total", Type: metrics.CounterType, Value: "1",
		MatchRegexp: []string{"__line__=."},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogMetrics = set
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir,
		timeNowCRI()+" stdout F level=debug noisy detail",
		timeNowCRI()+" stdout F level=info kept one",
		timeNowCRI()+" stdout F level=debug more noise",
		timeNowCRI()+" stdout F level=error kept two",
	)
	testsupport.WaitFor(t, "2 kept records", func() bool { return len(exp.get()) == 2 })
	got := exp.get()
	if got[0] != "level=info kept one" || got[1] != "level=error kept two" {
		t.Fatalf("kept records = %q", got)
	}

	testsupport.WaitFor(t, "metric count 4", func() bool { return countMetric(t, set, "lines_total") == 4 })

	tl2 := tl // status is published by the running tailer
	testsupport.WaitFor(t, "offsets committed past dropped lines", func() bool {
		for _, fs := range tl2.Status() {
			if fs.Lag == 0 && fs.Committed > 0 {
				return true
			}
		}
		return false
	})
}

// A batch whose every record is dropped exports nothing but still commits.
func TestRulesAllDropped(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.statusEvery = 30 * time.Millisecond
	tl.cfg.Chain.Rules = mustLineFilter(t, []logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=."}},
	})
	stop := startTailer(t, tl)
	defer stop()

	rateLines(t, dir, 0, 5)
	testsupport.WaitFor(t, "offsets committed with everything dropped", func() bool {
		for _, fs := range tl.Status() {
			if fs.Committed > 0 && fs.Lag == 0 {
				return true
			}
		}
		return false
	})
	if n := len(exp.get()); n != 0 {
		t.Fatalf("exported %d records, want 0", n)
	}
}

func TestRulesSample(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.Chain.Rules = mustLineFilter(t, []logline.LineRule{
		{Action: "keep", MatchRegexp: []string{"__line__=chatty"}, Sample: 0.5},
	})
	stop := startTailer(t, tl)
	defer stop()

	lines := make([]string, 0, 21)
	for i := range 20 {
		lines = append(lines, fmt.Sprintf("%s stdout F chatty %02d", timeNowCRI(), i))
	}
	lines = append(lines, timeNowCRI()+" stdout F normal line")
	writeLog(t, dir, lines...)

	testsupport.WaitFor(t, "10 sampled + 1 unmatched", func() bool { return len(exp.get()) == 11 })
	got := exp.get()
	if got[len(got)-1] != "normal line" {
		t.Fatalf("unmatched line missing: %q", got)
	}
}

func countMetric(t *testing.T, set *metrics.DynamicMetricSet, name string) float64 {
	t.Helper()
	exp := &capMetricsExporter{}
	if err := set.Export(t.Context(), exp, 0); err != nil {
		t.Fatal(err)
	}
	return exp.total(name)
}

// capMetricsExporter deep-copies payloads: Export reuses its payload after each call.
type capMetricsExporter struct{ md []pmetric.Metrics }

func (c *capMetricsExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	cp := pmetric.NewMetrics()
	md.CopyTo(cp)
	c.md = append(c.md, cp)
	return nil
}

func (c *capMetricsExporter) total(name string) float64 {
	var sum float64
	for _, md := range c.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					if ms.At(k).Name() != name || ms.At(k).Type() != pmetric.MetricTypeSum {
						continue
					}
					dps := ms.At(k).Sum().DataPoints()
					for d := 0; d < dps.Len(); d++ {
						sum += dps.At(d).DoubleValue()
					}
				}
			}
		}
	}
	return sum
}

// One file's records span several ResourceLogs; on a failed flush they must rewind and
// ship again together.
func TestLogAttrsGroupsRewindOnFailedFlush(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: logattrs.TargetResource},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogAttrs = ex

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		`2026-07-05T10:00:00Z stdout F {"tenant":"a","msg":"ra1"}`,
		`2026-07-05T10:00:01Z stdout F {"tenant":"b","msg":"rb1"}`,
		`2026-07-05T10:00:02Z stdout F {"tenant":"a","msg":"ra2"}`,
	)
	tl.scanDir(nil, false)

	exp.fail = 3 // the first flush fails
	tl.sweep(ctx, true)
	tl.flush(ctx)

	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	got := exp.get()
	for _, want := range []string{"ra1", "rb1", "ra2"} {
		found := false
		for _, g := range got {
			if strings.Contains(g, want) {
				found = true
			}
		}
		if !found {
			t.Fatalf("AT-LEAST-ONCE VIOLATED: %q lost after a failed flush of attribute-split groups; exported = %v", want, got)
		}
	}
}

// A candidate naming a dead segment id must move neither the tail checkpoint nor a live
// segment.
func TestDeadSegmentCandidateCommitsNothing(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	f := &file{path: filepath.Join(dir, logName), committed: 7,
		source: &compiledSource{name: "containers", containerd: true}}
	f.readPos = 42
	tl.newPipeline(f) // issues tail id 1
	deadSeg := f.tail
	f.newTail() // the old id is now dead

	inf := &batchInfo{
		cands: map[*file]map[int]int64{f: {deadSeg: 100}},
		highs: map[*file]map[int]int64{f: {deadSeg: 100}},
	}
	tl.commitBatch(inf)
	if f.frontier() != 7 {
		t.Fatalf("dead-segment candidate applied to the tail: committed = %d, want 7", f.frontier())
	}
	if len(f.segments) != 0 {
		t.Fatalf("dead-segment candidate materialized a segment: %v", f.segments)
	}

	// failBatch rewinds every batched file, including one whose only candidate is dead: a
	// rewind is idempotent.
	f.readPos = 99 // read ahead of committed
	tl.failBatch(inf, errors.New("boom"))
	if f.readPos != f.frontier() {
		t.Fatalf("failBatch did not rewind the dead-segment file: readPos=%d committed=%d", f.readPos, f.frontier())
	}
}

// While another stream's group is buffered, the watermark clamp withholds a delivered
// record's commit. It must be offered again once the group resolves (file.exportedHighs),
// or committed stays below readPos for good: a phantom lag, a held fd and duplicates after
// a restart.
func TestWithheldCommitReleasedOnceGroupResolves(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveMultilineTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	start, rest := panicLines()
	writeLog(t, dir, append(start, rest...)...)
	tl.scanDir(nil, false)

	deadline := time.Now().Add(5 * time.Second)
	path := filepath.Join(dir, logName)
	for time.Now().Before(deadline) {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		f := tl.files[path]
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if f != nil && f.frontier() == st.Size() {
			return // exported or accounted
		}
		time.Sleep(20 * time.Millisecond)
	}
	f := tl.files[path]
	t.Fatalf("checkpoint frozen below file size: committed=%d readPos=%d (withheld high never re-offered)",
		f.frontier(), f.readPos)
}

func TestScrubRedactsExportedBodies(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	scr, err := logscrub.New(logscrub.Config{Builtin: []string{"defaults"}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.Scrub = scr

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F calling with Authorization: Bearer secret.token.here done",
		"2026-07-05T10:00:01Z stdout F nothing sensitive",
		`2026-07-05T10:00:02Z stdout F {"X-Auth-Token":["hunter2","b"],"user":"bob"}`)
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 3 }, "records exported")

	got := exp.get()
	if !strings.Contains(got[0], "Bearer [REDACTED]") || strings.Contains(got[0], "secret.token.here") {
		t.Fatalf("body not scrubbed: %q", got[0])
	}
	if got[1] != "nothing sensitive" {
		t.Fatalf("innocuous body changed: %q", got[1])
	}
	if want := `{"X-Auth-Token":["[REDACTED]"],"user":"bob"}`; got[2] != want {
		t.Fatalf("list body = %q, want %q", got[2], want)
	}
}

// A batch the collector will never accept must be dropped and counted: retrying it would
// stop log shipping for the whole node, since one goroutine serves every file.
func TestPermanentRejectionDropsAndKeepsShipping(t *testing.T) {
	before := obs.LogPermanentDropped.Value()
	beforeEntries := obs.LogEntries.Value()
	beforeFailures := obs.LogExportFailures.Value()
	dir := t.TempDir()
	exp := &fakeExporter{permanentN: 1} // the first batch is rejected for good
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, `2026-07-05T10:00:00Z stdout F poison`)
	testsupport.WaitFor(t, "the permanently rejected batch to be dropped and counted", func() bool { return obs.LogPermanentDropped.Value() > before })

	writeLines(t, filepath.Join(dir, logName), `2026-07-05T10:00:01Z stdout F after`)
	testsupport.WaitFor(t, "later lines to ship after the drop", func() bool {
		return slices.Contains(exp.get(), "after")
	})

	// Its offsets advanced, so it was not sent again.
	for _, r := range exp.get() {
		if r == "poison" {
			t.Fatal("the permanently rejected record was re-exported; its offsets did not advance")
		}
	}

	// Only "after" was exported, so only it counts as an entry.
	if got := obs.LogEntries.Value() - beforeEntries; got != 1 {
		t.Errorf("kubescrape_log_entries_total moved by %v; want 1 — the dropped record was counted as exported", got)
	}
	if got := obs.LogExportFailures.Value() - beforeFailures; got != 0 {
		t.Errorf("kubescrape_log_export_failures_total moved by %v; want 0 — nothing was rewound", got)
	}
}

// A group can join across a replay that the byte budget interrupted. Committing that
// segment's `to` would retire it over lines nobody has fed.
func TestTraversedSegmentsAreNotClaimedWhileUnfed(t *testing.T) {
	sg := &segment{id: 1, committed: 100, to: 5000}
	f := &file{ledger: ledger{segments: []*segment{sg}, tail: 2}}
	e := entry{file: f, start: pos{seg: 1, off: 4000}, end: pos{seg: 2, off: 80}}

	// Interrupted: segment 1 still owes [committed, to).
	cands := map[*file]map[int]int64{}
	proposeCandidates(cands, e)
	if off, ok := cands[f][1]; ok {
		t.Errorf("claimed segment 1 through %d while its range was still unfed; committing it retires the segment over unread lines", off)
	}
	if cands[f][2] != 80 {
		t.Errorf("the entry's own end must still commit, got %d", cands[f][2])
	}

	// Fed: every owed line is live, so the entry covers the segment.
	sg.fed = true
	cands = map[*file]map[int]int64{}
	proposeCandidates(cands, e)
	if cands[f][1] != 5000 {
		t.Errorf("a fed traversed segment must be proposed complete, got %d", cands[f][1])
	}

	// The gate is per segment: the file-level segmentsFed is false for the whole replay
	// pass, and a claim dropped at flush time is never made again.
	f.segmentsFed = false
	cands = map[*file]map[int]int64{}
	proposeCandidates(cands, e)
	if cands[f][1] != 5000 {
		t.Errorf("a fed segment was not claimed during a replay pass (segmentsFed false), got %d; nothing re-offers it, so the segment can never retire", cands[f][1])
	}
}

// Withheld commits are remembered per segment. One maximum per file would forget an older
// segment's delivered high, leaving that segment never retired: its fd and checkpoint
// entry held for good.
func TestWithheldCommitsAreRememberedPerSegment(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	f := &file{path: filepath.Join(dir, logName), committed: 0,
		source: &compiledSource{name: "containers", containerd: true}}
	tl.newPipeline(f)
	oldSeg := f.tail
	f.segments = append(f.segments, &segment{id: oldSeg, committed: 10, to: 100, fed: true})
	f.newTail()
	newSeg := f.tail

	// Both segments have highs that were delivered while the clamp held their candidates
	// back.
	inf := &batchInfo{
		cands: map[*file]map[int]int64{f: {oldSeg: 10, newSeg: 0}},
		highs: map[*file]map[int]int64{f: {oldSeg: 100, newSeg: 50}},
	}
	tl.advanceBatch(inf)

	if got := f.exportedHighs[oldSeg]; got != 100 {
		t.Errorf("the OLDER segment's withheld high was forgotten: exportedHighs[%d] = %d, want 100 "+
			"(it can never retire, so its fd and checkpoint entry leak)", oldSeg, got)
	}
	if got := f.exportedHighs[newSeg]; got != 50 {
		t.Errorf("the newer segment's withheld high was forgotten: exportedHighs[%d] = %d, want 50", newSeg, got)
	}
}

// A log-derived metric lands on the same OTLP resource as the records it counts, lifted
// resource attributes included. Lines lifting different values bind two distinct
// resources.
func TestLogMetricResourceCarriesLiftedResourceAttrs(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: "resource"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogAttrs = ex

	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Chain.LogMetrics = set

	stop := startTailer(t, tl)
	defer stop()
	writeLog(t, dir,
		timeNowCRI()+` stdout F {"tenant": "acme", "msg": "a"}`,
		timeNowCRI()+` stdout F {"tenant": "globex", "msg": "b"}`,
	)
	testsupport.WaitFor(t, "both records exported", func() bool { return len(exp.get()) == 2 })
	testsupport.WaitFor(t, "both lines counted", func() bool { return countMetric(t, set, "lines_total") == 2 })

	expm := &capMetricsExporter{}
	if err := set.Export(t.Context(), expm, 0); err != nil {
		t.Fatal(err)
	}
	// One bound resource per group, not per file.
	got := map[string]bool{}
	for _, md := range expm.md {
		rms := md.ResourceMetrics()
		for i := range rms.Len() {
			if v, ok := rms.At(i).Resource().Attributes().Get("tenant.id"); ok {
				got[v.Str()] = true
			}
		}
	}
	for _, want := range []string{"acme", "globex"} {
		if !got[want] {
			t.Errorf("no log-metric resource carries tenant.id=%q; the metric's resource omits the "+
				"line-lifted attributes its records were grouped by (got %v)", want, got)
		}
	}
}

// A candidate in a newer segment than the watermark's is withheld: the buffered bytes
// precede it in stream order, and committing past them would lose the middle of the record
// in a crash.
func TestCandidateInANewerSegmentThanTheWatermarkIsWithheld(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	f := &file{
		path:        filepath.Join(dir, logName),
		source:      &compiledSource{name: "containers", containerd: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[f.path] = f

	// Segment 1: one P fragment, so stage 1 holds an open run.
	l1 := timeNowCRI() + " stdout P frag-a"
	end1 := int64(len(l1) + 1)
	tl.feedLine(ctx, f, l1, 0, end1, time.Now())

	// A rename rotation carries the pipeline, records the old tail as a segment and issues
	// a fresh tail id.
	tl.reopen(ctx, f, true, true)

	// Segment 2: the run continues at offset 0.
	l2 := timeNowCRI() + " stdout P frag-b"
	end2 := int64(len(l2) + 1)
	tl.feedLine(ctx, f, l2, 0, end2, time.Now())
	// The other stream's complete line is a commit candidate here, while the watermark is
	// in the old segment.
	l3 := timeNowCRI() + " stderr F done"
	end3 := end2 + int64(len(l3)+1)
	tl.feedLine(ctx, f, l3, end2, end3, time.Now())

	tl.flush(ctx)

	if f.frontier() != 0 {
		t.Fatalf("committed = %d, want 0: the checkpoint advanced past frag-b, still buffered at [0,%d) "+
			"of the new inode — a crash here loses the middle of the joined record", f.frontier(), end2)
	}
	if f.exportedHighs[f.tail] != end3 {
		t.Fatalf("exportedHighs = %v, want the withheld high %d re-offered at the next flush "+
			"(without it `committed` never catches up: the fd is pinned and the lag gauges show phantom backlog)",
			f.exportedHighs, end3)
	}
}

// A rewind keeps the tail id and restarts at `committed`, from where an in-place
// truncate-and-rewrite goes undetected. So it must drop the withheld highs, or one of them
// commits the replacement past bytes never exported.
func TestARewoundFilesWithheldHighsCannotCommitReplacementBytes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	f := &file{
		path:        filepath.Join(dir, logName),
		source:      &compiledSource{name: "containers", containerd: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[f.path] = f

	// An open P run at offset 0 pins every commit at 0 while the other stream's entries
	// are delivered.
	hold := timeNowCRI() + " stdout P frag"
	off := int64(len(hold) + 1)
	tl.feedLine(ctx, f, hold, 0, off, time.Now())
	for i := range 10 {
		l := fmt.Sprintf("%s stderr F line-%d", timeNowCRI(), i)
		end := off + int64(len(l)+1)
		tl.feedLine(ctx, f, l, off, end, time.Now())
		off = end
	}
	tl.flush(ctx)
	if f.frontier() != 0 {
		t.Fatalf("precondition: committed = %d, want 0 (the open P run should clamp every commit)", f.frontier())
	}
	high := f.exportedHighs[f.tail]
	if high != off {
		t.Fatalf("precondition: exportedHighs = %v, want the withheld high %d", f.exportedHighs, off)
	}
	tailBefore := f.tail

	// The next batch fails all three attempts, so the file rewinds to 0 and the pipeline
	// is purged.
	exp.fail = 3
	blip := timeNowCRI() + " stderr F blip"
	tl.feedLine(ctx, f, blip, off, off+int64(len(blip)+1), time.Now())
	tl.flush(ctx)
	if f.tail != tailBefore {
		t.Fatalf("a rewind issued a fresh tail id (%d -> %d); this test's premise is that it does NOT, "+
			"which is what leaves a stale high live against the reused id", tailBefore, f.tail)
	}
	if len(f.exportedHighs) != 0 {
		t.Fatalf("exportedHighs = %v after a rewind, want empty: every one of those positions lies above "+
			"`committed`, so the re-read re-proposes them — keeping them buys nothing and lets a replacement's "+
			"checkpoint jump to %d", f.exportedHighs, high)
	}

	// The file is truncated and rewritten shorter. readPos is 0, so nothing detects the
	// swap.
	repl := timeNowCRI() + " stderr F replacement"
	replEnd := int64(len(repl) + 1)
	tl.feedLine(ctx, f, repl, 0, replEnd, time.Now())
	tl.flush(ctx)

	if f.frontier() > replEnd {
		t.Fatalf("committed = %d for a %d-byte replacement whose only exported line ends at %d: the withheld "+
			"high %d survived the rewind and committed bytes nothing ever exported. A restart resumes past "+
			"them — mid-line, so the next record is torn — and every loss counter stays flat",
			f.frontier(), replEnd, replEnd, high)
	}
	if f.frontier() != replEnd {
		t.Fatalf("committed = %d, want %d: the replacement's own delivered line did not commit", f.frontier(), replEnd)
	}
}
