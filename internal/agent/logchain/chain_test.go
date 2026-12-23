// SPDX-License-Identifier: MIT

package logchain

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/enrich"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// testProducer is a minimal Producer: one group, created lazily so the tests
// can see whether Dest was consulted for a dropped record.
type testProducer struct {
	ld    plog.Logs
	sl    plog.ScopeLogs
	built bool
	// severity stands in for a producer's own (journald's PRIORITY, an event's Type).
	severity string
	body     string
	// ts stands in for the producer's timestamp, which a zone-less one on the line loses
	// to.
	ts      pcommon.Timestamp
	stamped int
}

func newTestProducer() *testProducer {
	return &testProducer{ld: plog.NewLogs()}
}

func (p *testProducer) Dest() plog.LogRecordSlice {
	if !p.built {
		p.sl = p.ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
		p.built = true
	}
	return p.sl.LogRecords()
}

func (p *testProducer) Stamp(lr plog.LogRecord) {
	p.stamped++
	lr.Body().SetStr(p.body)
	if p.severity != "" {
		lr.SetSeverityText(p.severity)
	}
	if p.ts != 0 {
		lr.SetTimestamp(p.ts)
	}
}

func (p *testProducer) records() int {
	n := 0
	rls := p.ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		sls := rls.At(i).ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			n += sls.At(j).LogRecords().Len()
		}
	}
	return n
}

func emptyRes() pcommon.Map { return pcommon.NewMap() }

func dropFilter(t *testing.T, rules []logline.LineRule) *logline.LineFilter {
	t.Helper()
	f, err := logline.NewLineFilter(rules)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// A record the rules reject must not consult Dest: the tailer builds a ResourceLogs on
// demand, so an all-dropped file would export a record-less resource.
func TestDroppedRecordNeverTouchesDest(t *testing.T) {
	c := NewChain[string](Config{
		Rules: dropFilter(t, []logline.LineRule{{Action: "drop", Match: []string{"__severity__=debug"}}}),
	}, false)
	p := newTestProducer()
	p.severity, p.body = "DEBUG", "a debug line"

	if kept := c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}); kept {
		t.Fatal("Emit kept a record the rules drop")
	}
	if p.built {
		t.Error("a dropped record materialised a resource group")
	}
	if p.records() != 0 {
		t.Errorf("payload carries %d records after a drop", p.records())
	}
	if p.stamped != 1 {
		t.Errorf("Stamp called %d times, want exactly 1 (a dropped record is still built, in the scratch)", p.stamped)
	}

	// The scratch must be clean: a leftover dropped record would move across too.
	p.severity, p.body = "ERROR", "an error line"
	if kept := c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}); !kept {
		t.Fatal("Emit dropped a record the rules keep")
	}
	if p.records() != 1 {
		t.Fatalf("payload carries %d records, want exactly 1 (the drop must not ride along)", p.records())
	}
	if got := p.sl.LogRecords().At(0).Body().Str(); got != "an error line" {
		t.Errorf("record body = %q, want the kept line", got)
	}
}

// Log metrics observe every record, including ones the rules drop: an error count must not
// fall to zero because the error lines stopped shipping.
func TestMetricsObserveDroppedRecords(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	c := NewChain[string](Config{
		LogMetrics: set,
		Rules:      dropFilter(t, []logline.LineRule{{Action: "drop", Match: []string{"__severity__=debug"}}}),
	}, false)
	p := newTestProducer()
	p.severity, p.body = "DEBUG", "a debug line"
	if c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}) {
		t.Fatal("Emit kept a dropped record")
	}
	var exp captureMetrics
	if err := set.Export(context.Background(), &exp, 0); err != nil {
		t.Fatal(err)
	}
	if exp.points == 0 {
		t.Fatal("a dropped record was not observed by log metrics: rules run AFTER metrics for exactly this reason")
	}
}

// Rules run after enrichment, so __severity__ selects on the enriched severity.
func TestRulesSeeTheEnrichedSeverity(t *testing.T) {
	c := NewChain[string](Config{
		Enrich: true,
		Rules:  dropFilter(t, []logline.LineRule{{Action: "drop", Match: []string{"__severity__=error"}}}),
	}, false)
	p := newTestProducer()
	p.body = `{"level":"error","msg":"boom"}`
	if c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}) {
		t.Fatal("a line whose ENRICHED severity is error was kept: the rules ran before enrichment")
	}
}

// Pod rules run before the global chain: a pod drop is final, a pod keep still has to pass
// the global rules.
func TestPodRulesRunBeforeTheGlobalChain(t *testing.T) {
	global := dropFilter(t, []logline.LineRule{{Action: "drop", MatchRegexp: []string{"__line__=noisy"}}})
	podDrop := dropFilter(t, []logline.LineRule{{Action: "drop", MatchRegexp: []string{"__line__=secret"}}})
	podKeep := dropFilter(t, []logline.LineRule{{Action: "keep", MatchRegexp: []string{"__line__=secret"}}})

	c := NewChain[string](Config{Rules: global}, false)
	p := newTestProducer()

	p.body = "a secret line"
	if c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k", PodRules: podDrop}) {
		t.Error("a pod drop was not final")
	}
	p.body = "a secret noisy line"
	if c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k", PodRules: podKeep}) {
		t.Error("a pod keep bypassed the global rules")
	}
	p.body = "a secret quiet line"
	if !c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k", PodRules: podKeep}) {
		t.Error("a pod keep that also passes the global rules was dropped")
	}
}

// Without rules a record is built straight into the destination: no scratch, no move.
func TestWithoutRulesRecordsAreBuiltInPlace(t *testing.T) {
	c := NewChain[string](Config{}, false)
	p := newTestProducer()
	p.body = "a line"
	if !c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}) {
		t.Fatal("Emit dropped a record with no rules configured")
	}
	if p.records() != 1 {
		t.Fatalf("payload carries %d records, want 1", p.records())
	}
}

// The tailer resolves against the file's base resource while lifted attributes are still
// pending. Without SetLifted one config would select differently per pipeline.
func TestLiftedResourceAttributesAreVisibleToRules(t *testing.T) {
	c := NewChain[string](Config{
		Rules: dropFilter(t, []logline.LineRule{{Action: "drop", Match: []string{"tenant=internal"}}}),
	}, false)
	p := newTestProducer()
	p.body = "a line"
	lifted := logattrs.Result{Resource: []logattrs.Attr{{Key: "tenant", Val: "internal"}}}
	if c.Emit(p, Input[string]{Body: p.body, Lifted: lifted, Resource: emptyRes(), BoundKey: "k"}) {
		t.Error("a rule keyed on a line-lifted RESOURCE attribute did not match it")
	}
	other := logattrs.Result{Resource: []logattrs.Attr{{Key: "tenant", Val: "customer"}}}
	if !c.Emit(p, Input[string]{Body: p.body, Lifted: other, Resource: emptyRes(), BoundKey: "k"}) {
		t.Error("a record whose lifted attribute does not match the drop rule was dropped")
	}
}

// Producers that must build their group before the record rely on Prune to remove the
// groups an all-dropped batch leaves empty.
func TestPruneRemovesEmptyGroups(t *testing.T) {
	ld := plog.NewLogs()
	empty := ld.ResourceLogs().AppendEmpty()
	empty.ScopeLogs().AppendEmpty()
	full := ld.ResourceLogs().AppendEmpty()
	full.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")

	Prune(ld)
	if ld.ResourceLogs().Len() != 1 {
		t.Fatalf("ResourceLogs = %d, want 1", ld.ResourceLogs().Len())
	}
	if got := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str(); got != "x" {
		t.Errorf("the surviving record is %q", got)
	}
}

// Enrichment counters are per record, like kubescrape_log_entries_total, so a rewind's
// re-read must not count again. Only the counting is suppressed: the re-read is enriched
// exactly as the first pass was.
func TestEnrichmentCountersSkipAnObservedRecord(t *testing.T) {
	c := NewChain[string](Config{Enrich: true}, false)
	p := newTestProducer()
	// A zone-less timestamp that loses to the producer's: LogEnrichTimeRejected counts it.
	ingest := time.Date(2026, 1, 2, 8, 4, 5, 0, time.UTC)
	p.body = "2026-01-02 03:04:05 INFO handled request"
	p.ts = pcommon.NewTimestampFromTime(ingest)

	enriched := obs.LogEnriched.WithLabelValues(enrich.FormatPattern).Value()
	rejected := obs.LogEnrichTimeRejected.Value()

	in := Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k"}
	if !c.Emit(p, in) {
		t.Fatal("Emit dropped the first pass's record")
	}
	// The same bytes again, as a rewind hands them back.
	in.Observed = true
	if !c.Emit(p, in) {
		t.Fatal("Emit dropped the re-read record")
	}

	if got := obs.LogEnriched.WithLabelValues(enrich.FormatPattern).Value() - enriched; got != 1 {
		t.Errorf("kubescrape_log_enriched_total{format=pattern} moved by %v for one record read twice, want 1: "+
			"a re-read multiplies the format decomposition of kubescrape_log_entries_total by the number of "+
			"attempts an outage spans", got)
	}
	if got := obs.LogEnrichTimeRejected.Value() - rejected; got != 1 {
		t.Errorf("kubescrape_log_enrich_time_rejected_total moved by %v for one record read twice, want 1", got)
	}

	if p.records() != 2 {
		t.Fatalf("payload carries %d records, want 2", p.records())
	}
	recs := p.sl.LogRecords()
	for i := 0; i < recs.Len(); i++ {
		lr := recs.At(i)
		if got := lr.Timestamp().AsTime(); !got.Equal(ingest) {
			t.Errorf("record %d: timestamp = %v, want the producer's %v", i, got, ingest)
		}
		if lr.SeverityNumber() != plog.SeverityNumberInfo {
			t.Errorf("record %d: severity = %v, want info — suppressing the COUNT must not suppress the enrichment",
				i, lr.SeverityNumber())
		}
	}
}

// captureMetrics counts the data points a DynamicMetricSet exports.
type captureMetrics struct{ points int }

func (c *captureMetrics) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.points += md.DataPointCount()
	return nil
}

// perRecordRules=false promises that no record carries its own rules. Emit copes when a
// producer breaks that, at an allocation per flush, so it must log the drift.
func TestBrokenPerRecordRulesPromiseIsReported(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	promiseWarn = logdedupe.Throttle{}

	c := NewChain[string](Config{}, false)
	p := newTestProducer()
	p.body = "a line"
	podKeep := dropFilter(t, []logline.LineRule{{Action: "keep", Match: []string{"__line__=~.*"}}})
	if !c.Emit(p, Input[string]{Body: p.body, Resource: emptyRes(), BoundKey: "k", PodRules: podKeep}) {
		t.Fatal("the upgraded chain dropped a record its pod rules kept")
	}
	if p.records() != 1 {
		t.Fatalf("payload carries %d records, want 1 — the upgrade must not lose the record", p.records())
	}
	if out := logged.String(); !strings.Contains(out, "no record would carry its own rules") {
		t.Fatalf("the broken promise was not reported:\n%s", out)
	}

	// Throttled: an agent flushes every few seconds.
	before := strings.Count(logged.String(), "no record would carry its own rules")
	for range 5 {
		c2 := NewChain[string](Config{}, false)
		c2.Emit(newTestProducer(), Input[string]{Body: "x", Resource: emptyRes(), BoundKey: "k", PodRules: podKeep})
	}
	if got := strings.Count(logged.String(), "no record would carry its own rules"); got != before {
		t.Fatalf("the drift was reported %d times inside one window, want %d", got, before)
	}
}
