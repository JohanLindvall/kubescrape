// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func pushLogs(bodies map[string][]string) plog.Logs {
	ld := plog.NewLogs()
	for svc, lines := range bodies {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", svc)
		lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
		for _, b := range lines {
			lr := lrs.AppendEmpty()
			lr.Body().SetStr(b)
			lr.SetSeverityText("info")
		}
	}
	return ld
}

// Pushed logs run the operator's rules after enrichment: drops are counted,
// emptied groups are pruned, and the push is still acked.
func TestIngestedLogsRunTheRules(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=level=debug"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		Rules:    rules,
	})

	before := obs.LogRulesDropped.Value()
	ld := pushLogs(map[string][]string{
		"noisy": {"level=debug chatter", "level=debug more"},
		"web":   {"level=debug drop me", "level=error keep me"},
	})
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d, want 1", len(exp.logs))
	}
	got := exp.logs[0]
	if got.LogRecordCount() != 1 {
		t.Fatalf("records forwarded = %d, want 1", got.LogRecordCount())
	}
	if got.ResourceLogs().Len() != 1 {
		t.Fatalf("resources forwarded = %d, want 1 (noisy pruned)", got.ResourceLogs().Len())
	}
	if obs.LogRulesDropped.Value() != before+3 {
		t.Errorf("LogRulesDropped moved %v, want 3", obs.LogRulesDropped.Value()-before)
	}

	if err := grpcExportLogs(s, pushLogs(map[string][]string{"noisy": {"level=debug x"}})); err != nil {
		t.Fatalf("all-dropped push must still ack: %v", err)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("all-dropped push was forwarded: %d exports", len(exp.logs))
	}
}

// logMetrics observe every ingested record, including ones the rules then
// drop, keyed by the sender's enriched resource.
func TestIngestedLogsFeedLogMetrics(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name:        "ingested_errors",
		Type:        "counter",
		MatchRegexp: []string{"__line__=this"},
		Value:       "1",
		Labels:      []string{"service=$service.name"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=drop"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   exp,
		Rules:      rules,
		LogMetrics: set,
	})
	ld := pushLogs(map[string][]string{"web": {"keep this", "drop this"}})
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}

	mexp := &copyMetricsExporter{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if len(mexp.md) != 1 {
		t.Fatalf("metric exports = %d", len(mexp.md))
	}
	md := mexp.md[0]
	if md.ResourceMetrics().Len() != 1 {
		t.Fatalf("resources = %d", md.ResourceMetrics().Len())
	}
	m := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
	if m.Name() != "ingested_errors" {
		t.Fatalf("metric = %q", m.Name())
	}
	// The dropped record is observed too. Summed, because the renderer may emit
	// several data points.
	var got float64
	labelled := false
	dps := m.Sum().DataPoints()
	for d := 0; d < dps.Len(); d++ {
		dp := dps.At(d)
		got += dp.DoubleValue() + float64(dp.IntValue())
		if v, ok := dp.Attributes().Get("service"); ok && v.Str() == "web" {
			labelled = true
		}
	}
	if got != 2 {
		t.Fatalf("value = %v, want 2 (metrics observe every record, kept or dropped)", got)
	}
	if !labelled {
		t.Fatal("service=web label (resolved from the sender's resource) missing")
	}
}

// grpcExportLogs pushes through the gRPC handler, without the interceptor.
func grpcExportLogs(s *Server, ld plog.Logs) error {
	g := &logsGRPC{s: s}
	req := plogotlp.NewExportRequestFromLogs(ld)
	_, err := g.Export(context.Background(), req)
	return err
}

// copyMetricsExporter deep-copies what it captures: DynamicMetricSet.Export
// reuses its payload after each ExportMetrics call.
type copyMetricsExporter struct{ md []pmetric.Metrics }

func (c *copyMetricsExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	cp := pmetric.NewMetrics()
	md.CopyTo(cp)
	c.md = append(c.md, cp)
	return nil
}

// A record with only SeverityNumber set, and a map body whose level only
// enrichment can surface, must select like the tailed form of the same line.
func TestIngestedSeverityEdges(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"__severity__=error"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher:    NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto}),
		EnrichLines: true,
		Exporter:    exp,
		Rules:       rules,
	})

	ld := plog.NewLogs()
	lrs := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()

	// SeverityNumber only, which is legal: __severity__ resolves from the
	// number band.
	numberOnly := lrs.AppendEmpty()
	numberOnly.Body().SetStr("boom")
	numberOnly.SetSeverityNumber(plog.SeverityNumberError2) // 18: error band

	// Str() is empty for a map body, so enrichment must read its JSON
	// rendering.
	structured := lrs.AppendEmpty()
	structured.Body().SetEmptyMap().PutStr("level", "error")

	keep := lrs.AppendEmpty()
	keep.Body().SetStr("all fine")
	keep.SetSeverityText("info")

	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d, want 1", len(exp.logs))
	}
	if got := exp.logs[0].LogRecordCount(); got != 1 {
		t.Fatalf("records forwarded = %d, want 1 (both error shapes dropped)", got)
	}
	body := exp.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().AsString()
	if body != "all fine" {
		t.Fatalf("survivor = %q", body)
	}
}

// An unauthenticated sender's oversize shapes: a body over maxChainBodyBytes
// skips line-derived processing, and a resource too wide or past the per-push
// count is not observed into the metric set. Every skip is counted and the
// data still forwards.
func TestIngestChainBounds(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "seen", Type: "counter", Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   exp,
		LogMetrics: set,
	})

	bodyBig := obs.IngestChainSkipped.WithLabelValues("body_too_large").Value()
	tooWide := obs.IngestChainSkipped.WithLabelValues("resource_too_wide").Value()
	capped := obs.IngestChainSkipped.WithLabelValues("resources_capped").Value()

	ld := plog.NewLogs()
	wide := ld.ResourceLogs().AppendEmpty()
	for i := range maxObservedResourceAttrs + 1 {
		wide.Resource().Attributes().PutStr(fmt.Sprintf("k%03d", i), "v")
	}
	wide.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("wide")
	// A string body over the cap, and a structured one, whose size is estimated
	// without rendering it.
	normal := ld.ResourceLogs().AppendEmpty()
	lrs := normal.ScopeLogs().AppendEmpty().LogRecords()
	lrs.AppendEmpty().Body().SetStr(strings.Repeat("x", maxChainBodyBytes+1))
	bigMap := lrs.AppendEmpty().Body().SetEmptyMap()
	bigMap.PutStr("payload", strings.Repeat("y", maxChainBodyBytes+1))
	lrs.AppendEmpty().Body().SetStr("small and fine")
	for i := range maxObservedResources {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", fmt.Sprintf("svc-%d", i))
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("z")
	}

	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 || exp.logs[0].LogRecordCount() != 4+maxObservedResources {
		t.Fatalf("forwarded %d records, want %d", exp.logs[0].LogRecordCount(), 4+maxObservedResources)
	}
	if got := obs.IngestChainSkipped.WithLabelValues("body_too_large").Value() - bodyBig; got != 2 {
		t.Errorf("body_too_large moved %v, want 2", got)
	}
	if got := obs.IngestChainSkipped.WithLabelValues("resource_too_wide").Value() - tooWide; got != 1 {
		t.Errorf("resource_too_wide moved %v, want 1", got)
	}
	// There are 2 + maxObservedResources resources, so the last two are past
	// the count.
	if got := obs.IngestChainSkipped.WithLabelValues("resources_capped").Value() - capped; got != 2 {
		t.Errorf("resources_capped moved %v, want 2", got)
	}
}

// The observation bounds turn off log-metric observation only: the rules still
// run on resources past maxObservedResources or wider than
// maxObservedResourceAttrs.
func TestRulesStillRunPastTheObservationBounds(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "seen", Type: "counter", Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=^drop-me$"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   exp,
		LogMetrics: set,
		Rules:      rules,
	})

	ld := plog.NewLogs()
	addResource := func(width int, name string) {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", name)
		for i := 1; i < width; i++ {
			rl.Resource().Attributes().PutStr(fmt.Sprintf("k%03d", i), "v")
		}
		lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
		lrs.AppendEmpty().Body().SetStr("keep-me")
		lrs.AppendEmpty().Body().SetStr("drop-me")
	}
	addResource(maxObservedResourceAttrs+1, "wide") // index 0: over the width bound
	for i := 1; i < maxObservedResources; i++ {
		addResource(1, fmt.Sprintf("svc-%d", i))
	}
	addResource(1, "past-the-cap") // index maxObservedResources: over the count bound

	tooWide := obs.IngestChainSkipped.WithLabelValues(chainSkipTooWide).Value()
	capped := obs.IngestChainSkipped.WithLabelValues(chainSkipResources).Value()
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if got := obs.IngestChainSkipped.WithLabelValues(chainSkipTooWide).Value() - tooWide; got != 1 {
		t.Fatalf("resource_too_wide moved %v, want 1: the fixture no longer reaches the width bound", got)
	}
	if got := obs.IngestChainSkipped.WithLabelValues(chainSkipResources).Value() - capped; got != 1 {
		t.Fatalf("resources_capped moved %v, want 1: the fixture no longer reaches the count bound", got)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d, want 1", len(exp.logs))
	}
	rls := exp.logs[0].ResourceLogs()
	if rls.Len() != maxObservedResources+1 {
		t.Fatalf("forwarded %d resources, want %d", rls.Len(), maxObservedResources+1)
	}
	for i := 0; i < rls.Len(); i++ {
		name, _ := rls.At(i).Resource().Attributes().Get("service.name")
		lrs := rls.At(i).ScopeLogs().At(0).LogRecords()
		if lrs.Len() != 1 || lrs.At(0).Body().Str() != "keep-me" {
			t.Errorf("resource %d (%s) forwarded %d records; the drop rule must have removed drop-me there too",
				i, name.Str(), lrs.Len())
		}
	}
}

// Duplicate resource keys are legal on the wire and are normalized last-wins
// here. logchain.Resolver reads first-wins while the metric store's identity
// is last-wins, so without the dedupe the two disagree and the ambiguity
// reaches the collector.
func TestIngestDedupesDuplicateResourceKeys(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "dup", Type: "counter", Value: "1",
		Labels: []string{"svc=$service.name"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   &captureExporter{},
		LogMetrics: set,
	})

	// Built through the JSON unmarshaler, since pdata's Map cannot insert a
	// duplicate key.
	raw := []byte(`{"resourceLogs":[{"resource":{"attributes":[
		{"key":"service.name","value":{"stringValue":"loser"}},
		{"key":"service.name","value":{"stringValue":"winner"}}
	]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"hello"}}]}]}]}`)
	var um plog.JSONUnmarshaler
	ld, err := um.UnmarshalLogs(raw)
	if err != nil {
		t.Fatal(err)
	}
	if ld.ResourceLogs().At(0).Resource().Attributes().Len() != 2 {
		t.Fatal("test premise broken: duplicate keys were deduped at decode")
	}
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}

	mexp := &copyMetricsExporter{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, md := range mexp.md {
		for r := 0; r < md.ResourceMetrics().Len(); r++ {
			ms := md.ResourceMetrics().At(r).ScopeMetrics().At(0).Metrics()
			for mi := 0; mi < ms.Len(); mi++ {
				dps := ms.At(mi).Sum().DataPoints()
				for d := 0; d < dps.Len(); d++ {
					if v, ok := dps.At(d).Attributes().Get("svc"); ok {
						found = true
						if v.Str() != "winner" {
							t.Errorf("svc label = %q, want the last-wins winner", v.Str())
						}
					}
				}
			}
		}
	}
	if !found {
		t.Fatal("no labelled data point exported")
	}
}

// arrayResourcePush is one resource whose service.name is an array of elems
// one-byte strings, which AsString has to render, carrying `records` records.
func arrayResourcePush(elems, records int) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	sl := rl.Resource().Attributes().PutEmptySlice("service.name")
	sl.EnsureCapacity(elems)
	for range elems {
		sl.AppendEmpty().SetStr("x")
	}
	lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
	for range records {
		lrs.AppendEmpty().Body().SetStr("line")
	}
	return ld
}

// allocatedBy is the heap f allocates, garbage included.
func allocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The rules resolve a resource key once per record, so a structured value must
// be rendered once per resource, or its size is multiplied by the sender's
// record count. The rules must still see what AsString renders.
func TestStructuredResourceValueRendersOncePerResource(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{`service.name=^\["x","x"`}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &captureExporter{},
		Rules:    rules,
	})

	// Within the bound: ~100 KB of transient heap per render, once rather than
	// 2000 times.
	const elems, records = 2000, 2000
	ld := arrayResourcePush(elems, records)
	var forward bool
	alloc := allocatedBy(func() { _, forward = s.applyLogChain(ld) })
	if alloc > 8<<20 {
		t.Errorf("the chain allocated %d bytes for %d records under one %d-element resource value: "+
			"the value is being rendered per record", alloc, records, elems)
	}
	// The drop rule matches the value's AsString, so every record is dropped.
	if forward {
		t.Errorf("records survived a drop rule matching the rendered resource value")
	}
}

// A value whose text would exceed the bound resolves empty for the chain and
// is counted, and the forwarded payload keeps it verbatim: the value is parked
// rather than copied, so it must be put back.
func TestOversizedStructuredResourceValueResolvesEmptyAndIsForwardedIntact(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{`service.name=x`}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		Rules:    rules,
	})
	elems := maxResourceValueTextBytes/4 + 1 // `"x",` per element: just past the bound
	ld := arrayResourcePush(elems, 100)
	ld.ResourceLogs().At(0).Resource().Attributes().PutStr("deployment.environment", "prod")
	before := obs.IngestChainSkipped.WithLabelValues(chainSkipValueTooLarge).Value()

	alloc := allocatedBy(func() {
		if err := grpcExportLogs(s, ld); err != nil {
			t.Fatal(err)
		}
	})
	if got := obs.IngestChainSkipped.WithLabelValues(chainSkipValueTooLarge).Value() - before; got != 1 {
		t.Errorf("resource_value_too_large moved %v, want 1 (one resource)", got)
	}
	if len(exp.logs) != 1 || exp.logs[0].LogRecordCount() != 100 {
		t.Fatalf("the value resolved as something a `service.name=x` drop rule matched; " +
			"an unrendered value must resolve empty")
	}
	res := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	v, ok := res.Get("service.name")
	if !ok || v.Type() != pcommon.ValueTypeSlice || v.Slice().Len() != elems {
		t.Fatalf("the forwarded resource lost its value: %v %v", ok, v.Type())
	}
	if env, _ := res.Get("deployment.environment"); env.Str() != "prod" || res.Len() != 2 {
		t.Errorf("the forwarded resource changed: %v", res.AsRaw())
	}
	// Rendering this value once allocates ~1 MB, once per record ~100 MB.
	if alloc > 4<<20 {
		t.Errorf("the push allocated %d bytes; the oversized value was rendered", alloc)
	}
}

// A structured value labels a series exactly as AsString renders it.
func TestStructuredResourceValueLabelsAsItRenders(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "seen", Type: "counter", Value: "1",
		Labels: []string{"svc=$service.name"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   &captureExporter{},
		LogMetrics: set,
	})
	ld := arrayResourcePush(2, 1)
	want := `["x","x"]`
	if got, _ := ld.ResourceLogs().At(0).Resource().Attributes().Get("service.name"); got.AsString() != want {
		t.Fatalf("fixture renders %q", got.AsString())
	}
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	mexp := &copyMetricsExporter{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if len(mexp.md) != 1 {
		t.Fatalf("metric exports = %d", len(mexp.md))
	}
	rm := mexp.md[0].ResourceMetrics().At(0)
	if v, _ := rm.Resource().Attributes().Get("service.name"); v.AsString() != want {
		t.Errorf("series resource service.name = %q, want %q", v.AsString(), want)
	}
	dp := rm.ScopeMetrics().At(0).Metrics().At(0).Sum().DataPoints().At(0)
	if v, _ := dp.Attributes().Get("svc"); v.Str() != want {
		t.Errorf("svc label = %q, want %q", v.Str(), want)
	}
}

// The dedupe removes earlier occurrences in place: a round trip through AsRaw
// would box every value and randomise the attribute order.
func TestDedupeResourceKeysCompactsWithoutBoxing(t *testing.T) {
	raw := []byte(`{"resourceLogs":[{"resource":{"attributes":[
		{"key":"service.name","value":{"stringValue":"loser"}},
		{"key":"blob","value":{"arrayValue":{}}},
		{"key":"host.name","value":{"stringValue":"h"}},
		{"key":"service.name","value":{"stringValue":"winner"}}
	]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"hello"}}]}]}]}`)
	var um plog.JSONUnmarshaler
	ld, err := um.UnmarshalLogs(raw)
	if err != nil {
		t.Fatal(err)
	}
	m := ld.ResourceLogs().At(0).Resource().Attributes()
	blob, _ := m.Get("blob")
	for range 100000 {
		blob.Slice().AppendEmpty().SetStr("x")
	}

	alloc := allocatedBy(func() { dedupeResourceKeys(m) })
	if alloc > 64<<10 {
		t.Errorf("dedupe allocated %d bytes for a four-key resource: it boxed the values", alloc)
	}
	var keys []string
	m.Range(func(k string, _ pcommon.Value) bool { keys = append(keys, k); return true })
	if got := strings.Join(keys, ","); got != "blob,host.name,service.name" {
		t.Errorf("keys after dedupe = %s, want the last occurrences in their original order", got)
	}
	if v, _ := m.Get("service.name"); v.Str() != "winner" {
		t.Errorf("service.name = %q, want the last-wins winner", v.Str())
	}
	if v, _ := m.Get("blob"); v.Slice().Len() != 100000 {
		t.Errorf("blob has %d elements, want it untouched", v.Slice().Len())
	}
}

// A resource too wide for the array scan keeps the same occurrences: the last
// of each key, in their original order.
func TestDedupeResourceKeysKeepsTheLastOccurrenceWhenWide(t *testing.T) {
	const width, keys = 100, 70 // app.attribute.0 to .29 come twice
	m := repeatedKeyAttrs(t, width, keys)
	dedupeResourceKeys(m)

	next := width - keys
	m.Range(func(k string, v pcommon.Value) bool {
		wantKey, wantValue := fmt.Sprintf("app.attribute.%d", next%keys), fmt.Sprintf("value-%d", next)
		if k != wantKey || v.Str() != wantValue {
			t.Errorf("entry %d = %s=%s, want %s=%s", next-(width-keys), k, v.Str(), wantKey, wantValue)
		}
		next++
		return true
	})
	if m.Len() != keys {
		t.Errorf("%d attributes left, want %d", m.Len(), keys)
	}
}

// Enrichment looks up the first value under an id key, so the dedupe must run
// before it. Otherwise a resource repeating container.id [A, B] resolves as A
// and is forwarded carrying B.
func TestRepeatedLookupKeyResolvesTheValueTheResourceKeeps(t *testing.T) {
	meta := newMeta()
	meta.containers["cafe02"] = &kubemeta.ContainerMetadata{
		Container: kubemeta.Container{Name: "sidecar", ID: "containerd://cafe02"},
		Pod:       kubemeta.Pod{Name: "web-1", Namespace: "default", UID: "pod-uid-1", NodeName: "node1"},
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=never-matches-anything"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{Enricher: newEnricher(meta, MetricsAuto), Exporter: exp, Rules: rules})

	raw := []byte(`{"resourceLogs":[{"resource":{"attributes":[
		{"key":"container.id","value":{"stringValue":"cafe01"}},
		{"key":"container.id","value":{"stringValue":"cafe02"}}
	]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"hello"}}]}]}]}`)
	var um plog.JSONUnmarshaler
	ld, err := um.UnmarshalLogs(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d", len(exp.logs))
	}
	res := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	var ids []string
	res.Range(func(k string, v pcommon.Value) bool {
		if k == "container.id" {
			ids = append(ids, v.Str())
		}
		return true
	})
	if len(ids) != 1 {
		t.Fatalf("container.id forwarded %d times (%v), want once", len(ids), ids)
	}
	name, _ := res.Get("k8s.container.name")
	want := map[string]string{"cafe01": "app", "cafe02": "sidecar"}[ids[0]]
	if name.Str() != want {
		t.Errorf("forwarded container.id=%s beside k8s.container.name=%q, which is %q's: the lookup resolved "+
			"a different id than the resource keeps", ids[0], name.Str(), want)
	}
}

// Under an allowlist ruleset, a record whose text matches the keep rule must
// be kept however long its body is: an empty view would let the catch-all drop
// take it.
func TestOverCapStringBodyIsRuleEvaluatedOnItsPrefix(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "keep", MatchRegexp: []string{"__line__=^important"}},
		{Action: "drop", MatchRegexp: []string{"__line__=.*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp, Rules: rules})
	big := "important " + strings.Repeat("x", maxChainBodyBytes)
	ld := pushLogs(map[string][]string{"web": {big, "important small", "unimportant small"}})
	before := obs.IngestChainSkipped.WithLabelValues(chainSkipBody).Value()
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if got := obs.IngestChainSkipped.WithLabelValues(chainSkipBody).Value() - before; got != 1 {
		t.Errorf("body_too_large moved %v, want 1", got)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d", len(exp.logs))
	}
	var kept []int
	lrs := exp.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	for i := 0; i < lrs.Len(); i++ {
		kept = append(kept, len(lrs.At(i).Body().Str()))
	}
	if len(kept) != 2 || kept[0] != len(big) {
		t.Errorf("forwarded bodies of lengths %v, want the over-cap 'important' record (%d bytes, untruncated) "+
			"and the small one", kept, len(big))
	}
}

// The resolver reads a resource key per record, and pcommon.Map.Get is a
// linear walk, so without a projection the cost is records x width, both the
// sender's choice. maxObservedResourceAttrs does not help, since the rules
// still run past it.
func TestRuleEvaluationIsLinearInResourceWidth(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's slowdown makes a wall-clock ceiling meaningless")
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"k8s.namespace.name=payments"}}, // on no resource or record here
	})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
		Rules:    rules,
	})
	const width, records = 50_000, 50_000
	ld := wireLogs(t, func(add func(k, v string)) {
		for i := range width {
			add("attr."+strconv.Itoa(i), "v")
		}
	}, records)

	start := time.Now()
	if err := s.forwardLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)

	if got := ld.LogRecordCount(); got != records {
		t.Fatalf("%d records left, want all %d: the rule's key is on nothing, so nothing may drop", got, records)
	}
	// Generous: a per-record walk takes seconds on this shape, the projection
	// tens of milliseconds.
	if limit := time.Second; took > limit {
		t.Errorf("rules over a %d-attribute resource and %d records took %v, want < %v: rule evaluation is "+
			"O(records x resource width)", width, records, took, limit)
	}
}

// The wide-resource projection must select exactly as the full resource does:
// same ranking (record, line-lifted, resource) and the synthetic __severity__
// key.
func TestWideResourceRulesSelectLikeANarrowOne(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"team=payments"}},
		{Action: "drop", Match: []string{"__severity__=debug"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
		Rules:    rules,
	})
	for _, width := range []int{8, maxObservedResourceAttrs + 1, 4 * maxObservedResourceAttrs} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			ld := plog.NewLogs()
			for _, team := range []string{"payments", "search"} {
				rl := ld.ResourceLogs().AppendEmpty()
				a := rl.Resource().Attributes()
				for i := 0; i < width-1; i++ {
					a.PutStr("attr."+strconv.Itoa(i), "v")
				}
				a.PutStr("team", team) // last, so a truncated walk would miss it
				lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
				plain := lrs.AppendEmpty() // resolves team from the resource
				plain.Body().SetStr(team + " plain")
				plain.SetSeverityText("info")
				own := lrs.AppendEmpty() // the record's own team outranks the resource's
				own.Body().SetStr(team + " own")
				own.SetSeverityText("info")
				own.Attributes().PutStr("team", "platform")
				dbg := lrs.AppendEmpty() // dropped by severity whatever its team
				dbg.Body().SetStr(team + " debug")
				dbg.SetSeverityText("debug")
			}
			if err := s.forwardLogs(context.Background(), ld); err != nil {
				t.Fatal(err)
			}
			var kept []string
			rls := ld.ResourceLogs()
			for i := 0; i < rls.Len(); i++ {
				lrs := rls.At(i).ScopeLogs().At(0).LogRecords()
				for j := 0; j < lrs.Len(); j++ {
					kept = append(kept, lrs.At(j).Body().Str())
				}
			}
			want := []string{"payments own", "search plain", "search own"}
			if fmt.Sprint(kept) != fmt.Sprint(want) {
				t.Errorf("kept %q, want %q", kept, want)
			}
		})
	}
}
