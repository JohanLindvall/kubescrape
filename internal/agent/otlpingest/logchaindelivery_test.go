// SPDX-License-Identifier: MIT

package otlpingest

// The ingest log chain behaves as in the other producers: side effects belong
// to a delivery, not a receive attempt, and the logAttributes lift is
// included, so one config selects the same way however a line arrived.

import (
	"context"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// A NACKed push is resent and re-runs the whole chain, so counting drops
// inside the chain would multiply kubescrape_log_rules_dropped_total by the
// attempts.
func TestRuleDropsOfANACKedPushAreNotCounted(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=drop"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{fail: true}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		Rules:    rules,
	})

	// The same bytes, re-decoded per attempt, as an SDK's retry does.
	ld := pushLogs(map[string][]string{"web": {"keep this", "drop this"}})
	raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	before := obs.LogRulesDropped.Value()
	for i := range 5 {
		req := plogotlp.NewExportRequest()
		if err := req.UnmarshalProto(raw); err != nil {
			t.Fatal(err)
		}
		g := &logsGRPC{s: s}
		if _, err := g.Export(context.Background(), req); err == nil {
			t.Fatalf("attempt %d: the failing forward must surface to the sender", i)
		}
	}
	if got := obs.LogRulesDropped.Value() - before; got != 0 {
		t.Errorf("kubescrape_log_rules_dropped_total moved %v across 5 undelivered attempts of 1 dropped "+
			"record, want 0: the operator's drop rate must not spike during the outage they use it to "+
			"diagnose", got)
	}

	// The delivery that succeeds counts it once.
	exp.fail = false
	req := plogotlp.NewExportRequest()
	if err := req.UnmarshalProto(raw); err != nil {
		t.Fatal(err)
	}
	if _, err := (&logsGRPC{s: s}).Export(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got := obs.LogRulesDropped.Value() - before; got != 1 {
		t.Errorf("after the delivery the counter moved %v, want 1", got)
	}
}

// A payload the rules empty is acked without a send, so its drops are final
// and must be counted.
func TestRuleDropsOfAnAllDroppedPushAreCounted(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=drop"}},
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
	if err := grpcExportLogs(s, pushLogs(map[string][]string{"web": {"drop one", "drop two"}})); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 0 {
		t.Fatalf("an all-dropped push was forwarded")
	}
	if got := obs.LogRulesDropped.Value() - before; got != 2 {
		t.Errorf("kubescrape_log_rules_dropped_total moved %v, want 2", got)
	}
}

// renameExtractor lifts to a name that differs from the line's key, the only
// case where logline.ResolveKey's line-field fallback cannot hide a missing
// lift.
func renameExtractor(t *testing.T) *logattrs.Extractor {
	t.Helper()
	ext, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "lvl", Attribute: "level", Target: logattrs.TargetLog},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return ext
}

const renamedLine = `{"lvl":"debug","msg":"hi"}`

// Without the lift, the rule key `level` resolves to "" (the line has `lvl`)
// and the record ships.
func TestPushedLineSelectsLikeATailedOneAfterALiftedRename(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"level=debug"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		LogAttrs: renameExtractor(t),
		Rules:    rules,
	})
	if err := grpcExportLogs(s, pushLogs(map[string][]string{"web": {renamedLine}})); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 0 {
		t.Fatalf("the pushed record was forwarded; the tailer drops the identical line")
	}

	// The producers' own chain over the same body is the oracle.
	chain := logchain.NewChain[string](logchain.Config{LogAttrs: renameExtractor(t), Rules: rules}, false)
	body, lifted := chain.Line(renamedLine, false)
	dest := plog.NewLogs().ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	kept := chain.Emit(&testProducer{dest: dest.LogRecords(), body: body},
		logchain.Input[string]{Body: body, Lifted: lifted, Resource: dest.Scope().Attributes(), BoundKey: "k"})
	if kept {
		t.Fatal("the oracle kept the line; the fixture no longer proves anything")
	}
}

// Without the lift, an allowlist ruleset (keep on the lifted name, then drop
// everything) would discard the pushed record: acked to its sender and lost.
func TestAllowlistRulesDoNotSilentlyDiscardPushedRecords(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "keep", Match: []string{"level=debug"}},
		{Action: "drop", MatchRegexp: []string{"__line__=.*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		LogAttrs: renameExtractor(t),
		Rules:    rules,
	})
	if err := grpcExportLogs(s, pushLogs(map[string][]string{"web": {renamedLine}})); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 || exp.logs[0].LogRecordCount() != 1 {
		t.Fatalf("the pushed record was discarded by an allowlist the tailer's identical line passes")
	}
	// The lift also reaches the forwarded record.
	lr := exp.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	if v, ok := lr.Attributes().Get("level"); !ok || v.Str() != "debug" {
		t.Errorf("forwarded record attributes = %v, want level=debug", lr.Attributes().AsRaw())
	}
}

// Without the lift, the label is empty for pushed lines and filled for tailed
// ones, splitting one metric in two.
func TestLogMetricLabelResolvesALiftedNameOnPushedLines(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name:        "ingested_lines",
		Type:        "counter",
		MatchRegexp: []string{"__line__=."},
		Value:       "1",
		Labels:      []string{"lvlout=$level"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Enricher:   newEnricher(newMeta(), MetricsAuto),
		Exporter:   &captureExporter{},
		LogAttrs:   renameExtractor(t),
		LogMetrics: set,
	})
	if err := grpcExportLogs(s, pushLogs(map[string][]string{"web": {renamedLine}})); err != nil {
		t.Fatal(err)
	}
	mexp := &copyMetricsExporter{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if len(mexp.md) != 1 {
		t.Fatalf("metric exports = %d", len(mexp.md))
	}
	dps := mexp.md[0].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Sum().DataPoints()
	// The renderer may emit several data points.
	var total float64
	for d := 0; d < dps.Len(); d++ {
		dp := dps.At(d)
		total += dp.DoubleValue() + float64(dp.IntValue())
		if v, ok := dp.Attributes().Get("lvlout"); !ok || v.Str() != "debug" {
			t.Fatalf("label lvlout = %v, want debug: a label keyed on a lifted name must not render "+
				"empty for pushed lines and filled for tailed ones", dp.Attributes().AsRaw())
		}
	}
	if total != 1 {
		t.Errorf("observed value = %v, want 1", total)
	}
}

// A rule keyed on a resource-target lift resolves (Resolver.SetLifted), though
// the lifted attribute cannot be written onto the resource other records
// share.
func TestResourceTargetLiftResolvesForRulesWithoutRewritingTheSharedResource(t *testing.T) {
	ext, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: logattrs.TargetResource},
	}})
	if err != nil {
		t.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"tenant.id=noisy"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		LogAttrs: ext,
		Rules:    rules,
	})
	ld := pushLogs(map[string][]string{"web": {
		`{"tenant":"noisy","msg":"drop me"}`,
		`{"tenant":"quiet","msg":"keep me"}`,
	}})
	if err := grpcExportLogs(s, ld); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 || exp.logs[0].LogRecordCount() != 1 {
		t.Fatalf("resource-target lift did not reach the rules: %d records forwarded",
			exp.logs[0].LogRecordCount())
	}
	res := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	if _, ok := res.Get("tenant.id"); ok {
		t.Error("a line's resource-target lift was written onto the resource it SHARES with other " +
			"records: one line's value would be stamped on every record beside it")
	}
}

// resourceFill is a producer's resolved resource.
type resourceFill map[string]string

func (f resourceFill) FillResource(res pcommon.Resource) {
	for k, v := range f {
		res.Attributes().PutStr(k, v)
	}
}

// Tailed and pushed lines agree for every lift a rule can name except a
// `target: resource` lift into a resolved-identity key: a producer writes that
// onto its resource, and ingest must not, since the sender's resource is
// shared by other records. docs/CONFIGURATION-LOGS.md states both halves.
func TestLiftsSelectLikeAProducersExceptForIdentity(t *testing.T) {
	const (
		ns   = "k8s.namespace.name"
		body = `{"level":"debug","t":"acme","n":"lifted","msg":"hi"}`
	)
	lift := func(key, attr string, target logattrs.Target) []logattrs.Rule {
		return []logattrs.Rule{{Key: key, Attribute: attr, Target: target}}
	}
	for _, tc := range []struct {
		name       string
		lift       []logattrs.Rule
		drop       string // the rule's selector
		unresolved bool   // the metadata service does not know the sender
		tailed     bool   // dropped by a producer's chain
		pushed     bool   // dropped by ingest's
	}{
		{name: "log lift", lift: lift("t", "tenant", logattrs.TargetLog), drop: "tenant=acme", tailed: true, pushed: true},
		{name: "resource lift", lift: lift("t", "tenant", logattrs.TargetResource), drop: "tenant=acme", tailed: true, pushed: true},
		{name: "scope lift resolves nowhere", lift: lift("t", "tenant", logattrs.TargetScope), drop: "tenant=acme"},
		{name: "severity", lift: lift("t", "tenant", logattrs.TargetLog), drop: "__severity__=debug", tailed: true, pushed: true},
		{name: "identity log lift, lifted value", lift: lift("n", ns, logattrs.TargetLog), drop: ns + "=lifted"},
		{name: "identity log lift, resolved value", lift: lift("n", ns, logattrs.TargetLog), drop: ns + "=default", tailed: true, pushed: true},

		{name: "identity resource lift, lifted value", lift: lift("n", ns, logattrs.TargetResource), drop: ns + "=lifted", tailed: true, pushed: false},
		{name: "identity resource lift, resolved value", lift: lift("n", ns, logattrs.TargetResource), drop: ns + "=default", tailed: false, pushed: true},
		{name: "identity resource lift, unresolved sender", lift: lift("n", ns, logattrs.TargetResource), drop: ns + "=lifted", unresolved: true, tailed: true, pushed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ext, err := logattrs.New(&logattrs.Config{Rules: tc.lift})
			if err != nil {
				t.Fatal(err)
			}
			rules, err := logline.NewLineFilter([]logline.LineRule{{Action: "drop", Match: []string{tc.drop}}})
			if err != nil {
				t.Fatal(err)
			}

			// A producer: group on the lift, then emit against the group's resource.
			fill := resourceFill{ns: "default"}
			if tc.unresolved {
				fill = nil
			}
			chain := logchain.NewChain[string](logchain.Config{LogAttrs: ext, Rules: rules, Enrich: true}, false)
			line, lifted := chain.Line(body, false)
			groups := logchain.NewGroups(plog.NewLogs(), "test", 1)
			g := groups.Get("k", lifted, fill)
			tailed := !chain.Emit(&testProducer{dest: g.SL.LogRecords(), body: line},
				logchain.Input[string]{Body: line, Lifted: lifted, Resource: g.Res, BoundKey: "k"})

			exp := &captureExporter{}
			s := NewServer(ServerConfig{
				Enricher: newEnricher(newMeta(), MetricsAuto),
				Exporter: exp, LogAttrs: ext, Rules: rules, EnrichLines: true,
			})
			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			id := "cafe01" // newMeta's container, in namespace "default"
			if tc.unresolved {
				id = "unknown"
			}
			rl.Resource().Attributes().PutStr("container.id", id)
			rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr(body)
			if err := grpcExportLogs(s, ld); err != nil {
				t.Fatal(err)
			}
			pushed := len(exp.logs) == 0

			if tailed != tc.tailed || pushed != tc.pushed {
				t.Errorf("rule %q dropped tailed=%v pushed=%v, want tailed=%v pushed=%v",
					tc.drop, tailed, pushed, tc.tailed, tc.pushed)
			}
		})
	}
}

type testProducer struct {
	dest plog.LogRecordSlice
	body string
}

func (p *testProducer) Dest() plog.LogRecordSlice { return p.dest }
func (p *testProducer) Stamp(lr plog.LogRecord)   { lr.Body().SetStr(p.body) }
