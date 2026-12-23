// SPDX-License-Identifier: MIT

package azurediag

// The ARM resource a record is about becomes the OTLP resource. A metric becomes one gauge
// per aggregation, because each value describes one closed timeGrain window.

import (
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// ScopeName is wire-visible: changing it splits every stream at the upgrade.
const ScopeName = "github.com/JohanLindvall/kubescrape/agent/azurediag"

// severityOf maps Azure's level strings onto OTLP severities. Numeric levels are not
// interpreted: Azure services disagree on their direction. The text is lowercase, because
// that is what logenrich.Apply overwrites it with when it parses a level.
func severityOf(level string) (plog.SeverityNumber, string) {
	switch {
	case strings.EqualFold(level, "Verbose") || strings.EqualFold(level, "Debug"):
		return plog.SeverityNumberDebug, "debug"
	case strings.EqualFold(level, "Warning") || strings.EqualFold(level, "Warn"):
		return plog.SeverityNumberWarn, "warn"
	case strings.EqualFold(level, "Error"):
		return plog.SeverityNumberError, "error"
	case strings.EqualFold(level, "Critical") || strings.EqualFold(level, "Fatal"):
		return plog.SeverityNumberFatal, "fatal"
	}
	return plog.SeverityNumberInfo, "info"
}

// resKey groups records by the ARM resource they describe.
func resKey(rec *record) string { return strings.ToLower(rec.resourceID) }

// resKeyMemo saves lowering the same ID again for each of a run of records.
type resKeyMemo struct{ id, key string }

func (m *resKeyMemo) of(rec *record) string {
	if rec.resourceID != m.id { // the zero memo is right for an empty id
		m.id, m.key = rec.resourceID, resKey(rec)
	}
	return m.key
}

// fillResource builds the ARM resource's OTLP resource into res, which must be freshly
// created.
func (r *Reader) fillResource(rec *record, res pcommon.Resource) {
	a := res.Attributes()
	a.PutStr("cloud.provider", "azure")
	if rec.resourceID != "" {
		arm := parseResourceID(rec.resourceID)
		a.PutStr("cloud.resource_id", rec.resourceID)
		if arm.Subscription != "" {
			a.PutStr("cloud.account.id", arm.Subscription)
		}
		if arm.ResourceGroup != "" {
			a.PutStr("azure.resource_group.name", arm.ResourceGroup)
			// Mimir's job is service.namespace/service.name.
			a.PutStr("service.namespace", arm.ResourceGroup)
		}
		if arm.Type != "" {
			a.PutStr("azure.resource.type", arm.Type)
		}
		if arm.Name != "" {
			a.PutStr("azure.resource.name", arm.Name)
			a.PutStr("service.name", arm.Name)
		}
		// Two same-named resources in different groups/subscriptions must
		// not merge into one series identity.
		a.PutStr("service.instance.id", resKey(rec))
	}
	if _, ok := a.Get("service.name"); !ok {
		a.PutStr("service.name", "azure-diagnostics")
	}
	if rec.location != "" {
		a.PutStr("cloud.region", strings.ToLower(rec.location))
	}
	// The reader's own node must not appear: it has no relation to the Azure resource.
	r.cfg.Attrs.Build(res, attrs.Context{})
}

// convertLogs turns the batch's log records into one plog.Logs, grouped per ARM resource.
func (r *Reader) convertLogs(recs []record) plog.Logs {
	ld := plog.NewLogs()
	groups := logchain.NewGroups(ld, ScopeName, 8)
	observed := pcommon.NewTimestampFromTime(time.Now())
	sink := &recordSink{r: r, observed: observed}
	chain := logchain.NewChain[string](r.cfg.Chain, false)
	var keys resKeyMemo

	for i := range recs {
		rec := &recs[i]
		if rec.metric {
			continue
		}
		// Scrub before anything copies from the body.
		body, extracted := chain.Line(string(rec.raw), false)

		key := chain.GroupKey(keys.of(rec), extracted)
		// Built before the record, because metric and rule resolution reads the group's
		// resource.
		sink.rec, sink.body = rec, body
		ent := groups.Get(key, extracted, sink)
		sink.sl = ent.SL
		chain.Emit(sink, logchain.Input[string]{
			Body: body, Lifted: extracted, Resource: ent.Res, BoundKey: key,
		})
	}
	// After the chain, so that rules and metric labels keyed on cloud.resource_id still see
	// it.
	elideRedundantIdentity(ld)
	// An all-dropped group leaves an empty ResourceLogs behind.
	logchain.Prune(ld)
	return ld
}

// redundantOnAzureResource reports an enrich-derived attribute that repeats what
// fillResource put on the resource. Enrich's copy is lowercased, so keeping both would ship
// two values of cloud.resource_id. azure.resource_group.id is the group's full ARM ID,
// which the resource carries as subscription and group name.
//
// Only for this path: the tailer, journald and ingest have no ARM resource, so there the
// record attribute is the only carrier and logenrich must keep emitting it.
func redundantOnAzureResource(key string) bool {
	return key == "cloud.resource_id" || key == "azure.resource_group.id"
}

// elideRedundantIdentity drops the duplicated identity attributes, but only where the
// resource carries the ARM identity: without a resourceId in the envelope they are its only
// carrier.
func elideRedundantIdentity(ld plog.Logs) {
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		if _, ok := rl.Resource().Attributes().Get("cloud.resource_id"); !ok {
			continue
		}
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			recs := sls.At(j).LogRecords()
			for k := 0; k < recs.Len(); k++ {
				recs.At(k).Attributes().RemoveIf(func(key string, _ pcommon.Value) bool {
					return redundantOnAzureResource(key)
				})
			}
		}
	}
}

// recordSink is the chain's Producer for diagnostic records.
type recordSink struct {
	r        *Reader
	sl       plog.ScopeLogs
	rec      *record
	body     string
	observed pcommon.Timestamp
}

func (s *recordSink) Dest() plog.LogRecordSlice { return s.sl.LogRecords() }

func (s *recordSink) FillResource(res pcommon.Resource) { s.r.fillResource(s.rec, res) }

func (s *recordSink) Stamp(lr plog.LogRecord) {
	ts := s.rec.ts
	if ts.IsZero() {
		ts = s.observed.AsTime()
	}
	lr.SetTimestamp(pcommon.NewTimestampFromTime(ts))
	lr.SetObservedTimestamp(s.observed)
	sev, sevText := severityOf(s.rec.level)
	lr.SetSeverityNumber(sev)
	lr.SetSeverityText(sevText)
	lr.Body().SetStr(s.body)
	putLogAttrs(lr.Attributes(), s.rec, s.r.cfg.Chain.Scrub)
}

func putLogAttrs(dst pcommon.Map, rec *record, scrub *logscrub.Scrubber) {
	if rec.category != "" {
		dst.PutStr("azure.category", rec.category)
	}
	if rec.opName != "" {
		dst.PutStr("azure.operation.name", rec.opName)
	}
	if rec.resultType != "" {
		dst.PutStr("azure.result.type", rec.resultType)
	}
	if rec.resultDesc != "" {
		desc := rec.resultDesc
		if scrub != nil {
			// Free text copied out of the record, so the body's scrub did not cover it.
			desc = scrub.Scrub(desc)
		}
		dst.PutStr("azure.result.description", desc)
	}
	if rec.correlationID != "" {
		dst.PutStr("azure.correlation.id", rec.correlationID)
	}
	if rec.tenantID != "" {
		dst.PutStr("azure.tenant.id", rec.tenantID)
	}
}

// convertMetrics turns the batch's metric records into one pmetric.Metrics: per ARM
// resource and Azure metric, one gauge per present aggregation, named
// <prefix><metricname>.<aggregation>. The maps keep it from building a string per record.
func (r *Reader) convertMetrics(recs []record) pmetric.Metrics {
	md := pmetric.NewMetrics()
	// gauges holds one Azure metric's gauges; made[agg] says whether dps[agg] exists yet.
	type gauges struct {
		dps  [nAggs]pmetric.NumberDataPointSlice
		made [nAggs]bool
	}
	type group struct {
		sm     pmetric.ScopeMetrics
		byName map[string]*gauges // keyed by the LOWERED metric name
	}
	groups := make(map[string]*group, 8)
	lowered := make(map[string]string, 8) // raw metricName -> strings.ToLower
	observed := pcommon.NewTimestampFromTime(time.Now())
	var (
		g      *group
		lastID string
	)

	for i := range recs {
		rec := &recs[i]
		if !rec.metric {
			continue
		}
		if g == nil || rec.resourceID != lastID {
			key := resKey(rec)
			var ok bool
			if g, ok = groups[key]; !ok {
				rm := md.ResourceMetrics().AppendEmpty()
				r.fillResource(rec, rm.Resource())
				sm := rm.ScopeMetrics().AppendEmpty()
				sm.Scope().SetName(ScopeName)
				sm.Scope().SetVersion(obs.ScopeVersion)
				g = &group{sm: sm, byName: make(map[string]*gauges, 8)}
				groups[key] = g
			}
			lastID = rec.resourceID
		}
		ts := pcommon.NewTimestampFromTime(rec.ts)
		if rec.ts.IsZero() {
			ts = observed
		}
		lower, ok := lowered[rec.metricName]
		if !ok {
			lower = strings.ToLower(rec.metricName)
			lowered[rec.metricName] = lower
		}
		gs := g.byName[lower]
		if gs == nil {
			gs = &gauges{}
			g.byName[lower] = gs
		}
		for agg := range nAggs {
			if !rec.has[agg] {
				continue
			}
			if !gs.made[agg] {
				m := g.sm.Metrics().AppendEmpty()
				m.SetName(r.cfg.MetricPrefix + lower + "." + aggNames[agg])
				gs.dps[agg], gs.made[agg] = m.SetEmptyGauge().DataPoints(), true
			}
			dp := gs.dps[agg].AppendEmpty()
			dp.SetTimestamp(ts)
			dp.SetDoubleValue(rec.aggs[agg])
			if rec.timeGrain != "" {
				dp.Attributes().PutStr("azure.metric.timegrain", rec.timeGrain)
			}
		}
	}
	return md
}
