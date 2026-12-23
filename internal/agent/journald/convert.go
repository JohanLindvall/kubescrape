// SPDX-License-Identifier: MIT

package journald

import (
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
)

// ScopeName is wire-visible: changing it splits every journal stream at the upgrade.
const ScopeName = "github.com/JohanLindvall/kubescrape/agent/journald"

// identGroupTag prefixes the group key of an entry named by its syslog
// identifier rather than a unit (see groupUnit).
const identGroupTag = "i\x02"

// groupUnit is the name an entry's resource carries and the key convert groups it under. An
// entry without a unit is named by its syslog identifier, and its key is tagged: an
// identifier equal to a real unit's name must not share that unit's group, whose resource
// carries systemd.unit.
func (e *entry) groupUnit() (name, key string) {
	if e.unit != "" {
		return e.unit, e.unit
	}
	name = e.ident
	if name == "" {
		name = "journald"
	}
	return name, identGroupTag + e.ident
}

// convert groups the batch into one resource per unit. Bodies are already scrubbed
// (stream).
func (r *Reader) convert() plog.Logs {
	ld := plog.NewLogs()
	groups := logchain.NewGroups(ld, ScopeName, 4)
	sink := &recordSink{r: r, observed: pcommon.NewTimestampFromTime(time.Now())}
	cc := r.cfg.Chain
	cc.Scrub = nil // scrubbed where the batch entry was built (stream)
	chain := logchain.NewChain[string](cc, false)
	for _, e := range r.batch {
		// false: journald retries a failed batch in place, so no record reaches the chain
		// twice.
		body, extracted := chain.Line(e.body, false)
		unit, groupKey := e.groupUnit()
		key := chain.GroupKey(groupKey, extracted)
		// Built before the record, because metric and rule resolution reads the group's
		// resource.
		sink.e, sink.unit = e, unit
		sink.e.body = body // identical while Scrub is nil; not a fact to rely on
		ent := groups.Get(key, extracted, sink)
		sink.sl = ent.SL
		chain.Emit(sink, logchain.Input[string]{
			Body: body, Lifted: extracted, Resource: ent.Res, BoundKey: key,
		})
	}
	// An all-dropped unit leaves an empty ResourceLogs behind.
	logchain.Prune(ld)
	return ld
}

// recordSink is the chain's Producer for journal entries.
type recordSink struct {
	r        *Reader
	sl       plog.ScopeLogs
	e        entry
	unit     string // the group's name (entry.groupUnit)
	observed pcommon.Timestamp
}

func (s *recordSink) Dest() plog.LogRecordSlice { return s.sl.LogRecords() }

// Identity goes in before Build, so that templates and the filter see it.
func (s *recordSink) FillResource(res pcommon.Resource) {
	res.Attributes().PutStr("service.name", strings.TrimSuffix(s.unit, ".service"))
	if s.e.unit != "" {
		res.Attributes().PutStr("systemd.unit", s.e.unit)
	}
	actx := attrs.Context{}
	if s.r.cfg.NodeInfo != nil {
		actx.Node = s.r.cfg.NodeInfo()
	}
	s.r.cfg.Attrs.Build(res, actx)
}

func (s *recordSink) Stamp(lr plog.LogRecord) {
	e := s.e
	lr.SetTimestamp(pcommon.NewTimestampFromTime(e.ts))
	lr.SetObservedTimestamp(s.observed)
	lr.SetSeverityNumber(e.severity)
	lr.SetSeverityText(e.sevText)
	lr.Body().SetStr(e.body)
	if e.origLen > 0 {
		lr.Attributes().PutBool(logchain.AttrTruncated, true)
		lr.Attributes().PutInt(logchain.AttrOriginalLength, int64(e.origLen))
	}
	if e.ident != "" {
		lr.Attributes().PutStr("syslog.identifier", e.ident)
	}
	if e.pid != 0 {
		lr.Attributes().PutInt("process.pid", e.pid)
	}
	if e.transport != "" {
		lr.Attributes().PutStr("systemd.transport", e.transport)
	}
}

// severity maps a syslog priority (0-7) to OTLP severity as the OpenTelemetry logs data
// model does. It must agree with the enrich package's syslog table, whose number replaces
// this one when a message parses. The text is the source's own word, in lowercase.
func severity(priority string) (plog.SeverityNumber, string) {
	switch priority {
	case "0":
		return plog.SeverityNumberFatal3, "emerg"
	case "1":
		return plog.SeverityNumberFatal2, "alert"
	case "2":
		return plog.SeverityNumberFatal, "crit"
	case "3":
		return plog.SeverityNumberError, "err"
	case "4":
		return plog.SeverityNumberWarn, "warning"
	case "5":
		return plog.SeverityNumberInfo2, "notice"
	case "6":
		return plog.SeverityNumberInfo, "info"
	case "7":
		return plog.SeverityNumberDebug, "debug"
	}
	return plog.SeverityNumberUnspecified, ""
}
