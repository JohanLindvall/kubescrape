// SPDX-License-Identifier: MIT

// Package logenrich promotes metadata parsed from a log line (JSON, logfmt or
// common plain-text formats) into the OTLP first-class fields and record
// attributes. The body is never modified.
package logenrich

import (
	"encoding/hex"
	"math"
	"strings"
	"time"

	"github.com/JohanLindvall/enrich"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Apply enriches one log record from an explicit line, for producers that build
// their own records. A parsed timestamp replaces the record's (the read time
// belongs in ObservedTimestamp) and a parsed level replaces the severity.
//
// The outcome is counted per RECORD (obs.LogEnriched, obs.LogEnrichTimeRejected),
// so a producer that hands the same record here twice must use ApplyUncounted for
// the repeat.
func Apply(lr plog.LogRecord, line string) {
	apply(lr, line, true, true)
}

// ApplyUncounted is Apply without the counters, for a record an earlier pass
// already counted. kubescrape_log_enriched_total is read as a breakdown of
// kubescrape_log_entries_total, which counting every re-read would break. See
// logchain.Input.Observed for when a caller may claim it.
func ApplyUncounted(lr plog.LogRecord, line string) {
	apply(lr, line, true, false)
}

// ApplyBodyText enriches a pushed record from a rendered view of its body. It
// never overwrites a field the sender set.
//
// The caller renders: a structured body's Str() is "", and AsString costs many
// times the wire bytes, so it must be bounded, rendered once and shared.
func ApplyBodyText(lr plog.LogRecord, body string) {
	// Always counted: a retransmitted push cannot be told from a new one.
	apply(lr, body, false, true)
}

// Resolved once per format, to keep the label lookup off the per-line path.
var (
	enrichedJSON    = obs.LogEnriched.WithLabelValues(enrich.FormatJSON)
	enrichedLogfmt  = obs.LogEnriched.WithLabelValues(enrich.FormatLogfmt)
	enrichedPattern = obs.LogEnriched.WithLabelValues(enrich.FormatPattern)
	enrichedNone    = obs.LogEnriched.WithLabelValues("none")
)

func enrichedCounter(format string) *metrics.RegCounter {
	switch format {
	case enrich.FormatJSON:
		return enrichedJSON
	case enrich.FormatLogfmt:
		return enrichedLogfmt
	case enrich.FormatPattern:
		return enrichedPattern
	default:
		return enrichedNone
	}
}

// apply promotes line's metadata onto lr. Without overwrite only unset fields are
// filled; without count no counter moves.
func apply(lr plog.LogRecord, line string, overwrite, count bool) {
	var res enrich.Result
	enrich.ParseInto(line, &res)
	e := &res
	if count {
		enrichedCounter(e.Format).Inc()
	}

	if !e.Time.IsZero() && (overwrite || lr.Timestamp() == 0) {
		if mayReplaceTimestamp(e.TimeHasZone, lr.Timestamp(), e.Time) {
			lr.SetTimestamp(pcommon.NewTimestampFromTime(e.Time))
		} else if count {
			obs.LogEnrichTimeRejected.Inc()
		}
	}
	if e.SeverityNumber > 0 && (overwrite || (lr.SeverityNumber() == plog.SeverityNumberUnspecified && lr.SeverityText() == "")) {
		// A sender-set SeverityText counts as set even with the number unset.
		lr.SetSeverityNumber(plog.SeverityNumber(e.SeverityNumber))
		lr.SetSeverityText(e.Severity)
	}
	if (overwrite || lr.TraceID().IsEmpty()) && e.TraceID != "" {
		if id, ok := parseHexID(e.TraceID, 16); ok {
			lr.SetTraceID(pcommon.TraceID(id))
		}
	}
	if (overwrite || lr.SpanID().IsEmpty()) && e.SpanID != "" {
		if id, ok := parseHexID(e.SpanID, 8); ok {
			lr.SetSpanID(pcommon.SpanID([8]byte(id[:8])))
		}
	}

	attrs := lr.Attributes()
	putStr := func(key, val string) {
		if val == "" {
			return
		}
		if !overwrite {
			if _, exists := attrs.Get(key); exists {
				return
			}
		}
		attrs.PutStr(key, val)
	}
	putStr("log.template", e.Template)
	putStr("log.template_hash", e.TemplateHash)
	putStr("log.source_context", e.SourceContext)
	putStr("log.service", e.Service)
	putStr("log.service_version", e.Version)
	putStr("log.product", e.Product)
	putStr("cloud.resource_id", e.ResourceID)
	// The full ARM id, so not a bare azure.resource_group: semconv puts only .name
	// (the bare name) in that namespace, and could later define the bare key.
	putStr("azure.resource_group.id", e.ResourceGroupID)
	putStr("azure.event_category", e.EventCategory)
	putStr("exception.type", e.ExceptionType)
	putStr("exception.message", e.ExceptionMessage)
	// A pattern-parsed trace is a verbatim slice of the body, so exporting it
	// would double the record. For JSON the body is not the readable trace.
	if e.Format != enrich.FormatPattern {
		putStr("exception.stacktrace", e.ExceptionStackTrace)
	}
}

// mayReplaceTimestamp reports whether a parsed timestamp may replace the
// producer's (0 = none).
//
// A zone-less one may only fill an absent timestamp: enrich reads it as UTC, so
// in a container with another TZ it is off by the zone's offset, while the
// producer's stamp is accurate. The cost is that a back-dated zone-less timestamp
// is lost; obs.LogEnrichTimeRejected counts it.
//
// A time OTLP cannot hold is refused whatever its zone, since
// NewTimestampFromTime would wrap it into a date centuries away.
func mayReplaceTimestamp(hasZone bool, producer pcommon.Timestamp, t time.Time) bool {
	return (hasZone || producer == 0) && representable(t)
}

// The instants a pcommon.Timestamp can carry: after the epoch (zero means
// "unset") and within int64 nanoseconds.
var (
	epoch            = time.Unix(0, 0)
	maxRepresentable = time.Unix(0, math.MaxInt64)
)

func representable(t time.Time) bool {
	return t.After(epoch) && !t.After(maxRepresentable)
}

// parseHexID decodes an ID of want (at most 16) bytes from hex, tolerating dashes
// (GUID-style trace IDs). An all-zero ID is invalid in OTLP and rejected.
func parseHexID(s string, want int) ([16]byte, bool) {
	var out [16]byte
	if s == "" {
		return out, false
	}
	s = strings.ReplaceAll(s, "-", "")
	if len(s) != want*2 {
		return out, false
	}
	if _, err := hex.Decode(out[:want], []byte(s)); err != nil {
		return out, false
	}
	nonzero := false
	for _, b := range out[:want] {
		if b != 0 {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return [16]byte{}, false
	}
	return out, true
}
