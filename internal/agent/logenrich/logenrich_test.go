// SPDX-License-Identifier: MIT

package logenrich

import (
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func newRecord() plog.LogRecord {
	return plog.NewLogs().ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
}

func TestApplyJSON(t *testing.T) {
	lr := newRecord()
	line := `{"@t":"2026-01-02T03:04:05Z","@l":"Warning","@mt":"Handled {Count} items","@i":"abc123","SourceContext":"My.App.Worker","traceid":"0af7651916cd43dd8448eb211c80319c","spanid":"b7ad6b7169203331","msg":"Handled 3 items"}`
	lr.Body().SetStr(line)
	Apply(lr, line)

	if got := lr.Timestamp().AsTime(); !got.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Errorf("timestamp = %v", got)
	}
	if lr.SeverityNumber() != plog.SeverityNumberWarn || lr.SeverityText() != "warn" {
		t.Errorf("severity = %v %q", lr.SeverityNumber(), lr.SeverityText())
	}
	if lr.TraceID() != pcommon.TraceID([16]byte{0x0a, 0xf7, 0x65, 0x19, 0x16, 0xcd, 0x43, 0xdd, 0x84, 0x48, 0xeb, 0x21, 0x1c, 0x80, 0x31, 0x9c}) {
		t.Errorf("trace id = %v", lr.TraceID())
	}
	if lr.SpanID() != pcommon.SpanID([8]byte{0xb7, 0xad, 0x6b, 0x71, 0x69, 0x20, 0x33, 0x31}) {
		t.Errorf("span id = %v", lr.SpanID())
	}
	if v, _ := lr.Attributes().Get("log.template"); v.Str() != "Handled {Count} items" {
		t.Errorf("log.template = %q", v.Str())
	}
	if v, _ := lr.Attributes().Get("log.source_context"); v.Str() != "My.App.Worker" {
		t.Errorf("log.source_context = %q", v.Str())
	}
	if lr.Body().Str() != line {
		t.Errorf("body modified: %q", lr.Body().Str())
	}
}

func TestApplyKeepsDefaultsWhenAbsent(t *testing.T) {
	lr := newRecord()
	orig := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	lr.SetTimestamp(pcommon.NewTimestampFromTime(orig))
	lr.SetSeverityNumber(plog.SeverityNumberInfo)
	lr.SetSeverityText("info")
	Apply(lr, "a plain line with no metadata whatsoever")

	if got := lr.Timestamp().AsTime(); !got.Equal(orig) {
		t.Errorf("timestamp overridden: %v", got)
	}
	if lr.SeverityNumber() != plog.SeverityNumberInfo {
		t.Errorf("severity overridden: %v", lr.SeverityNumber())
	}
	if lr.Attributes().Len() != 0 {
		t.Errorf("unexpected attributes: %v", lr.Attributes().AsRaw())
	}
}

func TestApplyLogfmtSeverityOverrides(t *testing.T) {
	lr := newRecord()
	lr.SetSeverityNumber(plog.SeverityNumberInfo)
	lr.SetSeverityText("info")
	Apply(lr, `ts=2026-01-02T03:04:05Z level=error msg="boom"`)

	if lr.SeverityNumber() != plog.SeverityNumberError || lr.SeverityText() != "error" {
		t.Errorf("severity = %v %q", lr.SeverityNumber(), lr.SeverityText())
	}
}

func TestApplyGUIDTraceID(t *testing.T) {
	lr := newRecord()
	Apply(lr, `{"request_id":"0af76519-16cd-43dd-8448-eb211c80319c","msg":"x"}`)
	if lr.TraceID().IsEmpty() {
		t.Error("dashed GUID trace id not parsed")
	}
}

func TestApplyStacktraceDeduped(t *testing.T) {
	// Pattern-parsed: the trace is already in the body, so it is not duplicated.
	lr := newRecord()
	line := "Unhandled exception. System.InvalidOperationException: boom\n   at Acme.Worker.Run() in /src/Worker.cs:line 42"
	Apply(lr, line)
	if v, ok := lr.Attributes().Get("exception.stacktrace"); ok {
		t.Errorf("duplicated stacktrace attribute: %q", v.Str())
	}
	if v, _ := lr.Attributes().Get("exception.type"); v.Str() != "System.InvalidOperationException" {
		t.Errorf("exception.type = %q", v.Str())
	}

	// JSON-carried: the unescaped trace is new information and stays.
	lr = newRecord()
	Apply(lr, `{"@l":"Error","@m":"boom","@x":"System.InvalidOperationException: boom\r\n   at Acme.Worker.Run()"}`)
	if v, ok := lr.Attributes().Get("exception.stacktrace"); !ok || !strings.Contains(v.Str(), "at Acme.Worker.Run()") {
		t.Errorf("JSON stacktrace attribute missing or wrong: %q", v.Str())
	}
}

func TestParseHexID(t *testing.T) {
	if _, ok := parseHexID("", 16); ok {
		t.Error("empty accepted")
	}
	if _, ok := parseHexID("zzf7651916cd43dd8448eb211c80319c", 16); ok {
		t.Error("non-hex accepted")
	}
	if _, ok := parseHexID("0af7", 16); ok {
		t.Error("short accepted")
	}
	if _, ok := parseHexID("00000000000000000000000000000000", 16); ok {
		t.Error("all-zero accepted")
	}
	if _, ok := parseHexID("b7ad6b7169203331", 8); !ok {
		t.Error("valid span id rejected")
	}
}

// The ingest path fills only what the sender left unset.
func TestApplyBodyNeverOverwrites(t *testing.T) {
	lr := plog.NewLogRecord()
	lr.Body().SetStr(`{"level":"error","message":"boom","ts":"2026-07-11T10:00:00Z"}`)

	ApplyBodyText(lr, lr.Body().Str())
	if lr.SeverityNumber() != plog.SeverityNumberError {
		t.Fatalf("severity = %v", lr.SeverityNumber())
	}
	if lr.Timestamp() == 0 {
		t.Fatal("timestamp not filled from body")
	}

	lr2 := plog.NewLogRecord()
	lr2.Body().SetStr(`{"level":"error","message":"boom"}`)
	lr2.SetSeverityNumber(plog.SeverityNumberInfo)
	lr2.SetSeverityText("INFO")
	ApplyBodyText(lr2, lr2.Body().Str())
	if lr2.SeverityNumber() != plog.SeverityNumberInfo {
		t.Fatalf("sender severity overwritten: %v", lr2.SeverityNumber())
	}
}

// A zone-less timestamp is read as UTC and may be hours off, so it never displaces a
// producer timestamp. One that states its zone always may.
func TestZonelessParsedTimeKeepsTheProducerTimestamp(t *testing.T) {
	ingest := time.Date(2026, 1, 2, 8, 4, 5, 0, time.UTC)
	// New York wall clock for the same instant, without a zone.
	lr := newRecord()
	lr.SetTimestamp(pcommon.NewTimestampFromTime(ingest))
	before := obs.LogEnrichTimeRejected.Value()
	Apply(lr, "2026-01-02 03:04:05 INFO handled request")
	if got := lr.Timestamp().AsTime(); !got.Equal(ingest) {
		t.Errorf("timestamp = %v, want the producer's %v", got, ingest)
	}
	if got := obs.LogEnrichTimeRejected.Value() - before; got != 1 {
		t.Errorf("kubescrape_log_enrich_time_rejected_total moved by %v, want 1", got)
	}
	// Only the timestamp is in doubt; the severity still applies.
	if lr.SeverityNumber() != plog.SeverityNumberInfo {
		t.Errorf("severity = %v, want info", lr.SeverityNumber())
	}

	// However small or large the displacement.
	for _, line := range []string{
		"2026-01-02 08:04:03 INFO handled request",              // seconds apart
		"2026-01-02 08:01:05 INFO handled request",              // three minutes
		"2026-01-02 01:22:37 INFO handled request",              // hours, off any grid
		"2019-03-04 05:06:07 INFO handled request",              // years
		"2026-01-02 02:19:05 INFO handled request",              // +05:45 (Nepal)
		"2026-01-01 18:04:05 INFO handled request",              // +14:00 (Kiribati), the largest
		"2026/01/02 03:04:05 [info] handled request",            // slash date
		"I0102 03:04:05.123456       1 controller.go:42] hello", // klog
	} {
		lr := newRecord()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(ingest))
		before := obs.LogEnrichTimeRejected.Value()
		Apply(lr, line)
		if got := lr.Timestamp().AsTime(); !got.Equal(ingest) {
			t.Errorf("line %q: timestamp = %v, want the producer's %v", line, got, ingest)
		}
		if got := obs.LogEnrichTimeRejected.Value() - before; got != 1 {
			t.Errorf("line %q: rejection counted %v times, want 1", line, got)
		}
	}

	// A timestamp with an offset is an instant, and wins however far it is from the ingest
	// time: archives and backfills legitimately read years old.
	for _, line := range []string{
		"2019-03-04T05:06:07Z INFO handled request",           // years old, UTC
		"2019-03-04 05:06:07.000 +02:00 [main] INFO: handled", // offset after a space
		`{"@t":"2019-03-04T05:06:07Z","@l":"Info","@m":"x"}`,  // JSON
		`ts=2019-03-04T05:06:07Z level=info msg=x`,            // logfmt
	} {
		lr := newRecord()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(ingest))
		before := obs.LogEnrichTimeRejected.Value()
		Apply(lr, line)
		if got := lr.Timestamp().AsTime(); got.Equal(ingest) {
			t.Errorf("line %q: kept the producer timestamp; a zoned parsed time must win", line)
		}
		if got := obs.LogEnrichTimeRejected.Value() - before; got != 0 {
			t.Errorf("line %q: counted as rejected (%v)", line, got)
		}
	}

	zoned := newRecord()
	zoned.SetTimestamp(pcommon.NewTimestampFromTime(ingest))
	Apply(zoned, "2026-01-02T03:04:05-05:00 INFO handled request")
	if got := zoned.Timestamp().AsTime(); !got.Equal(ingest) {
		t.Errorf("timestamp = %v, want %v", got, ingest)
	}

	// With no producer timestamp the parsed time is taken as it is, so plain (non-CRI)
	// archives keep their times.
	none := newRecord()
	before = obs.LogEnrichTimeRejected.Value()
	Apply(none, "2019-03-04 05:06:07 INFO handled request")
	if got := none.Timestamp().AsTime(); !got.Equal(time.Date(2019, 3, 4, 5, 6, 7, 0, time.UTC)) {
		t.Errorf("timestamp = %v, want the parsed 2019-03-04", got)
	}
	if got := obs.LogEnrichTimeRejected.Value() - before; got != 0 {
		t.Errorf("counted as rejected (%v) with no producer timestamp to keep", got)
	}

	// The same on the ingest path when the sender set no timestamp.
	body := plog.NewLogRecord()
	body.Body().SetStr("2019-03-04 05:06:07 INFO handled request")
	ApplyBodyText(body, body.Body().Str())
	if got := body.Timestamp().AsTime(); !got.Equal(time.Date(2019, 3, 4, 5, 6, 7, 0, time.UTC)) {
		t.Errorf("ApplyBodyText timestamp = %v, want the parsed 2019-03-04", got)
	}
}

// An OTLP timestamp is uint64 nanoseconds: an instant before 1970 or past the range wraps
// to a wrong time. Such a stamp is refused and counted like a zone-less one, and the
// record keeps what it had (0 when unset).
func TestUnrepresentableParsedTimeIsRefused(t *testing.T) {
	ingest := time.Date(2026, 1, 2, 8, 4, 5, 0, time.UTC)
	for _, line := range []string{
		`{"time":"1969-12-31T23:59:59Z","msg":"x"}`,
		`{"ts":"1900-01-01T00:00:00Z","msg":"x"}`,
		`{"timestamp":"1600-01-01T00:00:00Z","msg":"x"}`,
		`{"time":"0001-01-02T00:00:00Z","msg":"x"}`,
		`{"time":"1970-01-01T00:00:00Z","msg":"x"}`, // zero is "unset" on the wire
		`{"time":"2300-01-01T00:00:00Z","msg":"x"}`,
	} {
		for _, producer := range []time.Time{ingest, {}} {
			lr := newRecord()
			var want pcommon.Timestamp
			if !producer.IsZero() {
				want = pcommon.NewTimestampFromTime(producer)
				lr.SetTimestamp(want)
			}
			before := obs.LogEnrichTimeRejected.Value()
			Apply(lr, line)
			if got := lr.Timestamp(); got != want {
				t.Errorf("line %s, producer %v: timestamp = %d (%v), want the untouched %d",
					line, producer, uint64(got), got.AsTime(), uint64(want))
			}
			if got := obs.LogEnrichTimeRejected.Value() - before; got != 1 {
				t.Errorf("line %s, producer %v: rejection counted %v times, want 1", line, producer, got)
			}
		}
	}
	// The edges of the representable range still win.
	for _, tc := range []struct {
		line string
		want time.Time
	}{
		{`{"time":"1970-01-01T00:00:01Z","msg":"x"}`, time.Unix(1, 0)},
		{`{"time":"2262-01-01T00:00:00Z","msg":"x"}`, time.Date(2262, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		lr := newRecord()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(ingest))
		Apply(lr, tc.line)
		if got := lr.Timestamp().AsTime(); !got.Equal(tc.want) {
			t.Errorf("line %s: timestamp = %v, want %v", tc.line, got, tc.want)
		}
	}
}

// `azure.resource_group.id` holds the full ARM resource ID, never the bare name, which
// semconv calls `azure.resource_group.name`. The keys are wire-visible.
func TestAzureAttributeKeys(t *testing.T) {
	lr := newRecord()
	line := `{"resourceId":"/SUBSCRIPTIONS/11111111-1111-1111-1111-111111111111/RESOURCEGROUPS/SHOP/PROVIDERS/MICROSOFT.WEB/SITES/ORDERS","eventCategory":"Administrative"}`
	lr.Body().SetStr(line)
	Apply(lr, line)

	want := map[string]string{
		"cloud.resource_id":       "/subscriptions/11111111-1111-1111-1111-111111111111/resourcegroups/shop/providers/microsoft.web/sites/orders",
		"azure.resource_group.id": "/subscriptions/11111111-1111-1111-1111-111111111111/resourcegroups/shop",
		"azure.event_category":    "Administrative",
	}
	for key, exp := range want {
		v, ok := lr.Attributes().Get(key)
		if !ok {
			t.Errorf("missing %s", key)
			continue
		}
		if v.Str() != exp {
			t.Errorf("%s = %q, want %q", key, v.Str(), exp)
		}
	}

	// The bare key is not semconv's and must not be emitted.
	if _, ok := lr.Attributes().Get("azure.resource_group"); ok {
		t.Error("azure.resource_group is the pre-semconv-audit key; only azure.resource_group.id may be emitted")
	}
	// Only the azurediag converter, which parses the envelope's ARM id, sets the bare
	// name.
	if _, ok := lr.Attributes().Get("azure.resource_group.name"); ok {
		t.Error("azure.resource_group.name is the converter's to set, from the envelope's own resourceId")
	}
}
