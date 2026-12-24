// SPDX-License-Identifier: MIT

package azurediag

import (
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
)

// The enricher re-derives an ARM identity from the record body, while the converter
// puts the envelope's on the OTLP resource. Shipping both would give one payload two
// values under cloud.resource_id and repeat the identity on every record.

// Identity stays on the resource; per-record Azure attributes survive the elision.
func TestIdentityIsNotDuplicatedOntoEveryRecord(t *testing.T) {
	exp := &captureExporter{}
	src := newFakeSource([][]byte{[]byte(logEnvelope)})
	r := newTestReader(Config{Exporter: exp, Chain: logchain.Config{Enrich: true}}, src)
	runUntilCommit(t, r, src)

	exp.mu.Lock()
	if len(exp.logs) == 0 {
		exp.mu.Unlock()
		t.Fatal("no payload exported")
	}
	rls := exp.logs[0].ResourceLogs()
	if rls.Len() == 0 {
		exp.mu.Unlock()
		t.Fatal("no resource logs exported")
	}
	res := rls.At(0).Resource().Attributes()
	gotID, hasID := res.Get("cloud.resource_id")
	_, hasGroup := res.Get("azure.resource_group.name")
	exp.mu.Unlock()

	if !hasID {
		t.Fatal("resource lost cloud.resource_id")
	}
	if gotID.Str() != armID {
		t.Fatalf("resource cloud.resource_id = %q, want the verbatim %q", gotID.Str(), armID)
	}
	if !hasGroup {
		t.Fatal("resource lost azure.resource_group.name")
	}

	recs := exp.records()
	if len(recs) == 0 {
		t.Fatal("no records exported")
	}
	for _, rec := range recs {
		for _, key := range []string{"cloud.resource_id", "azure.resource_group.id"} {
			if v, ok := rec.Attributes().Get(key); ok {
				t.Errorf("record still carries %s = %q; the resource already states it", key, v.Str())
			}
		}
		if _, ok := rec.Attributes().Get("azure.category"); !ok {
			t.Error("record lost azure.category, which varies per record and is not on the resource")
		}
	}
}

// A resource the converter could not identify leaves enrich's body-derived attributes
// as the only carrier, so they must be kept.
//
// Driven directly: enrich reads the same `resourceId` key as the envelope decoder, so
// the two cannot be made to disagree from the wire.
func TestIdentityIsKeptWhenTheResourceHasNone(t *testing.T) {
	ld := plog.NewLogs()

	identified := ld.ResourceLogs().AppendEmpty()
	identified.Resource().Attributes().PutStr("cloud.resource_id", armID)
	addRecordWithIdentity(identified.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty())

	anonymous := ld.ResourceLogs().AppendEmpty()
	anonymous.Resource().Attributes().PutStr("cloud.provider", "azure")
	addRecordWithIdentity(anonymous.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty())

	elideRedundantIdentity(ld)

	kept := identified.ScopeLogs().At(0).LogRecords().At(0).Attributes()
	for _, key := range []string{"cloud.resource_id", "azure.resource_group.id"} {
		if _, ok := kept.Get(key); ok {
			t.Errorf("identified resource: record kept %s, want it elided", key)
		}
	}
	if _, ok := kept.Get("azure.category"); !ok {
		t.Error("identified resource: record lost azure.category")
	}

	orphan := anonymous.ScopeLogs().At(0).LogRecords().At(0).Attributes()
	for _, key := range []string{"cloud.resource_id", "azure.resource_group.id"} {
		if _, ok := orphan.Get(key); !ok {
			t.Errorf("unidentified resource: record lost %s, so the identity is now nowhere", key)
		}
	}
}

func addRecordWithIdentity(lr plog.LogRecord) {
	a := lr.Attributes()
	a.PutStr("cloud.resource_id", "/subscriptions/s/resourcegroups/rg/providers/x/y/z")
	a.PutStr("azure.resource_group.id", "/subscriptions/s/resourcegroups/rg")
	a.PutStr("azure.category", "AppLogs")
}

// azure.category (from the envelope's `category`) and azure.event_category (from an
// `eventCategory` key in the body) look like duplicates but carry different source
// fields. Under one key, enrich's body-derived value would overwrite the envelope's,
// since enrich runs after Stamp.
func TestEnvelopeCategoryAndBodyEventCategoryStayDistinct(t *testing.T) {
	const envelope = `{"records":[
  {"time":"2026-07-28T10:00:00.0000000Z","resourceId":"` + armID + `","category":"SQLSecurityAuditEvents","eventCategory":"Administrative","level":"Warning","operationName":"AuditEvent"}
]}`
	exp := &captureExporter{}
	src := newFakeSource([][]byte{[]byte(envelope)})
	r := newTestReader(Config{Exporter: exp, Chain: logchain.Config{Enrich: true}}, src)
	runUntilCommit(t, r, src)

	recs := exp.records()
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1", len(recs))
	}
	attrs := recs[0].Attributes()

	got, ok := attrs.Get("azure.category")
	if !ok {
		t.Fatal("record lost azure.category")
	}
	if got.Str() != "SQLSecurityAuditEvents" {
		t.Errorf("azure.category = %q, want the ENVELOPE's %q — enrich overwrote the authoritative value",
			got.Str(), "SQLSecurityAuditEvents")
	}

	ev, ok := attrs.Get("azure.event_category")
	if !ok {
		t.Fatal("record lost azure.event_category; the body's eventCategory is a separate fact")
	}
	if ev.Str() != "Administrative" {
		t.Errorf("azure.event_category = %q, want the BODY's %q", ev.Str(), "Administrative")
	}
}
