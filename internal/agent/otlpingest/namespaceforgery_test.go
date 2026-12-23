// SPDX-License-Identifier: MIT

package otlpingest

// internal/agent/route keys tenancy on k8s.namespace.name, so an
// unauthenticated sender must not decide it. The receipt-time strip removes the
// sender's claim, and enrichment owns the key for a resource it resolved.

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

type routeCapture struct{ logs []plog.Logs }

func (c *routeCapture) ExportLogs(_ context.Context, ld plog.Logs) error {
	c.logs = append(c.logs, ld)
	return nil
}
func (c *routeCapture) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

// A sender-set k8s.namespace.name must not change which tenant's endpoint a
// push lands on.
func TestResolvedNamespaceBeatsASenderSClaimForRouting(t *testing.T) {
	def, victim := &routeCapture{}, &routeCapture{}
	router := route.New(def, []route.Destination{
		{Name: "payments", Namespaces: []string{"payments"}, Exporter: victim},
	})
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: router,
	})

	push := func(forge bool) plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("container.id", "cafe01") // resolves to ns default
		if forge {
			rl.Resource().Attributes().PutStr("k8s.namespace.name", "payments")
		}
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("forged audit line")
		return ld
	}

	if err := grpcExportLogs(s, push(true)); err != nil {
		t.Fatal(err)
	}
	if len(victim.logs) != 0 {
		res := victim.logs[0].ResourceLogs().At(0).Resource().Attributes()
		t.Fatalf("a sender in namespace default reached the payments route by declaring "+
			"k8s.namespace.name=payments; the resource it delivered was %v", res.AsRaw())
	}
	if len(def.logs) != 1 {
		t.Fatalf("default chain got %d payloads, want 1", len(def.logs))
	}
	got := def.logs[0].ResourceLogs().At(0).Resource().Attributes()
	if v, _ := got.Get("k8s.namespace.name"); v.Str() != "default" {
		t.Errorf("k8s.namespace.name = %q, want the resolved default", v.Str())
	}
	if v, _ := got.Get("service.namespace"); v.Str() != "default" {
		t.Errorf("service.namespace = %q: the receiver's two spellings of the same fact must agree",
			v.Str())
	}

	// The unforged push routes identically.
	if err := grpcExportLogs(s, push(false)); err != nil {
		t.Fatal(err)
	}
	if len(def.logs) != 2 || len(victim.logs) != 0 {
		t.Errorf("control push: default=%d victim=%d, want 2 and 0", len(def.logs), len(victim.logs))
	}
}

// The strip must name the routing key and its identity siblings but not the
// lookup keys: it runs before enrichment, so stripping those would leave
// nothing resolvable.
func TestSenderIdentityStripNamesTheForgeableKeysAndNotTheLookupKeys(t *testing.T) {
	e := NewEnricher(Config{Meta: newMeta()})
	strip := e.SenderIdentityStrip()

	for _, k := range []string{
		"k8s.namespace.name", "k8s.pod.name", "k8s.pod.ip",
		"k8s.container.name", "k8s.node.name", "container.name",
	} {
		if !slices.Contains(strip, k) {
			t.Errorf("%q is not stripped: a sender may still declare it", k)
		}
	}
	// The service triple is the sender's to name. Stripping these two stops no
	// attack, since service.name is sender-controlled anyway, and costs a
	// sender that cannot be resolved half its job and instance pair.
	for _, k := range []string{"service.namespace", "service.instance.id"} {
		if slices.Contains(strip, k) {
			t.Errorf("%q is stripped: nothing in kubescrape reads it, an attacker walks around it via "+
				"service.name, and an unresolvable sender loses it outright", k)
		}
	}
	for _, k := range append(slices.Clone(DefaultContainerIDKeys), DefaultPodUIDKeys...) {
		if slices.Contains(strip, k) {
			t.Errorf("%q is stripped, and it is the key enrichment resolves BY: the receiver would "+
				"attribute nothing at all", k)
		}
	}
	if slices.Contains(strip, "service.name") {
		t.Error("service.name is stripped: naming its own service is the sender's business")
	}
	// Every reserved-identity key must be stripped, a lookup key, or
	// sender-controlled, so a new reserved key cannot fall between the three.
	lookups := append(slices.Clone(DefaultContainerIDKeys), DefaultPodUIDKeys...)
	for _, k := range attrs.ReservedIdentityKeys() {
		if slices.Contains(strip, k) || slices.Contains(lookups, k) ||
			k == "service.namespace" || k == "service.instance.id" {
			continue
		}
		t.Errorf("%q is neither stripped, nor a lookup key, nor sender-controlled", k)
	}
}

// With custom lookup keys the strip list must follow, or the receiver strips
// its own attribution input.
func TestSenderIdentityStripFollowsTheConfiguredLookupKeys(t *testing.T) {
	e := NewEnricher(Config{Meta: newMeta(), ContainerIDKeys: []string{"k8s.container.name"}})
	strip := e.SenderIdentityStrip()
	if slices.Contains(strip, "k8s.container.name") {
		t.Error("the configured lookup key is stripped")
	}
	if !slices.Contains(strip, "container.id") {
		t.Error("container.id is no longer a lookup key here and must be stripped")
	}
}

// Nothing resolves here, so only the strip touches the resource: the routing
// key must go, and the sender's service triple must survive whole.
func TestUnresolvableSenderKeepsItsServiceTripleAndLosesTheRoutingKey(t *testing.T) {
	e := NewEnricher(Config{Meta: newMeta()})
	s := NewServer(ServerConfig{
		Enricher:      e,
		ReservedAttrs: ReservedAttrs{Identity: e.SenderIdentityStrip()},
	})

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	at := rl.Resource().Attributes()
	at.PutStr("service.name", "checkout")
	at.PutStr("service.namespace", "shop")
	at.PutStr("service.instance.id", "checkout-7c9f-abcde")
	at.PutStr("k8s.namespace.name", "another-tenant")
	at.PutStr("k8s.pod.name", "someone-elses-pod")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hello")
	s.sanitizeLogs(ld)

	for _, keep := range []string{"service.name", "service.namespace", "service.instance.id"} {
		if _, ok := at.Get(keep); !ok {
			t.Errorf("%q was stripped from a sender nothing here can resolve, so nothing will put it "+
				"back: the sender names ITSELF with it and kubescrape reads none of it", keep)
		}
	}
	for _, gone := range []string{"k8s.namespace.name", "k8s.pod.name"} {
		if v, ok := at.Get(gone); ok {
			t.Errorf("%s = %q survived: routing cannot tell that claim from a resolved namespace", gone, v.Str())
		}
	}
}

// Honest senders ship identity keys on every push, so the identity strip needs
// its own counter and no Warn. Sharing the plumbing marker's would make a
// healthy cluster look like it is under attack.
func TestIdentityStripIsReportedApartFromThePlumbingMarkers(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	const idKey = "k8s.namespace.name"
	s := NewServer(ServerConfig{
		Logger:        log,
		ReservedAttrs: ReservedAttrs{Resource: []string{testResKey}, Identity: []string{idKey}},
	})

	res0 := obs.IngestReservedStripped.WithLabelValues(idKey).Value()
	id0 := obs.IngestIdentityStripped.WithLabelValues(idKey).Value()

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr(idKey, "another-tenant")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hello")
	s.sanitizeLogs(ld)

	if d := obs.IngestIdentityStripped.WithLabelValues(idKey).Value() - id0; d != 1 {
		t.Errorf("kubescrape_ingest_identity_stripped_total{key=%q} moved %v, want 1", idKey, d)
	}
	if d := obs.IngestReservedStripped.WithLabelValues(idKey).Value() - res0; d != 0 {
		t.Errorf("the identity strip moved kubescrape_ingest_reserved_stripped_total{key=%q} by %v: "+
			"that series' help says these keys are kubescrape's own plumbing, and an operator alerting "+
			"on it would page on every well-behaved sender in the cluster", idKey, d)
	}
	out := buf.String()
	if strings.Contains(out, "level=WARN") {
		t.Errorf("stripping a sender's own identity logged a WARN: %s", out)
	}
	if strings.Contains(out, "plumbing") {
		t.Errorf("the log line calls a sender's own identity attribute kubescrape plumbing: %s", out)
	}
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, idKey) {
		t.Errorf("the strip went unreported at debug level: %s", out)
	}
}

// The strip covers resources only, so a pushed record may still carry
// k8s.namespace.name. The resolver ranks resolved-identity keys
// resource-first, so rules and metric labels must not read the record's claim
// as its identity.
func TestRecordNamespaceCannotSatisfyANamespaceAllowlist(t *testing.T) {
	allow := func(ns string) *logline.LineFilter {
		t.Helper()
		f, err := logline.NewLineFilter([]logline.LineRule{
			{Action: "keep", Match: []string{"k8s.namespace.name=" + ns}},
			{Action: "drop", MatchRegexp: []string{"__line__=.*"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	push := func() plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("container.id", "cafe01") // resolves to ns default
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetStr("forged audit line")
		lr.Attributes().PutStr("k8s.namespace.name", "payments")
		return ld
	}

	exp := &captureExporter{}
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp, Rules: allow("payments")})
	if err := grpcExportLogs(s, push()); err != nil {
		t.Fatal(err)
	}
	if n := len(exp.logs); n != 0 {
		t.Fatalf("a record declaring k8s.namespace.name=payments on a resource resolved to default passed "+
			"the payments allowlist (%d export(s))", n)
	}

	// Under the allowlist for the namespace it resolved to, the push is kept.
	exp = &captureExporter{}
	s = NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp, Rules: allow("default")})
	if err := grpcExportLogs(s, push()); err != nil {
		t.Fatal(err)
	}
	if len(exp.logs) != 1 || exp.logs[0].LogRecordCount() != 1 {
		t.Fatalf("the default allowlist dropped a record whose resource resolved to default: %d export(s)", len(exp.logs))
	}
}
