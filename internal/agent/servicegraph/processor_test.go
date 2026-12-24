// SPDX-License-Identifier: MIT

package servicegraph

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/cumagg"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

type sgSpan struct {
	name     string
	kind     ptrace.SpanKind
	status   ptrace.StatusCode
	dur      float64
	traceID  pcommon.TraceID
	spanID   pcommon.SpanID
	parentID pcommon.SpanID
	attrs    map[string]string
}

func sgTraces(service string, spans ...sgSpan) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	if service != "" {
		rs.Resource().Attributes().PutStr(attrServiceName, service)
	}
	ss := rs.ScopeSpans().AppendEmpty()
	base := pcommon.Timestamp(1_700_000_000 * 1e9)
	for _, sp := range spans {
		s := ss.Spans().AppendEmpty()
		s.SetName(sp.name)
		s.SetKind(sp.kind)
		s.Status().SetCode(sp.status)
		s.SetStartTimestamp(base)
		s.SetEndTimestamp(base + pcommon.Timestamp(sp.dur*float64(time.Second)))
		s.SetTraceID(sp.traceID)
		s.SetSpanID(sp.spanID)
		s.SetParentSpanID(sp.parentID)
		for k, v := range sp.attrs {
			s.Attributes().PutStr(k, v)
		}
	}
	return td
}

type pairSink struct{ edges []Edge }

// The dimension slice belongs to the pairing store, which recycles it as soon as
// RecordAt returns, so a sink that retains edges must clone them.
func (s *pairSink) RecordAt(e Edge, _ time.Time) { s.edges = append(s.edges, cloneEdge(e)) }

func (s *pairSink) only(t *testing.T) Edge {
	t.Helper()
	if len(s.edges) != 1 {
		t.Fatalf("edges = %d (%+v), want 1", len(s.edges), s.edges)
	}
	return s.edges[0]
}

func newTestProcessor(t *testing.T, cfg Config) (*Processor, *pairSink, *time.Time) {
	t.Helper()
	sink := &pairSink{}
	p := NewProcessor(cfg, sink, nil)
	clock := t0
	p.now = func() time.Time { return clock }
	return p, sink, &clock
}

// clientSpan and serverSpan are one request's two halves: the server's parent is
// the client's span id.
func clientSpan(dur float64, attrs map[string]string) sgSpan {
	return sgSpan{name: "GET /orders", kind: ptrace.SpanKindClient, dur: dur,
		traceID: traceID(1), spanID: spanID(1), attrs: attrs}
}

func serverSpan(dur float64, attrs map[string]string) sgSpan {
	return sgSpan{name: "GET /orders", kind: ptrace.SpanKindServer, dur: dur,
		traceID: traceID(1), spanID: spanID(2), parentID: spanID(1), attrs: attrs}
}

// producerSpan and consumerSpan are a messaging hop's two halves, keyed like
// clientSpan and serverSpan.
func producerSpan(dur float64, attrs map[string]string) sgSpan {
	return sgSpan{name: "publish orders", kind: ptrace.SpanKindProducer, dur: dur,
		traceID: traceID(1), spanID: spanID(1), attrs: attrs}
}

func consumerSpan(dur float64, attrs map[string]string) sgSpan {
	return sgSpan{name: "consume orders", kind: ptrace.SpanKindConsumer, dur: dur,
		traceID: traceID(1), spanID: spanID(2), parentID: spanID(1), attrs: attrs}
}

// Without the guard the epoch offset would be the duration, and would stay in the sum.
func TestSpanWithoutAStartHasZeroDuration(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{})
	for service, sp := range map[string]sgSpan{"frontend": clientSpan(0.2, nil), "checkout": serverSpan(0.1, nil)} {
		td := sgTraces(service, sp)
		td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetStartTimestamp(0)
		p.Consume(td)
	}
	if e := sink.only(t); e.ClientSeconds != 0 || e.ServerSeconds != 0 {
		t.Fatalf("client, server seconds = %v, %v, want 0, 0", e.ClientSeconds, e.ServerSeconds)
	}
}

func TestConsumePairsAcrossBatches(t *testing.T) {
	for _, tc := range []struct {
		name        string
		serverFirst bool
	}{
		{"client first", false},
		{"server first", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, sink, _ := newTestProcessor(t, Config{})
			client := sgTraces("checkout", clientSpan(0.30, nil))
			server := sgTraces("orders", serverSpan(0.25, nil))
			if tc.serverFirst {
				client, server = server, client
			}
			p.Consume(client)
			p.Consume(server)

			e := sink.only(t)
			if e.ClientService != "checkout" || e.ServerService != "orders" {
				t.Fatalf("services = %q -> %q", e.ClientService, e.ServerService)
			}
			if !e.HaveClient || !e.HaveServer {
				t.Fatalf("have flags = %v/%v", e.HaveClient, e.HaveServer)
			}
			if e.ClientSeconds != 0.30 || e.ServerSeconds != 0.25 {
				t.Fatalf("durations = %v/%v, want each side's own in seconds", e.ClientSeconds, e.ServerSeconds)
			}
			if e.Connection != ConnectionUnknown {
				t.Fatalf("connection = %q, want unset for a plain call", e.Connection)
			}
		})
	}
}

func TestConsumePairsWithinOneBatch(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{})
	td := sgTraces("checkout", clientSpan(0.1, nil), serverSpan(0.05, nil))
	p.Consume(td)
	// Both spans came from one resource, so the edge is checkout->checkout.
	if e := sink.only(t); !e.HaveClient || !e.HaveServer {
		t.Fatalf("edge = %+v, want both halves", e)
	}
}

func TestConsumeProducerConsumerIsMessaging(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{})
	p.Consume(sgTraces("checkout", sgSpan{kind: ptrace.SpanKindProducer, dur: 0.01,
		traceID: traceID(1), spanID: spanID(1)}))
	p.Consume(sgTraces("shipping", sgSpan{kind: ptrace.SpanKindConsumer, dur: 0.02,
		traceID: traceID(1), spanID: spanID(2), parentID: spanID(1)}))

	e := sink.only(t)
	if e.Connection != ConnectionMessagingSystem {
		t.Fatalf("connection = %q, want %q", e.Connection, ConnectionMessagingSystem)
	}
	if e.ClientService != "checkout" || e.ServerService != "shipping" {
		t.Fatalf("services = %q -> %q, want producer as the client half", e.ClientService, e.ServerService)
	}
}

// A consumer whose producer never arrives pairs with a virtual node and keeps the
// messaging classification.
func TestConsumeConsumerOnlyKeepsMessaging(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s"})
	p.Consume(sgTraces("shipping", sgSpan{kind: ptrace.SpanKindConsumer, dur: 0.02,
		traceID: traceID(1), spanID: spanID(2), parentID: spanID(1),
		attrs: map[string]string{"peer.service": "orders-queue"}}))
	*clock = t0.Add(time.Second)
	p.Sweep()

	e := sink.only(t)
	if e.Connection != ConnectionMessagingSystem || e.VirtualNode != virtualNodeClient {
		t.Fatalf("edge = %+v, want a messaging edge with a virtual client", e)
	}
	if e.ClientService != "orders-queue" || e.ServerService != "shipping" {
		t.Fatalf("services = %q -> %q", e.ClientService, e.ServerService)
	}
}

func TestConsumeDatabaseClassification(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  ptrace.SpanKind
		attrs map[string]string
		want  ConnectionType
	}{
		{"db.system on the client", ptrace.SpanKindClient, map[string]string{"db.system": "postgresql"}, ConnectionDatabase},
		{"db.name on the client", ptrace.SpanKindClient, map[string]string{"db.name": "orders"}, ConnectionDatabase},
		{"current semconv db.system.name", ptrace.SpanKindClient, map[string]string{"db.system.name": "postgresql"}, ConnectionDatabase},
		{
			// peer.service names the node; the db.* attributes still classify it.
			name: "peer.service plus db.system", kind: ptrace.SpanKindClient,
			attrs: map[string]string{"peer.service": "orders-db", "db.system": "postgresql"}, want: ConnectionDatabase,
		},
		{
			// A SERVER span carrying db.* is a service that talks to a database, not
			// the database itself.
			name: "db.system on the server", kind: ptrace.SpanKindServer,
			attrs: map[string]string{"db.system": "postgresql"}, want: ConnectionUnknown,
		},
		{"no database attributes", ptrace.SpanKindClient, nil, ConnectionUnknown},

		// Any databaseAttrs attribute overrides a producer's kind-derived
		// messaging_system, whichever spelling the SDK uses.
		{"db.name alone on a producer", ptrace.SpanKindProducer, map[string]string{"db.name": "orders"}, ConnectionDatabase},
		{
			name: "peer.service plus db.system on a producer", kind: ptrace.SpanKindProducer,
			attrs: map[string]string{"peer.service": "orders-db", "db.system": "postgresql"}, want: ConnectionDatabase,
		},
		{"db.system.name alone on a producer", ptrace.SpanKindProducer, map[string]string{"db.system.name": "postgresql"}, ConnectionDatabase},
		{"no database attributes on a producer", ptrace.SpanKindProducer, nil, ConnectionMessagingSystem},
		{
			// A CONSUMER is missing its caller, and no database ever calls in, so
			// db.* does not reclassify it.
			name: "db.system on the consumer", kind: ptrace.SpanKindConsumer,
			attrs: map[string]string{"db.system": "postgresql"}, want: ConnectionMessagingSystem,
		},
	} {
		// Both arrival orders: a classification that depended on which half
		// arrived first would split one edge across two connection_type series.
		for _, partnerFirst := range []bool{false, true} {
			order := "under test first"
			if partnerFirst {
				order = "partner first"
			}
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				p, sink, _ := newTestProcessor(t, Config{})
				var under, partner ptrace.Traces
				switch tc.kind {
				case ptrace.SpanKindClient:
					under, partner = sgTraces("checkout", clientSpan(0.1, tc.attrs)), sgTraces("orders", serverSpan(0.05, nil))
				case ptrace.SpanKindServer:
					under, partner = sgTraces("orders", serverSpan(0.05, tc.attrs)), sgTraces("checkout", clientSpan(0.1, nil))
				case ptrace.SpanKindProducer:
					under, partner = sgTraces("checkout", producerSpan(0.1, tc.attrs)), sgTraces("shipping", consumerSpan(0.05, nil))
				case ptrace.SpanKindConsumer:
					under, partner = sgTraces("shipping", consumerSpan(0.05, tc.attrs)), sgTraces("checkout", producerSpan(0.1, nil))
				}
				if partnerFirst {
					p.Consume(partner)
					p.Consume(under)
				} else {
					p.Consume(under)
					p.Consume(partner)
				}
				if e := sink.only(t); e.Connection != tc.want {
					t.Fatalf("connection = %q, want %q", e.Connection, tc.want)
				}
			})
		}
	}
}

// Peer attributes are consulted in configured order; the first present one wins.
func TestConsumeVirtualNodePeerPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attrs    map[string]string
		wantPeer string
		wantConn ConnectionType
	}{
		{"peer.service", map[string]string{"peer.service": "stripe-api"}, "stripe-api", ConnectionVirtualNode},
		{"db.name", map[string]string{"db.name": "orders"}, "orders", ConnectionDatabase},
		{"db.system", map[string]string{"db.system": "postgresql"}, "postgresql", ConnectionDatabase},
		{
			name:     "peer.service beats db.name and db.system",
			attrs:    map[string]string{"db.system": "postgresql", "db.name": "orders", "peer.service": "orders-db"},
			wantPeer: "orders-db", wantConn: ConnectionDatabase,
		},
		{
			name:     "db.name beats db.system",
			attrs:    map[string]string{"db.system": "postgresql", "db.name": "orders"},
			wantPeer: "orders", wantConn: ConnectionDatabase,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, sink, clock := newTestProcessor(t, Config{Wait: "1s"})
			p.Consume(sgTraces("checkout", clientSpan(0.1, tc.attrs)))
			*clock = t0.Add(time.Second)
			p.Sweep()

			e := sink.only(t)
			if e.ServerService != tc.wantPeer || e.VirtualNode != virtualNodeServer {
				t.Fatalf("edge = %+v, want server %q synthesized", e, tc.wantPeer)
			}
			if e.ClientService != "checkout" || !e.HaveClient || e.HaveServer {
				t.Fatalf("edge = %+v, want the client half only", e)
			}
			if e.Connection != tc.wantConn {
				t.Fatalf("connection = %q, want %q", e.Connection, tc.wantConn)
			}
			if s := p.Stats(); s.VirtualNode != 1 || s.Unpaired != 0 || s.Items != 0 {
				t.Fatalf("stats = %+v", s)
			}
		})
	}
}

func TestConsumeVirtualNodesDisabled(t *testing.T) {
	// nil takes the default list; an empty one disables virtual nodes.
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s", VirtualNodePeerAttributes: []string{}})
	p.Consume(sgTraces("checkout", clientSpan(0.1, map[string]string{"peer.service": "stripe-api"})))
	*clock = t0.Add(time.Second)
	p.Sweep()
	if len(sink.edges) != 0 {
		t.Fatalf("edges = %+v, want none with virtual nodes disabled", sink.edges)
	}
	if s := p.Stats(); s.Unpaired != 1 {
		t.Fatalf("stats = %+v, want the half counted unpaired", s)
	}
}

func TestConsumeExpiryUnpaired(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "10s"})
	p.Consume(sgTraces("checkout", clientSpan(0.1, nil)))

	*clock = t0.Add(9 * time.Second)
	p.Sweep()
	if s := p.Stats(); s.Items != 1 {
		t.Fatalf("stats = %+v, want the half still waiting before Wait", s)
	}
	*clock = t0.Add(10 * time.Second)
	p.Sweep()
	if len(sink.edges) != 0 {
		t.Fatalf("edges = %+v, want none: nothing named the callee", sink.edges)
	}
	if s := p.Stats(); s.Unpaired != 1 || s.Items != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// Consume itself expires, so a busy shard does not grow to MaxItems between Sweep
// ticks.
func TestConsumeExpiresIncrementally(t *testing.T) {
	p, _, clock := newTestProcessor(t, Config{Wait: "1s"})
	p.Consume(sgTraces("checkout", clientSpan(0.1, nil)))
	*clock = t0.Add(time.Second)
	p.Consume(sgTraces("other", sgSpan{kind: ptrace.SpanKindClient, dur: 0.1,
		traceID: traceID(2), spanID: spanID(1)}))
	s := p.Stats()
	if s.Unpaired != 1 || s.Items != 1 {
		t.Fatalf("stats = %+v, want the first half expired by the second Consume", s)
	}
}

func TestConsumeFailedFromEitherSide(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		clientBad, serverBad bool
		want                 bool
	}{
		{"neither", false, false, false},
		{"client errored", true, false, true},
		{"server errored", false, true, true},
		{"both errored", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, sink, _ := newTestProcessor(t, Config{})
			c := clientSpan(0.1, nil)
			s := serverSpan(0.05, nil)
			if tc.clientBad {
				c.status = ptrace.StatusCodeError
			}
			if tc.serverBad {
				s.status = ptrace.StatusCodeError
			}
			p.Consume(sgTraces("checkout", c))
			p.Consume(sgTraces("orders", s))
			if e := sink.only(t); e.Failed != tc.want {
				t.Fatalf("Failed = %v, want %v", e.Failed, tc.want)
			}
		})
	}
}

func TestConsumeDimensions(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{Dimensions: []string{"http.method", "k8s.cluster.name", "absent"}})
	// k8s.cluster.name is only on the resource, the documented fallback.
	td := sgTraces("checkout", clientSpan(0.1, map[string]string{"http.method": "GET"}))
	td.ResourceSpans().At(0).Resource().Attributes().PutStr("k8s.cluster.name", "prod")
	p.Consume(td)
	p.Consume(sgTraces("orders", serverSpan(0.05, map[string]string{"http.method": "GET"})))

	e := sink.only(t)
	// The order is part of the contract (the metric layer keys a series on it):
	// the client half's dimensions in configured order, then the server half's.
	want := []EdgeDimension{
		{"client_http.method", "GET"},
		{"client_k8s.cluster.name", "prod"},
		{"server_http.method", "GET"},
	}
	if !slices.Equal(e.Dimensions, want) {
		t.Fatalf("dimensions = %v, want %v", e.Dimensions, want)
	}
}

// Each half carries its own span id. The server half's is not the id it paired on:
// that is its parent's, the client's span.
func TestConsumeCarriesExemplarIDs(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{})
	p.Consume(sgTraces("checkout", clientSpan(0.30, nil)))
	p.Consume(sgTraces("orders", serverSpan(0.25, nil)))

	e := sink.only(t)
	if e.TraceID != traceID(1) {
		t.Errorf("TraceID = %v, want the trace both halves carry", e.TraceID)
	}
	if e.ClientSpanID != spanID(1) {
		t.Errorf("ClientSpanID = %v, want the client span's own id", e.ClientSpanID)
	}
	if e.ServerSpanID != spanID(2) {
		t.Errorf("ServerSpanID = %v, want the server span's OWN id, not its parent's (%v)", e.ServerSpanID, spanID(1))
	}
}

// A promoted edge keeps the ids of the half that was measured.
func TestConsumeVirtualNodeCarriesTheObservedHalfsIDs(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s"})
	p.Consume(sgTraces("checkout", clientSpan(0.30, map[string]string{"peer.service": "orders-db"})))
	*clock = t0.Add(time.Second)
	p.Sweep()

	e := sink.only(t)
	if e.TraceID != traceID(1) || e.ClientSpanID != spanID(1) {
		t.Errorf("ids = %v/%v, want the client half's", e.TraceID, e.ClientSpanID)
	}
	if (e.ServerSpanID != pcommon.SpanID{}) {
		t.Errorf("ServerSpanID = %v, want zero: no server span was ever seen", e.ServerSpanID)
	}
}

func TestConsumeTruncatesLabelValues(t *testing.T) {
	long := strings.Repeat("x", cumagg.MaxLabelBytes+10)
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s", Dimensions: []string{"http.route"}})
	p.Consume(sgTraces(long, clientSpan(0.1, map[string]string{
		"peer.service": long,
		"http.route":   long,
	})))
	*clock = t0.Add(time.Second)
	p.Sweep()

	e := sink.only(t)
	if len(e.ClientService) != cumagg.MaxLabelBytes {
		t.Fatalf("client service len = %d, want %d", len(e.ClientService), cumagg.MaxLabelBytes)
	}
	if len(e.ServerService) != cumagg.MaxLabelBytes {
		t.Fatalf("peer len = %d, want %d", len(e.ServerService), cumagg.MaxLabelBytes)
	}
	if v := dimsOf(e)["client_http.route"]; len(v) != cumagg.MaxLabelBytes {
		t.Fatalf("dimension len = %d, want %d", len(v), cumagg.MaxLabelBytes)
	}
}

// INTERNAL and UNSPECIFIED spans are not a call between services, and a span with
// no trace id cannot be keyed.
func TestConsumeIgnoresUnpairableSpans(t *testing.T) {
	for _, tc := range []struct {
		name          string
		span          sgSpan
		wantUnkeyable uint64
	}{
		{"internal", sgSpan{kind: ptrace.SpanKindInternal, traceID: traceID(1), spanID: spanID(1)}, 0},
		{"unspecified", sgSpan{kind: ptrace.SpanKindUnspecified, traceID: traceID(1), spanID: spanID(1)}, 0},
		{"no trace id", sgSpan{kind: ptrace.SpanKindClient, spanID: spanID(1)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, _ := newTestProcessor(t, Config{})
			p.Consume(sgTraces("checkout", tc.span))
			s := p.Stats()
			if s.Items != 0 {
				t.Fatalf("items = %d, want the span ignored", s.Items)
			}
			if s.Unkeyable != tc.wantUnkeyable {
				t.Fatalf("unkeyable = %d, want %d", s.Unkeyable, tc.wantUnkeyable)
			}
		})
	}
}

// A resource without a service.name has no graph node to name: storing its spans
// would mint a ""-labeled vertex shared by every such sender. They are skipped and
// counted, and the batch itself is left untouched for forwarding.
func TestConsumeSkipsResourcesWithoutServiceName(t *testing.T) {
	p, sink, _ := newTestProcessor(t, Config{})

	// A named resource with a complete pair, one with no service.name (two spans)
	// and one with an empty service.name (one span).
	td := sgTraces("checkout", clientSpan(0.1, nil), serverSpan(0.05, nil))
	anon := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	for i := range byte(2) {
		s := anon.AppendEmpty()
		s.SetName("orphan")
		s.SetKind(ptrace.SpanKindClient)
		s.SetTraceID(traceID(7))
		s.SetSpanID(spanID(i + 1))
	}
	empty := td.ResourceSpans().AppendEmpty()
	empty.Resource().Attributes().PutStr(attrServiceName, "")
	s := empty.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	s.SetName("orphan")
	s.SetKind(ptrace.SpanKindClient)
	s.SetTraceID(traceID(8))
	s.SetSpanID(spanID(1))

	before := obs.ServiceGraphUnnamed.Value()
	p.Consume(td)

	if got := obs.ServiceGraphUnnamed.Value() - before; got != 3 {
		t.Errorf("unnamed counter delta = %v, want 3 (every span of both nameless resources)", got)
	}
	if e := sink.only(t); e.ClientService != "checkout" || !e.HaveClient || !e.HaveServer {
		t.Fatalf("edge = %+v, want the named resource's pair", e)
	}
	// Nothing from the nameless resources reached the store, and none of it counts
	// as unkeyable: their ids are fine.
	if st := p.Stats(); st.Items != 0 || st.Unkeyable != 0 {
		t.Fatalf("stats = %+v, want no half-edge and no unkeyable count from the skipped resources", st)
	}
	if n := td.SpanCount(); n != 5 {
		t.Fatalf("SpanCount = %d after Consume, want 5 (Consume must not mutate the batch)", n)
	}
}

// A root server span keys under the zero span id, where no client half can arrive.
// It must promote against its peer attribute: the graph's entry edge.
func TestConsumeRootServerSpanBecomesEntryEdge(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s"})
	p.Consume(sgTraces("frontend", sgSpan{kind: ptrace.SpanKindServer, dur: 0.2,
		traceID: traceID(1), spanID: spanID(1),
		attrs: map[string]string{"peer.service": "user"}}))
	*clock = t0.Add(time.Second)
	p.Sweep()

	e := sink.only(t)
	if e.ClientService != "user" || e.ServerService != "frontend" || e.VirtualNode != virtualNodeClient {
		t.Fatalf("edge = %+v, want user -> frontend with a virtual client", e)
	}
}

func TestConsumeMaxItemsDrops(t *testing.T) {
	p, _, _ := newTestProcessor(t, Config{MaxItems: 2})
	spans := make([]sgSpan, 5)
	for i := range spans {
		spans[i] = sgSpan{kind: ptrace.SpanKindClient, dur: 0.1, traceID: traceID(1), spanID: spanID(byte(i + 1))}
	}
	p.Consume(sgTraces("checkout", spans...))
	if s := p.Stats(); s.Items != 2 || s.Dropped != 3 {
		t.Fatalf("stats = %+v, want 2 held and 3 refused", s)
	}
}

// One Sweep must retire everything due, not expirePerHold of it. The tick interval
// promises a promotable half-edge reaches the graph within 1.5x wait; a bounded
// pass per tick would make that delay grow with the backlog.
func TestSweepDrainsEverythingDue(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "1s", MaxItems: expirePerHold * 4})
	total := expirePerHold*2 + 100
	spans := make([]sgSpan, total)
	for i := range spans {
		// Both ids start at 1, since a zero trace or span id is unkeyable.
		// peer.service makes each half promotable, so the drain is observable as
		// edges reaching the sink.
		spans[i] = sgSpan{kind: ptrace.SpanKindClient, dur: 0.1,
			traceID: traceID(byte(i/200) + 1), spanID: spanID(byte(i%200) + 1),
			attrs: map[string]string{"peer.service": "orders"}}
	}
	p.Consume(sgTraces("checkout", spans...))
	if s := p.Stats(); s.Items != total {
		t.Fatalf("items = %d, want %d distinct keys", s.Items, total)
	}

	*clock = t0.Add(time.Second)
	p.Sweep()
	if s := p.Stats(); s.Items != 0 {
		t.Fatalf("items = %d after one Sweep, want 0: %d of %d due half-edges wait for a later tick, "+
			"so the promotion delay is a rate rather than the 1.5x wait the cadence promises",
			s.Items, s.Items, total)
	}
	if len(sink.edges) != total {
		t.Fatalf("sink got %d edges, want %d: the drained halves must reach the graph as virtual nodes", len(sink.edges), total)
	}
}

// sweepDue's drain must release the mutex every budget: every concurrent Consume
// needs it, so one long hold would stall ingest in proportion to MaxItems.
//
// The release is observed through kubescrape_service_graph_expired_total, which
// expire bumps strictly between two holds. The edge index at which the sink first
// sees it move is the size of the first hold.
func TestSweepReleasesTheMutexEveryBudget(t *testing.T) {
	total := expirePerHold*2 + 100
	sink := &passWatchSink{}
	p := NewProcessor(Config{Wait: "1s", MaxItems: total * 2}, sink, discardLog())
	clock := t0
	p.now = func() time.Time { return clock }

	p.Consume(unpairableClientSpans(0, total))
	if s := p.Stats(); s.Items != total {
		t.Fatalf("items = %d, want %d distinct keys", s.Items, total)
	}

	sink.watch = true
	base := obs.ServiceGraphExpired.Value()
	clock = t0.Add(time.Second)
	p.Sweep()

	if len(sink.seen) != total {
		t.Fatalf("sink saw %d edges, want %d", len(sink.seen), total)
	}
	// The first index whose reading has moved off base is the number of edges the
	// first hold retired.
	first := len(sink.seen)
	for i, v := range sink.seen {
		if v != base {
			first = i
			break
		}
	}
	if first == len(sink.seen) {
		t.Fatalf("all %d retirements happened inside ONE lock hold: a deep store stalls every "+
			"concurrent Consume, and the sink, for the whole drain", total)
	}
	if first != expirePerHold {
		t.Fatalf("the first lock release came after %d retirements, want expirePerHold = %d: "+
			"the per-hold ceiling is not the constant that documents it", first, expirePerHold)
	}
}

// passWatchSink records the expiry counter at each emitted edge. It is called only
// from the sweeping goroutine, under the pairing mutex.
type passWatchSink struct {
	watch bool
	seen  []float64
}

func (s *passWatchSink) RecordAt(Edge, time.Time) {
	if s.watch {
		s.seen = append(s.seen, obs.ServiceGraphExpired.Value())
	}
}

// A sweep retires only what is due: draining further would destroy half-edges
// whose partner is still in flight.
func TestSweepLeavesUndueHalvesAlone(t *testing.T) {
	p, sink, clock := newTestProcessor(t, Config{Wait: "10s", MaxItems: 100})
	p.Consume(unpairableClientSpans(0, 10))
	*clock = t0.Add(5 * time.Second) // half a wait later
	p.Consume(unpairableClientSpans(10, 10))

	*clock = t0.Add(11 * time.Second) // the first ten are due, the second ten are not
	p.Sweep()
	if s := p.Stats(); s.Items != 10 {
		t.Fatalf("items = %d after Sweep, want the 10 not-yet-due halves left", s.Items)
	}
	if len(sink.edges) != 10 {
		t.Fatalf("sink got %d edges, want 10", len(sink.edges))
	}
}

// Incremental expiry must keep pace with the span rate. The batch size is the
// sender's choice, so a fixed budget per Consume falls behind on large batches and
// fills the store; the budget must scale with the batch's span count.
//
// Sweep is deliberately never called: a busy shard must need no help from it.
func TestExpiryKeepsUpAtRealisticRates(t *testing.T) {
	const (
		spansPerBatch = 200                    // a large but ordinary OTLP push
		batchPeriod   = 200 * time.Millisecond // => 1000 spans/s
		batches       = 300                    // 60 simulated seconds, 60k spans
		wait          = 5 * time.Second
		maxItems      = 10000 // 2x the steady-state window (wait x rate = 5000)
	)
	p, _, clock := newTestProcessor(t, Config{Wait: "5s", MaxItems: maxItems})

	n := uint64(0)
	for range batches {
		spans := make([]sgSpan, spansPerBatch)
		for i := range spans {
			// Every span its own trace: each becomes a half-edge only expiry can retire.
			spans[i] = sgSpan{kind: ptrace.SpanKindClient, dur: 0.01,
				traceID: fwdTraceID(n), spanID: spanID(1)}
			n++
		}
		p.Consume(sgTraces("checkout", spans...))
		*clock = clock.Add(batchPeriod)
	}

	st := p.Stats()
	if st.Dropped != 0 {
		t.Fatalf("dropped %d spans at %d spans/s in %d-span batches: expiry is bounded by the batch COUNT, not the span rate (stats %+v)",
			st.Dropped, int(time.Second/batchPeriod)*spansPerBatch, spansPerBatch, st)
	}
	// The live set must sit near the pairing window (wait x rate = 5000), not
	// creep toward the cap.
	if want := int(wait/batchPeriod) * spansPerBatch; st.Items > want*3/2 {
		t.Fatalf("items = %d after %d spans, want about %d (one wait window): the store is growing",
			st.Items, batches*spansPerBatch, want)
	}
	if st.Unpaired == 0 {
		t.Fatalf("nothing expired at all: stats = %+v", st)
	}
}

// A client half with a zero span id would key under (trace, zero), where every
// root server span of that trace keys, and invent an edge between services that
// never called each other. Nothing about such an edge looks wrong.
func TestZeroClientSpanIDCannotCrossPair(t *testing.T) {
	for _, kind := range []ptrace.SpanKind{ptrace.SpanKindClient, ptrace.SpanKindProducer} {
		t.Run(kind.String(), func(t *testing.T) {
			p, sink, clock := newTestProcessor(t, Config{Wait: "1s"})
			// Malformed: a real trace id, a zero span id.
			p.Consume(sgTraces("checkout", sgSpan{kind: kind, dur: 0.1,
				traceID: traceID(1), spanID: spanID(0)}))
			// A legitimate root server span in the same trace: the entry edge.
			p.Consume(sgTraces("orders", sgSpan{kind: ptrace.SpanKindServer, dur: 0.2,
				traceID: traceID(1), spanID: spanID(9),
				attrs: map[string]string{"peer.service": "browser"}}))

			if len(sink.edges) != 0 {
				t.Fatalf("cross-paired into an invented edge: %+v", sink.edges)
			}
			if s := p.Stats(); s.Unkeyable != 1 {
				t.Errorf("stats = %+v, want the zero-id half counted unkeyable", s)
			}
			// The root server span still expires into its entry edge.
			*clock = t0.Add(time.Second)
			p.Sweep()
			e := sink.only(t)
			if e.ClientService != "browser" || e.ServerService != "orders" || e.VirtualNode != virtualNodeClient {
				t.Errorf("entry edge = %+v, want browser -> orders as a virtual client node", e)
			}
		})
	}
}

// The sink is wired after construction; a span arriving in that window must not
// panic the ingest goroutine.
func TestConsumeWithoutSink(t *testing.T) {
	p := NewProcessor(Config{}, nil, nil)
	p.now = func() time.Time { return t0 }
	p.Consume(sgTraces("checkout", clientSpan(0.1, nil)))
	p.Consume(sgTraces("orders", serverSpan(0.05, nil)))
	if s := p.Stats(); s.Completed != 1 || s.Items != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// Consume runs on concurrent ingest handlers; run under -race.
func TestConsumeConcurrent(t *testing.T) {
	sink := &lockedSink{}
	p := NewProcessor(Config{MaxItems: 1 << 16}, sink, nil)

	const goroutines, requests = 8, 200
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range requests {
				tid := traceID(byte(g + 1))
				sid := spanID(byte(i%200 + 1))
				// Separate batches, so the goroutines' inserts and completions interleave.
				p.Consume(sgTraces("checkout", sgSpan{kind: ptrace.SpanKindClient, dur: 0.1,
					traceID: tid, spanID: sid}))
				p.Consume(sgTraces("orders", sgSpan{kind: ptrace.SpanKindServer, dur: 0.05,
					traceID: tid, spanID: spanID(255), parentID: sid}))
				p.Sweep()
			}
		}(g)
	}
	wg.Wait()

	if got := p.Stats().Completed; got != goroutines*requests {
		t.Fatalf("completed = %d, want %d", got, goroutines*requests)
	}
	if got := sink.n(); got != goroutines*requests {
		t.Fatalf("sink saw %d edges, want %d", got, goroutines*requests)
	}
	if items := p.Stats().Items; items != 0 {
		t.Fatalf("items = %d, want every half paired", items)
	}
}

// lockedSink locks for itself: that the store calls it with its mutex held is an
// implementation detail.
type lockedSink struct {
	mu    sync.Mutex
	count int
}

func (s *lockedSink) RecordAt(Edge, time.Time) {
	s.mu.Lock()
	s.count++
	s.mu.Unlock()
}

func (s *lockedSink) n() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// countSink retains nothing: pairSink's growing slice would be charged to Consume.
type countSink struct{ n int }

func (c *countSink) RecordAt(Edge, time.Time) { c.n++ }

// BenchmarkConsumePair is the warm path: one insert and one completion per
// iteration.
func BenchmarkConsumePair(b *testing.B) {
	p := NewProcessor(Config{}, &countSink{}, nil)
	td := sgTraces("checkout", clientSpan(0.30, nil), serverSpan(0.25, nil))
	p.Consume(td) // warm the map and the free list
	b.ReportAllocs()
	for b.Loop() {
		p.Consume(td)
	}
}

func BenchmarkConsumePairWithDimensions(b *testing.B) {
	p := NewProcessor(Config{Dimensions: []string{"http.method", "http.route"}}, &countSink{}, nil)
	attrs := map[string]string{"http.method": "GET", "http.route": "/api/v1/orders"}
	td := sgTraces("checkout", clientSpan(0.30, attrs), serverSpan(0.25, attrs))
	p.Consume(td)
	b.ReportAllocs()
	for b.Loop() {
		p.Consume(td)
	}
}

// Dimensions are joined in the store's recycled buffers. A closure, a sort or a
// per-edge slice in this path would cost an allocation per request.
func TestConsumeWithDimensionsIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	for _, tc := range []struct {
		name string
		dims []string
		td   ptrace.Traces
	}{
		{"str", []string{"http.method", "http.route"}, func() ptrace.Traces {
			attrs := map[string]string{"http.method": "GET", "http.route": "/api/v1/orders"}
			return sgTraces("checkout", clientSpan(0.30, attrs), serverSpan(0.25, attrs))
		}()},
		// pdata's AsString allocates for integers outside 0-99; cumagg.ValueStr
		// must serve the common range, status codes included, from static strings.
		{"int", []string{"http.response.status_code"}, func() ptrace.Traces {
			td := sgTraces("checkout", clientSpan(0.30, nil), serverSpan(0.25, nil))
			spans := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans()
			for i := 0; i < spans.Len(); i++ {
				spans.At(i).Attributes().PutInt("http.response.status_code", 200)
			}
			return td
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProcessor(Config{Dimensions: tc.dims}, &countSink{}, nil)
			td := tc.td
			p.Consume(td) // warm the map, the free list and the join scratch
			if n := testing.AllocsPerRun(200, func() { p.Consume(td) }); n != 0 {
				t.Errorf("Consume allocates %v times per paired request, want 0", n)
			}
		})
	}
}

// A long dimension value must be copied where it is held for a Wait, or it pins the
// sender's whole string. The half that completes the pair is emitted at once and
// must not pay that copy.
func TestOnlyTheHeldHalfCopiesALongDimension(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	attrs := map[string]string{"http.route": strings.Repeat("r", 2*cumagg.MaxLabelBytes)}
	td := sgTraces("checkout", clientSpan(0.30, attrs), serverSpan(0.25, attrs))
	p := NewProcessor(Config{Dimensions: []string{"http.route"}}, &countSink{}, nil)
	p.Consume(td)
	if n := testing.AllocsPerRun(200, func() { p.Consume(td) }); n != 1 {
		t.Errorf("Consume allocates %v times per paired request with a %d-byte dimension, want 1 (the held half's copy only)",
			n, 2*cumagg.MaxLabelBytes)
	}
}

// A batch of client halves whose partners never arrive, so every span pays a
// lookup against a populated map.
func BenchmarkConsumeUnpaired(b *testing.B) {
	p := NewProcessor(Config{MaxItems: 1 << 20}, &countSink{}, nil)
	spans := make([]sgSpan, 100)
	for i := range spans {
		spans[i] = sgSpan{kind: ptrace.SpanKindClient, dur: 0.1,
			traceID: traceID(byte(i/10) + 1), spanID: spanID(byte(i % 10))}
	}
	td := sgTraces("checkout", spans...)
	p.Consume(td)
	b.ReportAllocs()
	for b.Loop() {
		p.Consume(td)
	}
}

// The other half of the steady state: a span whose partner has not arrived.
func TestConsumeUnpairedIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	p := NewProcessor(Config{MaxItems: 1 << 20}, &countSink{}, nil)
	spans := make([]sgSpan, 100)
	for i := range spans {
		spans[i] = sgSpan{kind: ptrace.SpanKindClient, dur: 0.1,
			traceID: traceID(byte(i/10) + 1), spanID: spanID(byte(i % 10))}
	}
	td := sgTraces("checkout", spans...)
	p.Consume(td) // admit the half-edges: only the warm path is budgeted
	if n := testing.AllocsPerRun(200, func() { p.Consume(td) }); n != 0 {
		t.Errorf("Consume allocates %v times per 100-span unpaired batch, want 0", n)
	}
}

// expirePerHold is a ceiling per lock hold, not a total budget. Truncating the
// batch-scaled budget to it lets occupancy climb to MaxItems, after which the
// store refuses spans.
func TestConsumeSweepsItsWholeBatchBudget(t *testing.T) {
	const n = expirePerHold * 3
	p := NewProcessor(Config{Wait: "1s", MaxItems: n * 4}, nil, discardLog())
	base := t0
	p.now = func() time.Time { return base }

	p.Consume(unpairableClientSpans(0, n))
	if got := p.Stats().Items; got != n {
		t.Fatalf("setup: store holds %d, want %d", got, n)
	}

	// Everything is now due, and the next batch's budget is its own span count.
	p.now = func() time.Time { return base.Add(time.Hour) }
	p.Consume(unpairableClientSpans(n, n)) // a DISJOINT set of traces

	// Only the n new half-edges remain.
	if got := p.Stats().Items; got != n {
		t.Errorf("store holds %d after a batch whose budget covers the backlog, want %d — "+
			"the batch-scaled budget is being truncated to one lock-hold ceiling", got, n)
	}
}

// The shutdown sweep is the last chance to promote due half-edges, so it must not
// stop at one bounded pass.
func TestSweepAllDrainsEverythingDue(t *testing.T) {
	const n = expirePerHold * 3
	p := NewProcessor(Config{Wait: "1s", MaxItems: n * 2}, nil, discardLog())
	base := t0
	p.now = func() time.Time { return base }
	p.Consume(unpairableClientSpans(0, n))

	p.now = func() time.Time { return base.Add(time.Hour) }
	p.SweepAll()
	if got := p.Stats().Items; got != 0 {
		t.Errorf("SweepAll left %d due half-edges behind; the shutdown path claims to emit them", got)
	}
}

// unpairableClientSpans builds n client spans on distinct traces starting at
// `from`. Reusing ids would upsert the existing half-edges instead of adding new
// ones, making an occupancy test vacuous.
func unpairableClientSpans(from, n int) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := range n {
		var tid pcommon.TraceID
		var sid pcommon.SpanID
		binary.BigEndian.PutUint64(tid[8:], uint64(from+i+1))
		binary.BigEndian.PutUint64(sid[:], uint64(from+i+1))
		sp := spans.AppendEmpty()
		sp.SetName("GET /orders")
		sp.SetKind(ptrace.SpanKindClient)
		sp.SetTraceID(tid)
		sp.SetSpanID(sid)
		sp.SetStartTimestamp(0)
		sp.SetEndTimestamp(1)
		sp.Attributes().PutStr("peer.service", "orders")
	}
	return td
}

// namesDatabase skips keys without the "db." prefix, so a databaseAttrs member
// without it would be unreachable and its edges silently unclassified.
func TestDatabaseAttrsAllCarryThePrefix(t *testing.T) {
	for _, a := range databaseAttrs {
		if len(a) <= len(dbAttrPrefix) || a[:len(dbAttrPrefix)] != dbAttrPrefix {
			t.Errorf("databaseAttrs member %q does not start with %q, so namesDatabase's prefix gate can never reach it", a, dbAttrPrefix)
		}
	}
}

// The same contract through the gate itself: every member, alone among ordinary
// attributes, classifies the span.
func TestEveryDatabaseAttrClassifiesAlone(t *testing.T) {
	for _, a := range databaseAttrs {
		m := pcommon.NewMap()
		m.PutStr("http.request.method", "GET")
		m.PutStr("server.address", "orders")
		m.PutStr("dbx.system", "not a database attribute")
		m.PutStr(a, "postgresql")
		if !namesDatabase(m) {
			t.Errorf("a span carrying only %q is not classified as a database call", a)
		}
	}
	m := pcommon.NewMap()
	m.PutStr("db", "x")
	m.PutStr("db.", "x")
	m.PutStr("db.statement", "SELECT 1")
	if namesDatabase(m) {
		t.Error("namesDatabase classified a span carrying no databaseAttrs member")
	}
}

// A failed export is retried with the identical batch, so pairing before the
// export succeeded would count its edges again on every retry.
func TestTapPairsOnlyAfterASuccessfulExport(t *testing.T) {
	p := NewProcessor(Config{}, nil, discardLog())
	inner := &captureExporter{err: errors.New("nope")}
	tap := p.Tap(inner)

	if err := tap.ExportTraces(context.Background(), unpairableClientSpans(0, 1)); err == nil {
		t.Fatal("the tap swallowed an export failure")
	}
	if st := p.Stats(); st.Items != 0 {
		t.Errorf("the pairing store took %d half-edges from a failed export; a retry would double-count them", st.Items)
	}
	inner.err = nil
	if err := tap.ExportTraces(context.Background(), unpairableClientSpans(0, 1)); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if st := p.Stats(); st.Items != 1 {
		t.Errorf("the pairing store holds %d half-edges after one CLIENT span, want 1", st.Items)
	}
}
