// SPDX-License-Identifier: MIT

package servicegraph

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// otlpexportConfigForTest is the flag-built base config, holding the collector's
// endpoint and credentials.
func otlpexportConfigForTest() otlpexport.Config {
	return otlpexport.Config{
		Endpoint:        "otel-collector.observability.svc:4317",
		Protocol:        "grpc",
		Insecure:        true,
		BearerTokenFile: "/var/run/secrets/collector/token",
		Headers:         map[string]string{"X-Scope-OrgID": "tenant-a"},
		Compression:     "gzip",
		Timeout:         12 * time.Second,
		MaxSendBytes:    3 << 20,
	}
}

// --- fixtures ---

type captureExporter struct {
	mu   sync.Mutex
	got  []ptrace.Traces
	err  error
	call int
}

func (c *captureExporter) ExportTraces(_ context.Context, td ptrace.Traces) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.call++
	if c.err != nil {
		return c.err
	}
	c.got = append(c.got, td)
	return nil
}

func (c *captureExporter) spans() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, td := range c.got {
		n += td.SpanCount()
	}
	return n
}

func (c *captureExporter) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.call
}

// fwdTraceID builds a distinct trace id per n. The +1 avoids the all-zero id,
// which means "no trace id" and is kept local.
func fwdTraceID(n uint64) pcommon.TraceID {
	n++
	var id pcommon.TraceID
	for i := range 8 {
		id[i] = byte(n >> (8 * i))
		id[8+i] = byte((n * 0x9e3779b97f4a7c15) >> (8 * i))
	}
	return id
}

func fwdSpanID(n uint64) pcommon.SpanID {
	var id pcommon.SpanID
	for i := range 8 {
		id[i] = byte((n + 1) >> (8 * i))
	}
	return id
}

// realisticResource is an enriched resource as the tier's entry path produces it.
func realisticResource(res pcommon.Resource, svc string) {
	a := res.Attributes()
	a.PutStr("service.name", svc)
	a.PutStr("service.namespace", "shop")
	a.PutStr("service.instance.id", "shop/"+svc+"-7d9f8c6b5d-x2k9p")
	a.PutStr("service.version", "2.14.3")
	a.PutStr("k8s.namespace.name", "shop")
	a.PutStr("k8s.pod.name", svc+"-7d9f8c6b5d-x2k9p")
	a.PutStr("k8s.pod.uid", "6f1a2b3c-4d5e-6f70-8192-a3b4c5d6e7f8")
	a.PutStr("k8s.container.name", svc)
	a.PutStr("k8s.node.name", "ip-10-42-3-17.eu-north-1.compute.internal")
	a.PutStr("k8s.deployment.name", svc)
	a.PutStr("k8s.pod.ip", "10.42.3.91")
	a.PutStr("cloud.region", "eu-north-1")
	a.PutStr("telemetry.sdk.language", "go")
	a.PutStr("telemetry.sdk.name", "opentelemetry")
	a.PutStr("telemetry.sdk.version", "1.32.0")
}

func realisticSpan(s ptrace.Span, kind ptrace.SpanKind, tid pcommon.TraceID, sid, parent pcommon.SpanID) {
	s.SetTraceID(tid)
	s.SetSpanID(sid)
	s.SetParentSpanID(parent)
	s.SetKind(kind)
	s.SetName("GET /api/v2/orders/{orderId}/shipments")
	s.SetStartTimestamp(pcommon.Timestamp(1_750_000_000_000_000_000))
	s.SetEndTimestamp(pcommon.Timestamp(1_750_000_000_042_000_000))
	s.Status().SetCode(ptrace.StatusCodeError)
	s.Status().SetMessage("upstream returned 503 Service Unavailable after 3 attempts")
	a := s.Attributes()
	a.PutStr("http.request.method", "GET")
	a.PutStr("url.full", "https://orders.shop.svc.cluster.local/api/v2/orders/8f3a/shipments?expand=carrier")
	a.PutStr("url.path", "/api/v2/orders/8f3a/shipments")
	a.PutStr("url.scheme", "https")
	a.PutStr("server.address", "orders.shop.svc.cluster.local")
	a.PutInt("server.port", 8443)
	a.PutInt("http.response.status_code", 503)
	a.PutStr("user_agent.original", "checkout/2.14.3 (linux; go1.24.2) otelhttp/0.58.0")
	a.PutStr("network.protocol.version", "1.1")
	a.PutStr("peer.service", "orders")
	a.PutStr("enduser.id", "usr_01HQ8ZK3M4N5P6Q7R8S9T0V1W2")
	a.PutStr("shop.tenant", "acme-nordics")
	a.PutBool("http.request.resend", true)
	a.PutDouble("http.request.body.size", 0)
	e := s.Events().AppendEmpty()
	e.SetName("exception")
	e.Attributes().PutStr("exception.type", "net/http: request canceled (Client.Timeout exceeded)")
	e.Attributes().PutStr("exception.stacktrace", "goroutine 421 [running]:\nnet/http.(*Client).do(...)\n\t/usr/local/go/src/net/http/client.go:724")
	e2 := s.Events().AppendEmpty()
	e2.SetName("retry")
	e2.Attributes().PutInt("retry.attempt", 3)
}

// realisticBatch builds one resource with edge and INTERNAL spans; as in a real
// push, internal spans dominate.
func realisticBatch(traces, internalPerTrace int) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "checkout")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp")
	ss.Scope().SetVersion("0.58.0")
	for i := range traces {
		tid := fwdTraceID(uint64(i))
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindServer, tid, fwdSpanID(uint64(i)*10), pcommon.SpanID{})
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, tid, fwdSpanID(uint64(i)*10+1), fwdSpanID(uint64(i)*10))
		for j := range internalPerTrace {
			realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindInternal, tid, fwdSpanID(uint64(i)*10+2+uint64(j)), fwdSpanID(uint64(i)*10+1))
		}
	}
	return td
}

// fakeShards builds n peer shards (shard-1 .. shard-n) plus the name "shard-0" for
// the process under test, which never gets a client of its own.
func fakeShards(t testing.TB, n int) (map[string]TracesExporter, []*captureExporter) {
	t.Helper()
	m := make(map[string]TracesExporter, n)
	caps := make([]*captureExporter, n)
	for i := range n {
		c := &captureExporter{}
		caps[i] = c
		m[fmt.Sprintf("shard-%d", i+1)] = c
	}
	return m, caps
}

const selfShard = "shard-0"

func testResharder(t testing.TB, clients map[string]TracesExporter, tokensPerShard int) *Resharder {
	t.Helper()
	return NewResharderWithClients(selfShard, clients, tokensPerShard, discardLog())
}

func discardLog() *slog.Logger { return slog.New(slog.DiscardHandler) }

func marshal(t testing.TB, td ptrace.Traces) []byte {
	t.Helper()
	b, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(td)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func spanIDsOf(td ptrace.Traces) map[[2]string]int {
	out := map[[2]string]int{}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				s := spans.At(k)
				out[[2]string{s.TraceID().String(), s.SpanID().String()}]++
			}
		}
	}
	return out
}

// --- routing ---

// The entry shard holds the only copy of a pushed span, so what it forwards plus
// what it keeps must be exactly the input.
func TestEverySpanIsDeliveredExactlyOnce(t *testing.T) {
	clients, caps := fakeShards(t, 7)
	r := testResharder(t, clients, 0)
	in := realisticBatch(500, 2)
	want := spanIDsOf(in)

	local, err := r.Reshard(context.Background(), in)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}

	got := spanIDsOf(local)
	for _, c := range caps {
		for _, td := range c.got {
			for k, n := range spanIDsOf(td) {
				got[k] += n
			}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("delivered %d distinct spans, want %d", len(got), len(want))
	}
	for k, n := range got {
		if n != 1 {
			t.Fatalf("span %v delivered %d times", k, n)
		}
		if want[k] == 0 {
			t.Fatalf("span %v was invented", k)
		}
	}
	st := r.Stats()
	if int(st.SpansForwarded+st.SpansLocal) != in.SpanCount() {
		t.Errorf("stats = %+v, want SpansForwarded+SpansLocal = %d", st, in.SpanCount())
	}
	if st.SendsFailed != 0 {
		t.Errorf("stats = %+v, want no failed sends", st)
	}
}

// Two entry shards seeing the two halves of one request must route them to the same
// owner, or no edge can form.
func TestBothHalvesOfATraceLandOnOneShard(t *testing.T) {
	const peers, traces = 7, 2000
	clientsA, capsA := fakeShards(t, peers)
	clientsB, capsB := fakeShards(t, peers)
	entryA := testResharder(t, clientsA, 0)
	entryB := testResharder(t, clientsB, 0)

	mk := func(kind ptrace.SpanKind, svc string) ptrace.Traces {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		realisticResource(rs.Resource(), svc)
		ss := rs.ScopeSpans().AppendEmpty()
		for i := range traces {
			realisticSpan(ss.Spans().AppendEmpty(), kind, fwdTraceID(uint64(i)), fwdSpanID(uint64(i)), pcommon.SpanID{})
		}
		return td
	}
	localA, err := entryA.Reshard(context.Background(), mk(ptrace.SpanKindClient, "checkout"))
	if err != nil {
		t.Fatalf("Reshard A: %v", err)
	}
	localB, err := entryB.Reshard(context.Background(), mk(ptrace.SpanKindServer, "orders"))
	if err != nil {
		t.Fatalf("Reshard B: %v", err)
	}

	// Trace ids per owner; the local share counts as owner selfShard.
	collect := func(local ptrace.Traces, caps []*captureExporter) map[string]map[pcommon.TraceID]bool {
		out := map[string]map[pcommon.TraceID]bool{}
		add := func(owner string, td ptrace.Traces) {
			m := out[owner]
			if m == nil {
				m = map[pcommon.TraceID]bool{}
				out[owner] = m
			}
			rss := td.ResourceSpans()
			for r := 0; r < rss.Len(); r++ {
				sss := rss.At(r).ScopeSpans()
				for s := 0; s < sss.Len(); s++ {
					spans := sss.At(s).Spans()
					for k := 0; k < spans.Len(); k++ {
						m[spans.At(k).TraceID()] = true
					}
				}
			}
		}
		add(selfShard, local)
		for i, c := range caps {
			for _, td := range c.got {
				add(fmt.Sprintf("shard-%d", i+1), td)
			}
		}
		return out
	}
	byOwnerA, byOwnerB := collect(localA, capsA), collect(localB, capsB)

	if len(byOwnerA) != peers+1 {
		t.Errorf("only %d of %d shards received traces", len(byOwnerA), peers+1)
	}
	seen := map[pcommon.TraceID]int{}
	for owner, ids := range byOwnerA {
		if len(ids) != len(byOwnerB[owner]) {
			t.Errorf("%s got %d client halves but %d server halves", owner, len(ids), len(byOwnerB[owner]))
		}
		for tid := range ids {
			if !byOwnerB[owner][tid] {
				t.Fatalf("trace %x: the client half went to %s, the server half did not", tid, owner)
			}
			seen[tid]++
		}
	}
	if len(seen) != traces {
		t.Errorf("%d distinct traces routed, want %d", len(seen), traces)
	}
	for tid, n := range seen {
		if n != 1 {
			t.Errorf("trace %x was routed to %d owners", tid, n)
		}
	}
}

func TestSpansThisShardOwnsTakeNoHop(t *testing.T) {
	clients, _ := fakeShards(t, 3)
	r := testResharder(t, clients, 0)
	local, err := r.Reshard(context.Background(), realisticBatch(400, 0))
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if local.SpanCount() == 0 {
		t.Fatal("this shard kept nothing; 1/4 of the ring is its own")
	}
	if st := r.Stats(); st.SpansLocal != uint64(local.SpanCount()) {
		t.Errorf("SpansLocal = %d, want %d", st.SpansLocal, local.SpanCount())
	}
	if _, ok := local.ResourceSpans().At(0).Resource().Attributes().Get(ForwardedMarker); ok {
		t.Error("the local share carries the forward marker; it never crossed a wire")
	}
}

// With one shard there is nothing to hash, and the payload must not be copied.
func TestSingleShardTierIsPassthrough(t *testing.T) {
	r := testResharder(t, nil, 0)
	in := realisticBatch(3, 1)
	local, err := r.Reshard(context.Background(), in)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if local != in {
		t.Error("a single-shard tier copied the payload")
	}
	// A nil resharder (the disabled case) behaves identically.
	var nilR *Resharder
	if out, err := nilR.Reshard(context.Background(), in); err != nil || out != in {
		t.Errorf("nil Reshard = %v, %v; want the input back", out, err)
	}
}

// Every zero id hashes to the same token, so routing these would pile the cluster's
// malformed spans onto one shard. They must still be delivered.
func TestSpansWithNoTraceIDStayLocal(t *testing.T) {
	clients, caps := fakeShards(t, 3)
	r := testResharder(t, clients, 0)
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "checkout")
	ss := rs.ScopeSpans().AppendEmpty()
	for i := range 10 {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, pcommon.TraceID{}, fwdSpanID(uint64(i)), pcommon.SpanID{})
	}
	local, err := r.Reshard(context.Background(), td)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if local.SpanCount() != 10 {
		t.Errorf("kept %d trace-id-less spans locally, want 10", local.SpanCount())
	}
	for i, c := range caps {
		if c.calls() != 0 {
			t.Errorf("shard %d received a trace-id-less span", i+1)
		}
	}
	if st := r.Stats(); st.SpansUnkeyed != 10 {
		t.Errorf("SpansUnkeyed = %d, want 10", st.SpansUnkeyed)
	}
}

// In a mixed batch both the single-owner pass and the split pass look at the
// unkeyed spans. Each must be counted once, and the zeroed shells the split leaves
// in the input not at all.
func TestUnkeyedSpansInAMixedShardedBatchAreCountedOnce(t *testing.T) {
	clients, _ := fakeShards(t, 2)
	r := testResharder(t, clients, 0)
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "checkout")
	ss := rs.ScopeSpans().AppendEmpty()
	const before, after, keyed = 5, 4, 64
	for i := range before {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, pcommon.TraceID{}, fwdSpanID(uint64(i)), pcommon.SpanID{})
	}
	for i := range keyed {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindServer, fwdTraceID(uint64(i)), fwdSpanID(uint64(100+i)), pcommon.SpanID{})
	}
	for i := range after {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, pcommon.TraceID{}, fwdSpanID(uint64(200+i)), pcommon.SpanID{})
	}
	if n := len(ownersOf(r, td)); n < 2 {
		t.Fatalf("the keyed spans hash to %d remote shard(s); the test needs the split path", n)
	}
	if _, err := r.Reshard(context.Background(), td); err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if got := r.Stats().SpansUnkeyed; got != before+after {
		t.Errorf("SpansUnkeyed = %d, want %d", got, before+after)
	}
}

// The owner exports what it receives, so dropping INTERNAL spans, which the pairing
// store ignores, would delete most of every trace.
func TestInternalSpansAreForwarded(t *testing.T) {
	clients, caps := fakeShards(t, 3)
	r := testResharder(t, clients, 0)
	in := realisticBatch(200, 3)
	local, err := r.Reshard(context.Background(), in)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	total := local.SpanCount()
	internal := 0
	count := func(td ptrace.Traces) {
		rss := td.ResourceSpans()
		for i := 0; i < rss.Len(); i++ {
			sss := rss.At(i).ScopeSpans()
			for j := 0; j < sss.Len(); j++ {
				spans := sss.At(j).Spans()
				for k := 0; k < spans.Len(); k++ {
					if spans.At(k).Kind() == ptrace.SpanKindInternal {
						internal++
					}
				}
			}
		}
	}
	count(local)
	for _, c := range caps {
		total += c.spans()
		for _, td := range c.got {
			count(td)
		}
	}
	if total != in.SpanCount() {
		t.Errorf("delivered %d spans, want %d", total, in.SpanCount())
	}
	if internal != 600 {
		t.Errorf("delivered %d INTERNAL spans, want 600 (they belong to the trace the collector receives)", internal)
	}
}

// The owner exports what it receives, so everything on a span, scope and resource
// must survive the hop.
func TestForwardedPayloadKeepsFullFidelity(t *testing.T) {
	clients, caps := fakeShards(t, 1)
	r := testResharder(t, clients, 0)
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "checkout")
	rs.SetSchemaUrl("https://opentelemetry.io/schemas/1.30.0")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp")
	ss.Scope().SetVersion("0.58.0")
	ss.SetSchemaUrl("https://opentelemetry.io/schemas/1.30.0")
	// Enough traces that the payload splits, rather than taking the single-owner
	// fast path.
	for i := range 64 {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, fwdTraceID(uint64(i)), fwdSpanID(uint64(i)), pcommon.SpanID{})
	}
	if _, err := r.Reshard(context.Background(), td); err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if len(caps[0].got) == 0 {
		t.Fatal("the peer shard received nothing")
	}
	out := caps[0].got[0]
	ors := out.ResourceSpans().At(0)
	if ors.SchemaUrl() != "https://opentelemetry.io/schemas/1.30.0" {
		t.Errorf("resource schema url = %q", ors.SchemaUrl())
	}
	if got := ors.Resource().Attributes().Len(); got < 15 {
		t.Errorf("resource carries %d attributes, want the sender's whole set (+ the marker)", got)
	}
	oss := ors.ScopeSpans().At(0)
	if oss.Scope().Name() != "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp" || oss.Scope().Version() != "0.58.0" {
		t.Errorf("scope identity lost: %q %q", oss.Scope().Name(), oss.Scope().Version())
	}
	if oss.SchemaUrl() != "https://opentelemetry.io/schemas/1.30.0" {
		t.Errorf("scope schema url = %q", oss.SchemaUrl())
	}
	sp := oss.Spans().At(0)
	if sp.Name() == "" || sp.Events().Len() != 2 || sp.Status().Message() == "" || sp.Attributes().Len() < 14 {
		t.Errorf("span fidelity lost: name=%q events=%d status=%q attrs=%d",
			sp.Name(), sp.Events().Len(), sp.Status().Message(), sp.Attributes().Len())
	}
}

// --- failure ---

// A dropped hop is a lost span, so the entry shard must refuse the push and let
// the sender retry.
func TestFailedHopFailsThePush(t *testing.T) {
	clients, caps := fakeShards(t, 3)
	boom := errors.New("connection refused")
	caps[1].err = boom
	r := testResharder(t, clients, 0)

	_, err := r.Reshard(context.Background(), realisticBatch(200, 0))
	if err == nil {
		t.Fatal("Reshard succeeded with a shard that refused its share")
	}
	if !errors.Is(err, boom) {
		t.Errorf("error = %v, want it to wrap the shard's own", err)
	}
	if st := r.Stats(); st.SendsFailed == 0 {
		t.Errorf("stats = %+v, want a failed send", st)
	}
}

func ownersOf(r *Resharder, td ptrace.Traces) map[string]bool {
	out := map[string]bool{}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				if o := r.ownerOf(spans.At(k)); o != r.self {
					out[o] = true
				}
			}
		}
	}
	return out
}

// A healthy owner exports and counts its share, so a push that then fails on a
// sibling is retried and counted there again. The shard whose last send failed is
// therefore tried first, alone, so the refusal lands before a healthy one is sent
// anything.
func TestAHealthyOwnerIsNotReDeliveredWhileASiblingIsDown(t *testing.T) {
	clients, caps := fakeShards(t, 2)
	boom := errors.New("connection refused")
	caps[0].err = boom
	down, healthy := caps[0], caps[1]
	r := testResharder(t, clients, 0)
	if owners := ownersOf(r, realisticBatch(20, 0)); len(owners) != 2 {
		t.Fatalf("the fixture batch reaches %d peer shards, want both: %v", len(owners), owners)
	}

	for i := range 20 {
		if _, err := r.Reshard(context.Background(), realisticBatch(20, 0)); !errors.Is(err, boom) {
			t.Fatalf("push %d: err = %v, want the down shard's refusal", i, err)
		}
	}
	if got := down.calls(); got != 20 {
		t.Errorf("the down shard was offered %d shares, want 20 (one per push)", got)
	}
	// The first push discovers the failure with the healthy share already in
	// flight; every later one must refuse before sending it.
	if got := healthy.calls(); got > 1 {
		t.Errorf("the healthy owner received its share %d times across 20 retried pushes, want at most once: each extra delivery re-counts its edges and RED metrics", got)
	}

	down.mu.Lock()
	down.err = nil
	down.mu.Unlock()
	before := healthy.calls()
	if _, err := r.Reshard(context.Background(), realisticBatch(20, 0)); err != nil {
		t.Fatalf("push after recovery: %v", err)
	}
	if healthy.calls() != before+1 {
		t.Errorf("after the down shard recovered the healthy owner was not sent its share")
	}
	if r.failing["shard-1"].Load() {
		t.Error("a shard that answered is still flagged as failing")
	}
}

// Every owner that refuses its share is counted and named, not only the first.
func TestEveryFailedOwnerIsCounted(t *testing.T) {
	clients, caps := fakeShards(t, 3)
	boom1, boom2 := errors.New("shard-1 refused"), errors.New("shard-2 refused")
	caps[0].err, caps[1].err = boom1, boom2
	r := testResharder(t, clients, 0)
	td := realisticBatch(200, 0)
	if owners := ownersOf(r, td); len(owners) != 3 {
		t.Fatalf("the fixture batch reaches %d peer shards, want 3", len(owners))
	}
	_, err := r.Reshard(context.Background(), td)
	if err == nil || !strings.Contains(err.Error(), boom1.Error()) || !strings.Contains(err.Error(), boom2.Error()) {
		t.Errorf("error = %v, want it to name both refusals", err)
	}
	if got := r.Stats().SendsFailed; got != 2 {
		t.Errorf("SendsFailed = %d, want 2 (one per owner that refused)", got)
	}
}

// barrierExporter accepts only once `want` sends are in flight together, or fails
// after a deadline, so a serial fan-out never gets past its first send.
type barrierExporter struct {
	entered *atomic.Int32
	want    int32
	all     chan struct{}
	once    *sync.Once
}

func (b barrierExporter) ExportTraces(context.Context, ptrace.Traces) error {
	if b.entered.Add(1) == b.want {
		b.once.Do(func() { close(b.all) })
	}
	select {
	case <-b.all:
		return nil
	case <-time.After(3 * time.Second):
		return errors.New("the shares were not in flight together: the fan-out is serial")
	}
}

// A hop is synchronous through the owner's own export, so a serial fan-out would
// cost the sum of the hops, holding an in-flight slot throughout.
func TestRemoteSharesAreSentConcurrently(t *testing.T) {
	var entered atomic.Int32
	b := barrierExporter{entered: &entered, want: 3, all: make(chan struct{}), once: new(sync.Once)}
	clients := map[string]TracesExporter{"shard-1": b, "shard-2": b, "shard-3": b}
	r := testResharder(t, clients, 0)
	td := realisticBatch(200, 0)
	if owners := ownersOf(r, td); len(owners) != 3 {
		t.Fatalf("the fixture batch reaches %d peer shards, want 3", len(owners))
	}
	if _, err := r.Reshard(context.Background(), td); err != nil {
		t.Fatal(err)
	}
}

// The marker lets the ingest path refuse a hop sent to the wrong port. The owner
// strips it so it never reaches the collector.
func TestForwardedMarkerIsStampedAndStripped(t *testing.T) {
	clients, caps := fakeShards(t, 3)
	r := testResharder(t, clients, 0)
	if _, err := r.Reshard(context.Background(), realisticBatch(200, 0)); err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	marked := 0
	for _, c := range caps {
		for _, td := range c.got {
			if !IsForwarded(td) {
				t.Error("a forwarded payload carries no marker; a hop addressed to the ingest port could not be refused")
			}
			marked++
			StripForwarded(td)
			if IsForwarded(td) {
				t.Error("StripForwarded left the marker on")
			}
		}
	}
	if marked == 0 {
		t.Fatal("nothing was forwarded")
	}
}

// The split groups by resource, so a looped payload can mix marked and unmarked
// resources; one marked resource refuses it.
func TestIsForwardedFindsAMarkerOnAnyResource(t *testing.T) {
	td := ptrace.NewTraces()
	realisticResource(td.ResourceSpans().AppendEmpty().Resource(), "a")
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "b")
	if IsForwarded(td) {
		t.Fatal("an unmarked payload reported as forwarded")
	}
	rs.Resource().Attributes().PutBool(ForwardedMarker, true)
	if !IsForwarded(td) {
		t.Fatal("a marker on the second resource was missed")
	}
}

// A nil receiver, the single-shard tier, must count too.
func TestCountLoopBlocked(t *testing.T) {
	r := testResharder(t, nil, 0)
	r.CountLoopBlocked(12)
	if st := r.Stats(); st.LoopsBlocked != 12 {
		t.Errorf("LoopsBlocked = %d, want 12", st.LoopsBlocked)
	}
	var nilR *Resharder
	before := nilR.Stats() // the nil resharder's counters are process-wide
	nilR.CountLoopBlocked(3)
	if got := nilR.Stats().LoopsBlocked - before.LoopsBlocked; got != 3 {
		t.Errorf("nil LoopsBlocked moved by %d, want 3", got)
	}
}

// The share handed back for local processing must be exactly what was pushed.
func TestReshardDoesNotMutateTheLocalShare(t *testing.T) {
	r := testResharder(t, nil, 0) // single shard: the whole payload is local
	in := realisticBatch(5, 2)
	before := marshal(t, in)
	local, err := r.Reshard(context.Background(), in)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if string(marshal(t, local)) != string(before) {
		t.Error("the local share differs from the pushed payload")
	}
}

// --- config ---

func TestShardTargetsFromTemplate(t *testing.T) {
	cfg := ReshardConfig{StatefulSet: "kubescrape-servicegraph", Replicas: 3, Namespace: "monitoring"}
	got, err := cfg.shardTargets()
	if err != nil {
		t.Fatalf("shardTargets: %v", err)
	}
	// The default must be the internal receiver's port: the application-facing
	// ports on the same pods would loop.
	if DefaultShardPort != 4319 {
		t.Fatalf("DefaultShardPort = %d, want 4319 (the internal receiver's own default)", DefaultShardPort)
	}
	want := []shardTarget{
		{name: "kubescrape-servicegraph-0", endpoint: "kubescrape-servicegraph-0.kubescrape-servicegraph.monitoring.svc:4319"},
		{name: "kubescrape-servicegraph-1", endpoint: "kubescrape-servicegraph-1.kubescrape-servicegraph.monitoring.svc:4319"},
		{name: "kubescrape-servicegraph-2", endpoint: "kubescrape-servicegraph-2.kubescrape-servicegraph.monitoring.svc:4319"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d targets, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("target %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// otlpexport ignores Insecure for HTTP, so the scheme is the TLS decision: a
	// request for TLS that fell through to http would send the shared bearer
	// token in the clear.
	base := ReshardConfig{StatefulSet: "kubescrape-servicegraph", Replicas: 1,
		Namespace: "monitoring", Protocol: "http", Port: 4318}
	const plain = "http://kubescrape-servicegraph-0.kubescrape-servicegraph.monitoring.svc:4318"
	const secure = "https://kubescrape-servicegraph-0.kubescrape-servicegraph.monitoring.svc:4318"
	yes, no := true, false
	for _, tc := range []struct {
		name string
		mut  func(*ReshardConfig)
		want string
	}{
		{"nothing configured", func(*ReshardConfig) {}, plain},
		{"caFile", func(c *ReshardConfig) { c.CAFile = "/etc/ca.pem" }, secure},
		{"insecureSkipVerify", func(c *ReshardConfig) { c.InsecureSkipVerify = &yes }, secure},
		{"insecure: false", func(c *ReshardConfig) { c.Insecure = &no }, secure},
		// An explicit insecure wins; otlpexport.New then refuses the caFile
		// beside it.
		{"insecure: true beats a caFile", func(c *ReshardConfig) { c.Insecure, c.CAFile = &yes, "/etc/ca.pem" }, plain},
	} {
		t.Run("http/"+tc.name, func(t *testing.T) {
			c := base
			tc.mut(&c)
			got, err := c.shardTargets()
			if err != nil {
				t.Fatalf("shardTargets: %v", err)
			}
			if got[0].endpoint != tc.want {
				t.Errorf("endpoint = %q, want %q", got[0].endpoint, tc.want)
			}
			// The exporter config must agree with the derived scheme.
			cc := c.clientConfig(got[0], otlpexportConfigForTest())
			if wantInsecure := tc.want == plain; cc.Insecure != wantInsecure {
				t.Errorf("clientConfig Insecure = %v, want %v (it must match the scheme)", cc.Insecure, wantInsecure)
			}
		})
	}

	cfg.Endpoints = []string{"sg-a:4319", " sg-b:4319 "}
	got, _ = cfg.shardTargets()
	if len(got) != 2 || got[0].name != "sg-a:4319" || got[1].endpoint != "sg-b:4319" {
		t.Errorf("explicit endpoints = %+v", got)
	}
}

func TestReshardConfigValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     ReshardConfig
		wantErr bool
		enabled bool
	}{
		{name: "empty"},
		{name: "template", cfg: ReshardConfig{StatefulSet: "sg", Replicas: 2}, enabled: true},
		{name: "endpoints", cfg: ReshardConfig{Endpoints: []string{"a:4319"}}, enabled: true},
		{name: "half-filled template", cfg: ReshardConfig{StatefulSet: "sg"}, wantErr: true},
		{name: "replicas without name", cfg: ReshardConfig{Replicas: 3}, wantErr: true},
		{name: "bad protocol", cfg: ReshardConfig{StatefulSet: "sg", Replicas: 1, Protocol: "htttp"}, wantErr: true, enabled: true},
		{name: "bad port", cfg: ReshardConfig{StatefulSet: "sg", Replicas: 1, Port: 70000}, wantErr: true, enabled: true},
		{name: "empty endpoint", cfg: ReshardConfig{Endpoints: []string{" "}}, wantErr: true, enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.Enabled(); got != tc.enabled {
				t.Errorf("Enabled = %v, want %v", got, tc.enabled)
			}
			if err := tc.cfg.Validate(); (err != nil) != tc.wantErr {
				t.Errorf("Validate = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

// The base config points at the collector. Inheriting its bearer token would
// present that credential to a sibling shard.
func TestClientConfigDoesNotInheritCredentials(t *testing.T) {
	base := otlpexportConfigForTest()
	cfg := ReshardConfig{StatefulSet: "sg", Replicas: 1, Namespace: "monitoring", BearerTokenFile: "/var/run/sg/token"}
	got := cfg.clientConfig(shardTarget{name: "sg-0", endpoint: "sg-0:4319"}, base)

	if got.BearerTokenFile != "/var/run/sg/token" {
		t.Errorf("bearer token file = %q", got.BearerTokenFile)
	}
	if got.Headers != nil {
		t.Errorf("base headers leaked to the shard: %v", got.Headers)
	}
	if got.CAFile != "" || got.ClientCertFile != "" {
		t.Errorf("base TLS material leaked to the shard: %q %q", got.CAFile, got.ClientCertFile)
	}
	if got.Endpoint != "sg-0:4319" {
		t.Errorf("endpoint = %q", got.Endpoint)
	}
	if got.Timeout != base.Timeout || got.Compression != base.Compression || got.MaxSendBytes != base.MaxSendBytes {
		t.Errorf("transport tuning not inherited: %+v", got)
	}
	if got.RetryAttempts != 1 {
		t.Errorf("retry attempts = %d, want 1 (the application owns the retry)", got.RetryAttempts)
	}
	if !got.Insecure {
		t.Errorf("default should be plaintext in-cluster when no CA is configured")
	}
}

func TestNewResharderDisabled(t *testing.T) {
	r, err := NewResharder(ReshardConfig{}, otlpexportConfigForTest(), discardLog())
	if err != nil || r != nil {
		t.Fatalf("NewResharder(disabled) = %v, %v; want nil, nil", r, err)
	}
	if _, err := r.Reshard(context.Background(), realisticBatch(1, 0)); err != nil {
		t.Fatalf("nil Reshard: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
}

// The ring's names include this pod, but no client is opened to ourselves.
func TestNewResharderBuildsRingAndSkipsSelf(t *testing.T) {
	r, err := NewResharder(ReshardConfig{StatefulSet: "sg", Replicas: 3, Namespace: "monitoring", Self: "sg-1"},
		otlpexportConfigForTest(), discardLog())
	if err != nil {
		t.Fatalf("NewResharder: %v", err)
	}
	defer func() { _ = r.Close() }()
	want := []string{"sg-0", "sg-1", "sg-2"}
	got := r.Ring().Shards()
	if len(got) != len(want) {
		t.Fatalf("ring shards = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ring shards = %v, want %v", got, want)
		}
	}
	if _, ok := r.clients["sg-1"]; ok {
		t.Error("a client was opened to this shard itself")
	}
	if len(r.clients) != 2 {
		t.Errorf("%d shard clients, want 2 (three shards minus self)", len(r.clients))
	}
}

// split moves each span into its owner's share, so the input is consumed and the
// cost does not scale with what a span carries. The allocation bound is relative to
// copying the same payload, so it survives a pdata release changing that cost.
func TestSplitMovesSpansRatherThanCopyingThem(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	clients := map[string]TracesExporter{}
	for i := 1; i < 8; i++ {
		clients[fmt.Sprintf("shard-%d", i)] = nopExporter{}
	}
	r := testResharder(t, clients, 0)

	in := realisticBatch(20, 3)
	spans := in.SpanCount()
	split := mallocsDuring(func() {
		if _, err := r.Reshard(context.Background(), in); err != nil {
			t.Fatal(err)
		}
	})
	// Consumed: the input holds only the zeroed husks the move left behind.
	if got := liveSpans(in); got != 0 {
		t.Errorf("%d of %d input spans still carry a trace id; split copied instead of moving", got, spans)
	}

	ref := realisticBatch(20, 3)
	whole := mallocsDuring(func() {
		out := ptrace.NewTraces()
		ref.CopyTo(out)
	})
	// The headroom is for the per-owner resource copies the split legitimately
	// makes, not for a span copy.
	if limit := whole / 4; split > limit {
		t.Errorf("splitting a %d-span batch across 8 shards allocates %d times, want at most %d (a quarter of the %d a whole-payload copy costs)", spans, split, limit, whole)
	}
}

// mallocsDuring counts the heap objects f allocates. MemStats.Mallocs is an exact
// counter, so one call is enough.
func mallocsDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.Mallocs - before.Mallocs
}

// liveSpans counts the spans a move has not emptied.
func liveSpans(td ptrace.Traces) int {
	n := 0
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				if !spans.At(k).TraceID().IsEmpty() {
					n++
				}
			}
		}
	}
	return n
}

// --- benchmark ---

// BenchmarkReshard measures the routing; the send is a no-op.
//
// Reshard consumes what it splits, so each iteration needs its own payload. A ring
// of them is built with the timer stopped and refilled when it runs out.
func BenchmarkReshard(b *testing.B) {
	clients := map[string]TracesExporter{}
	for i := 1; i < 8; i++ {
		clients[fmt.Sprintf("shard-%d", i)] = nopExporter{}
	}
	r := testResharder(b, clients, 0)
	ctx := context.Background()
	const ring = 64
	batch := make([]ptrace.Traces, ring)
	spansPerBatch := 0
	refill := func() {
		for i := range batch {
			batch[i] = realisticBatch(20, 3)
		}
		spansPerBatch = batch[0].SpanCount()
	}
	b.StopTimer()
	refill()
	b.StartTimer()
	b.ReportAllocs()
	n := 0
	for b.Loop() {
		if n == ring {
			b.StopTimer()
			refill()
			b.StartTimer()
			n = 0
		}
		if _, err := r.Reshard(ctx, batch[n]); err != nil {
			b.Fatal(err)
		}
		n++
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(spansPerBatch), "ns/span")
}

// The single-owner fast path must not copy anything.
func BenchmarkReshardSingleOwner(b *testing.B) {
	r := testResharder(b, nil, 0)
	td := realisticBatch(20, 3)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.Reshard(ctx, td); err != nil {
			b.Fatal(err)
		}
	}
}

type nopExporter struct{}

func (nopExporter) ExportTraces(context.Context, ptrace.Traces) error { return nil }

// The single-shard fast path returns before either counting pass, and must still
// count unkeyable spans. NewResharder with a disabled section yields the nil
// *Resharder that production has there. Its counters are process-wide, so the
// assertions are deltas.
func TestSpansWithNoTraceIDAreCountedOnASingleShardTier(t *testing.T) {
	r, err := NewResharder(ReshardConfig{}, otlpexportConfigForTest(), discardLog())
	if err != nil {
		t.Fatalf("NewResharder(disabled): %v", err)
	}
	if r != nil {
		t.Fatalf("NewResharder(disabled) returned %v; this test is about the nil one production wires", r)
	}
	before := r.Stats()
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	realisticResource(rs.Resource(), "checkout")
	ss := rs.ScopeSpans().AppendEmpty()
	for i := range 6 {
		realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindClient, pcommon.TraceID{}, fwdSpanID(uint64(i)), pcommon.SpanID{})
	}
	// One well-formed span, so the count is the unkeyed subset and not the batch.
	realisticSpan(ss.Spans().AppendEmpty(), ptrace.SpanKindServer, fwdTraceID(1), fwdSpanID(99), pcommon.SpanID{})

	local, err := r.Reshard(context.Background(), td)
	if err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if local.SpanCount() != 7 {
		t.Errorf("kept %d spans locally, want 7", local.SpanCount())
	}
	st := r.Stats()
	if got := st.SpansUnkeyed - before.SpansUnkeyed; got != 6 {
		t.Errorf("SpansUnkeyed moved by %d, want 6", got)
	}
	if got := st.SpansLocal - before.SpansLocal; got != 7 {
		t.Errorf("SpansLocal moved by %d, want 7", got)
	}

	// A single-shard tier is where a misdirected internal hop is likeliest.
	r.CountLoopBlocked(3)
	if got := r.Stats().LoopsBlocked - before.LoopsBlocked; got != 3 {
		t.Errorf("LoopsBlocked moved by %d, want 3", got)
	}
}
