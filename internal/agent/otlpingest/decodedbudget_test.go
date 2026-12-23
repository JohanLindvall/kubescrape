// SPDX-License-Identifier: MIT

package otlpingest

// The decoded-pdata budget (admit.go) bounds what admitted bytes inflate into,
// which neither the byte budget nor the in-flight count can.

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// manyResources is the amplification shape: minimal ResourceLogs of ~30 wire
// bytes that each decode to ~490 B of live heap.
func manyResources(n int) plog.Logs {
	ld := plog.NewLogs()
	for range n {
		ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().
			LogRecords().AppendEmpty().Body().SetStr("x")
	}
	return ld
}

// The same shape for the other two signals, since the budget is charged per
// signal.
func manyResourceMetrics(n int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for range n {
		md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
			SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	}
	return md
}

func manyResourceSpans(n int) ptrace.Traces {
	td := ptrace.NewTraces()
	for range n {
		td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("x")
	}
	return td
}

// estimateLogs and its siblings are the charge a payload's wire form draws.
func estimateLogs(ld plog.Logs) int64 {
	b, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		panic(err)
	}
	return decodedLogsSize(b)
}

func estimateMetrics(md pmetric.Metrics) int64 {
	b, err := pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
	if err != nil {
		panic(err)
	}
	return decodedMetricsSize(b)
}

func estimateTraces(td ptrace.Traces) int64 {
	b, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		panic(err)
	}
	return decodedTracesSize(b)
}

// budgetHTTPServer returns the Server behind its listener so a test can lower
// its budgets.
func budgetHTTPServer(t *testing.T, exp Exporter) (*Server, *httptest.Server) {
	t.Helper()
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return s, srv
}

func postLogs(t *testing.T, url string, ld plog.Logs) *http.Response {
	t.Helper()
	raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url+"/v1/logs", "application/x-protobuf", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

// A payload the raw budget admits can decode to structure many times its size,
// which must be charged too.
func TestDecodedStructureIsChargedNotOnlyRawBytes(t *testing.T) {
	exp := &captureExporter{}
	s, srv := budgetHTTPServer(t, exp)
	// Small enough to bind on a test-sized payload;
	// TestDecodedBudgetScalesWithTheRawBudget pins the production arithmetic.
	s.decoded.limit = 1 << 20

	ld := manyResources(4000) // ~4 MB of estimated structure, ~120 KB of wire
	if got := estimateLogs(ld); got <= s.decoded.limit {
		t.Fatalf("fixture estimates %d bytes, want more than the %d budget", got, s.decoded.limit)
	}
	before := ingestRejectedTotal()
	beforeDecoded := obs.IngestRejected.WithLabelValues(shedDecoded).Value()

	resp := postLogs(t, srv.URL, ld)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("status = %d, want 429: the refusal must be RETRYABLE — the sender still holds the payload",
			resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q, want 1", resp.Header.Get("Retry-After"))
	}
	if len(exp.logs) != 0 {
		t.Errorf("a refused push was forwarded (%d exports)", len(exp.logs))
	}
	if got := ingestRejectedTotal() - before; got != 1 {
		t.Errorf("kubescrape_ingest_rejected_total moved %v, want 1", got)
	}
	if got := obs.IngestRejected.WithLabelValues(shedDecoded).Value() - beforeDecoded; got != 1 {
		t.Errorf("kubescrape_ingest_rejected_total{reason=%q} moved %v, want 1: the label must name the bound", shedDecoded, got)
	}
	// The charge does not leak: the next push, which fits, is admitted.
	if used := s.decoded.used.Load(); used != 0 {
		t.Fatalf("decoded budget still holds %d bytes after the handler returned", used)
	}
	if resp := postLogs(t, srv.URL, manyResources(4)); resp.StatusCode != http.StatusOK {
		t.Fatalf("a small push after a refused one: status %d", resp.StatusCode)
	}
	if used := s.decoded.used.Load(); used != 0 {
		t.Fatalf("decoded budget still holds %d bytes after a successful push", used)
	}
}

// The decoded payload lives until the forward is acked, so the charge is held
// for the whole handler, not just the unmarshal.
func TestDecodedChargeIsHeldAcrossTheForward(t *testing.T) {
	seen := make(chan int64, 1)
	release := make(chan struct{})
	var s *Server
	exp := exporterFunc(func(plog.Logs) error {
		seen <- s.decoded.used.Load()
		<-release
		return nil
	})
	var srv *httptest.Server
	s, srv = budgetHTTPServer(t, exp)

	done := make(chan int)
	go func() { done <- postLogs(t, srv.URL, manyResources(10)).StatusCode }()

	held := <-seen
	if want := estimateLogs(manyResources(10)); held != want {
		t.Errorf("decoded budget holds %d bytes while the exporter runs, want %d", held, want)
	}
	close(release)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
}

// grpcBudgetServer wires admission through admissionOptions, as Run does, onto
// a real listener. Calling limitUnary directly proves nothing about the
// budget: grpc-go passes an interceptor pdata's unexported request type, which
// a test cannot construct.
func grpcBudgetServer(t *testing.T, exp Exporter, traces TracesExporter) (*Server, *grpc.ClientConn) {
	t.Helper()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
		Traces:   traces,
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(s.admissionOptions()...)
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	pmetricotlp.RegisterGRPCServer(srv, &metricsGRPC{s: s})
	ptraceotlp.RegisterGRPCServer(srv, &tracesGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return s, conn
}

// budgetProbe is an exporter for all three signals that can park inside the
// forward, so a test can read the decoded budget while a push is in flight.
type budgetProbe struct {
	s        *Server
	forwards atomic.Int64
	entered  chan int64    // decoded.used as seen from inside the forward
	release  chan struct{} // closed to let the forward return
}

func (p *budgetProbe) observe() error {
	p.forwards.Add(1)
	if p.entered != nil {
		p.entered <- p.s.decoded.used.Load()
		<-p.release
	}
	return nil
}

func (p *budgetProbe) ExportLogs(context.Context, plog.Logs) error          { return p.observe() }
func (p *budgetProbe) ExportMetrics(context.Context, pmetric.Metrics) error { return p.observe() }
func (p *budgetProbe) ExportTraces(context.Context, ptrace.Traces) error    { return p.observe() }

// grpcSignal is how to push n amplification resources of one signal, and their
// estimated cost.
type grpcSignal struct {
	name string
	push func(ctx context.Context, conn *grpc.ClientConn, n int) error
	size func(n int) int64
}

func grpcSignals() []grpcSignal {
	return []grpcSignal{
		{"logs", func(ctx context.Context, conn *grpc.ClientConn, n int) error {
			_, err := plogotlp.NewGRPCClient(conn).Export(ctx, plogotlp.NewExportRequestFromLogs(manyResources(n)))
			return err
		}, func(n int) int64 { return estimateLogs(manyResources(n)) }},
		{"metrics", func(ctx context.Context, conn *grpc.ClientConn, n int) error {
			_, err := pmetricotlp.NewGRPCClient(conn).Export(ctx, pmetricotlp.NewExportRequestFromMetrics(manyResourceMetrics(n)))
			return err
		}, func(n int) int64 { return estimateMetrics(manyResourceMetrics(n)) }},
		{"traces", func(ctx context.Context, conn *grpc.ClientConn, n int) error {
			_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(manyResourceSpans(n)))
			return err
		}, func(n int) int64 { return estimateTraces(manyResourceSpans(n)) }},
	}
}

// Over the decoded budget a push is shed with a retryable ResourceExhausted (a
// bare one makes conformant senders drop the batch), nothing is forwarded, the
// counter moves and the charge does not leak.
func TestGRPCDecodedBudgetRefusalIsRetryable(t *testing.T) {
	for _, sig := range grpcSignals() {
		t.Run(sig.name, func(t *testing.T) {
			p := &budgetProbe{}
			s, conn := grpcBudgetServer(t, p, p)
			p.s = s
			s.decoded.limit = 1 << 20

			const n = 4000 // ~150 KB of wire, megabytes of structure
			if got := sig.size(n); got <= s.decoded.limit {
				t.Fatalf("fixture estimates %d bytes, want more than the %d budget", got, s.decoded.limit)
			}
			before := ingestRejectedTotal()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err := sig.push(ctx, conn, n)
			if err == nil {
				t.Fatal("a push past the decoded budget was admitted")
			}
			st, _ := status.FromError(err)
			if st.Code() != codes.ResourceExhausted {
				t.Fatalf("code = %v, want ResourceExhausted", st.Code())
			}
			if !otlpexport.RetryableStatus(st) {
				t.Error("the refusal carries no RetryInfo, so a conformant sender drops the batch it still holds")
			}
			var hasRetry bool
			for _, d := range st.Details() {
				if _, ok := d.(*errdetails.RetryInfo); ok {
					hasRetry = true
				}
			}
			if !hasRetry {
				t.Error("no errdetails.RetryInfo on the refusal")
			}
			if got := p.forwards.Load(); got != 0 {
				t.Errorf("a refused push was forwarded (%d exports)", got)
			}
			if got := ingestRejectedTotal() - before; got != 1 {
				t.Errorf("kubescrape_ingest_rejected_total moved %v, want 1", got)
			}
			if used := s.decoded.used.Load(); used != 0 {
				t.Errorf("a refused push left %d bytes charged", used)
			}

			// The refusal happens with the in-flight slot held and the
			// reservation handed over, so a leak of either would shed the
			// listener for good.
			s.decoded.limit = 1 << 20
			if err := sig.push(ctx, conn, 1); err != nil {
				t.Fatalf("an in-budget push after a refused one: %v", err)
			}
			if used := s.buffer.used.Load(); used != 0 {
				t.Errorf("the raw budget still holds %d bytes: the refused push leaked its reservation", used)
			}
			if p.forwards.Load() != 1 {
				t.Errorf("forwards = %d, want exactly the one admitted push", p.forwards.Load())
			}
		})
	}
}

// An admitted push must move the budget while it is in flight: a bound that
// charges zero satisfies every other assertion here. The budget is read from
// inside the forward, where the payload is decoded, enriched and waiting on
// the ack.
func TestGRPCAdmittedPushHoldsTheDecodedBudgetWhileInFlight(t *testing.T) {
	for _, sig := range grpcSignals() {
		t.Run(sig.name, func(t *testing.T) {
			p := &budgetProbe{entered: make(chan int64, 1), release: make(chan struct{})}
			s, conn := grpcBudgetServer(t, p, p)
			p.s = s

			const n = 10
			done := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				done <- sig.push(ctx, conn, n)
			}()

			var held int64
			select {
			case held = <-p.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("the push never reached the forward")
			}
			if want := sig.size(n); held != want {
				t.Errorf("decoded budget holds %d bytes while the forward runs, want %d "+
					"(0 means the gRPC arm charges nothing, and the decoded payload is bounded "+
					"by the in-flight COUNT alone)", held, want)
			}
			close(p.release)
			if err := <-done; err != nil {
				t.Fatalf("an in-budget push was refused: %v", err)
			}
			if used := s.decoded.used.Load(); used != 0 {
				t.Errorf("decoded budget still holds %d bytes after the push returned", used)
			}
		})
	}
}

// The message is already decoded when the interceptor runs, and only the
// pre-decode reservation accounts for it. Handing that back before a slot is
// taken leaves the payload charged to nothing. The interceptor itself is under
// test, so it is called directly.
func TestGRPCSlotIsTakenBeforeTheReservationIsHandedOver(t *testing.T) {
	s := NewServer(ServerConfig{
		Enricher:    newEnricher(newMeta(), MetricsAuto),
		Exporter:    exporterFunc(func(plog.Logs) error { return nil }),
		MaxInFlight: 1,
	})
	s.inFlight <- struct{}{} // every slot taken: the next push is shed
	defer func() { <-s.inFlight }()

	const held = 4 << 20
	if !s.buffer.reserve(held) {
		t.Fatal("reserve")
	}
	r := &reservation{b: s.buffer, cancel: func() {}}
	r.held.Store(held)
	ctx := context.WithValue(context.Background(), reservationKey{}, r)

	handler := func(context.Context, any) (any, error) { return nil, nil }
	if _, err := s.limitUnary(ctx, oneLog(), &grpc.UnaryServerInfo{}, handler); err == nil {
		t.Fatal("the push was admitted with every slot taken")
	}
	if r.held.Load() != held {
		t.Error("the shed push released its pre-decode reservation: between that release and the slot " +
			"it was refused, its decoded message is accounted for by nothing")
	}
	r.release()

	// On the accepted path the handover must happen, or the reservation pins
	// the byte budget until the collector acks.
	if !s.buffer.reserve(held) {
		t.Fatal("reserve")
	}
	r2 := &reservation{b: s.buffer, cancel: func() {}}
	r2.held.Store(held)
	<-s.inFlight // free the slot
	ctx = context.WithValue(context.Background(), reservationKey{}, r2)
	inHandler := int64(-1)
	_, err := s.limitUnary(ctx, oneLog(), &grpc.UnaryServerInfo{},
		func(context.Context, any) (any, error) {
			inHandler = r2.held.Load()
			return nil, nil
		})
	s.inFlight <- struct{}{} // restore for the deferred drain
	if err != nil {
		t.Fatal(err)
	}
	if inHandler != 0 {
		t.Errorf("the reservation was still held inside the handler (%d bytes): it must be handed over "+
			"once the slot is taken, or a slow collector pins the byte budget", inHandler)
	}
}

// A receiver told to accept bigger messages holds proportionally more of
// everything.
func TestDecodedBudgetScalesWithTheRawBudget(t *testing.T) {
	s := NewServer(ServerConfig{})
	if want := int64(decodedBudgetFactor) * s.buffer.limit; s.decoded.limit != want {
		t.Errorf("decoded budget = %d, want %d", s.decoded.limit, want)
	}
	big := NewServer(ServerConfig{MaxRecvBytes: 64 << 20})
	if want := int64(decodedBudgetFactor) * big.buffer.limit; big.decoded.limit != want {
		t.Errorf("raised MaxRecvBytes: decoded budget = %d, want %d", big.decoded.limit, want)
	}
}

// An empty scope costs heap but carries no item, so counting items alone would
// charge it nothing.
func TestEmptyScopesAreCharged(t *testing.T) {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	for range 1000 {
		rl.ScopeLogs().AppendEmpty()
	}
	if ld.LogRecordCount() != 0 {
		t.Fatal("fixture must carry no records")
	}
	if got, want := estimateLogs(ld), int64(decodedResourceBytes+1000*decodedScopeBytes); got != want {
		t.Errorf("decodedLogsSize = %d, want %d", got, want)
	}
}
