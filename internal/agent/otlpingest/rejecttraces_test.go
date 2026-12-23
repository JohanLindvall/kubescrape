// SPDX-License-Identifier: MIT

package otlpingest

// ServerConfig.RejectTraces must run before EnrichTraces, so that a refused
// payload costs no metadata lookup and moves no ingest counter. The tests
// watch the MetadataSource, and an accepted push then shows the zero means
// something.

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// n reads the lookup count under its lock: a handler goroutine writes it.
func (c *countingMeta) n() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// refuseAttr marks the payload the guard turns away. The real guard keys on
// servicegraph.ForwardedMarker, which this package must not know.
const refuseAttr = "test.refuse"

// refuseMarked refuses permanently, like the trace tier's guard, so the sender
// does not re-push.
func refuseMarked(_ context.Context, td ptrace.Traces) error {
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		if _, ok := rss.At(i).Resource().Attributes().Get(refuseAttr); ok {
			return status.Error(codes.InvalidArgument, "refused on the receive path")
		}
	}
	return nil
}

// guardedServer has one in-flight slot, so a refusal that failed to release it
// would shed the next push.
func guardedServer(cfg ServerConfig) (*Server, *countingMeta, *captureTraces) {
	meta := &countingMeta{fakeMeta: newMeta()}
	texp := &captureTraces{}
	cfg.Enricher = NewEnricher(Config{Meta: meta})
	cfg.Traces = texp
	cfg.RejectTraces = refuseMarked
	cfg.MaxInFlight = 1
	return NewServer(cfg), meta, texp
}

// drained waits for the admission accounting to settle: a handler's releases
// run in defers, after the client can already read the response.
func drained(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s.buffer.used.Load() == 0 && len(s.inFlight) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("a refused push left the admission accounting held: %d budget bytes, %d in-flight slots",
		s.buffer.used.Load(), len(s.inFlight))
}

// Refused with 400, which otlpexport.IsPermanent reads as do-not-retry.
func TestRejectTracesRefusesBeforeEnrichmentHTTP(t *testing.T) {
	s, meta, texp := guardedServer(ServerConfig{})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", s.handleHTTPTraces)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	post := func(t *testing.T, td ptrace.Traces) int {
		t.Helper()
		body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.Post(srv.URL+"/v1/traces", "application/x-protobuf", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}

	refused := tracesWith(map[string]string{"container.id": "cafe01", refuseAttr: "yes"})
	if code := post(t, refused); code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400: a retryable refusal has the sender re-push a payload nothing will accept", code)
	}
	if n := meta.n(); n != 0 {
		t.Errorf("a refused push cost %d metadata lookups; the guard runs above enrichment precisely so it costs none", n)
	}
	if len(texp.traces) != 0 {
		t.Error("a refused payload reached the traces exporter")
	}
	drained(t, s)

	// The same payload without the marker is enriched and forwarded.
	if code := post(t, tracesWith(map[string]string{"container.id": "cafe01"})); code != http.StatusOK {
		t.Fatalf("an ordinary push answered %d", code)
	}
	if meta.n() == 0 {
		t.Error("an accepted push consulted no metadata source; the refusal assertion above proves nothing")
	}
	if len(texp.traces) != 1 {
		t.Fatalf("forwarded traces = %d, want 1", len(texp.traces))
	}
	if v, ok := texp.traces[0].ResourceSpans().At(0).Resource().Attributes().Get("k8s.pod.name"); !ok || v.Str() != "web-1" {
		t.Error("an accepted push was not enriched")
	}
}

// The gRPC arm, wired through Server.Run, refuses with InvalidArgument.
func TestRejectTracesRefusesBeforeEnrichmentGRPC(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	s, meta, texp := guardedServer(ServerConfig{GRPCAddr: addr})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := ptraceotlp.NewGRPCClient(conn)

	send := func(t *testing.T, td ptrace.Traces) error {
		t.Helper()
		var lastErr error
		for range 100 {
			_, lastErr = client.Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td))
			if status.Code(lastErr) != codes.Unavailable {
				return lastErr // the listener is up
			}
			time.Sleep(20 * time.Millisecond)
		}
		return lastErr
	}

	err = send(t, tracesWith(map[string]string{"container.id": "cafe01", refuseAttr: "yes"}))
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Errorf("refusal code = %v (%v), want InvalidArgument: anything retryable has the sender re-push it forever", got, err)
	}
	if n := meta.n(); n != 0 {
		t.Errorf("a refused push cost %d metadata lookups", n)
	}
	if len(texp.traces) != 0 {
		t.Error("a refused payload reached the traces exporter")
	}
	drained(t, s)

	if err := send(t, tracesWith(map[string]string{"container.id": "cafe01"})); err != nil {
		t.Fatalf("an ordinary push failed: %v", err)
	}
	if meta.n() == 0 {
		t.Error("an accepted push consulted no metadata source; the refusal assertion above proves nothing")
	}
	if len(texp.traces) != 1 {
		t.Fatalf("forwarded traces = %d, want 1", len(texp.traces))
	}
}

// The guard's refusal is already a gRPC status. Re-wrapping it would bury the
// reason in a nested "rpc error" text.
func TestPermanentStatusRefusalIsRelayedVerbatim(t *testing.T) {
	const msg = "refused on the receive path"
	err := grpcForwardStatus(status.Error(codes.InvalidArgument, msg))

	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", err)
	}
	if st.Message() != msg {
		t.Errorf("status message = %q, want %q", st.Message(), msg)
	}
	if strings.Count(err.Error(), "rpc error:") != 1 {
		t.Errorf("rendered error = %q: a status must not be wrapped in a status", err)
	}
}

// The hook is optional: unset, it refuses nothing.
func TestNoRejectTracesHookAcceptsEverything(t *testing.T) {
	meta := &countingMeta{fakeMeta: newMeta()}
	texp := &captureTraces{}
	s := NewServer(ServerConfig{Enricher: NewEnricher(Config{Meta: meta}), Traces: texp})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", s.handleHTTPTraces)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	body, err := ptraceotlp.NewExportRequestFromTraces(
		tracesWith(map[string]string{"container.id": "cafe01", refuseAttr: "yes"})).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/traces", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d with no guard configured", resp.StatusCode)
	}
	if len(texp.traces) != 1 || meta.n() == 0 {
		t.Errorf("with no guard the payload must be enriched and forwarded: traces=%d lookups=%d",
			len(texp.traces), meta.n())
	}
}
