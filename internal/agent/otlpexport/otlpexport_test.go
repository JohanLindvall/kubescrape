// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
)

func testMetrics() pmetric.Metrics {
	md := pmetric.NewMetrics()
	m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("x")
	m.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)
	return md
}

func TestHTTPExportWithBearer(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok42\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotAuth, gotCT, gotEnc, gotPath string
	var gotPoints int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		gotEnc = r.Header.Get("Content-Encoding")
		gotPath = r.URL.Path
		reader := io.Reader(r.Body)
		if gotEnc == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			reader = zr
		}
		body, err := io.ReadAll(reader)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		req := pmetricotlp.NewExportRequest()
		if err := req.UnmarshalProto(body); err == nil {
			gotPoints = req.Metrics().DataPointCount()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// Default compression is gzip; "none" sends the plain body.
	for _, compression := range []string{"", "none"} {
		gotPoints = 0
		c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
			BearerTokenFile: tokenFile, Compression: compression})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.ExportMetrics(context.Background(), testMetrics()); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		if gotAuth != "Bearer tok42" || gotCT != "application/x-protobuf" || gotPath != "/v1/metrics" {
			t.Fatalf("auth=%q ct=%q path=%q", gotAuth, gotCT, gotPath)
		}
		wantEnc := "gzip"
		if compression == "none" {
			wantEnc = ""
		}
		if gotEnc != wantEnc {
			t.Fatalf("Content-Encoding = %q, want %q (compression %q)", gotEnc, wantEnc, compression)
		}
		if gotPoints != 1 {
			t.Fatalf("decoded points = %d (compression %q)", gotPoints, compression)
		}
	}

	if _, err := New(Config{Endpoint: srv.URL, Protocol: "http", Compression: "snappy"}); err == nil {
		t.Fatal("invalid compression must error")
	}
}

func TestHTTPExportRetries(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		RetryAttempts: 3, RetryBackoff: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ExportMetrics(context.Background(), testMetrics()); err != nil {
		t.Fatalf("export after retries: %v (calls=%d)", err, calls.Load())
	}
	if calls.Load() != 3 {
		t.Fatalf("calls = %d, want 3", calls.Load())
	}

	// Exhausted retries surface the error.
	calls.Store(-100)
	if err := c.ExportMetrics(context.Background(), testMetrics()); err == nil {
		t.Fatal("expected error after exhausted retries")
	}
}

type grpcState struct {
	mu      sync.Mutex
	logs    int
	metrics int
	traces  int
	auth    string
}

func (s *grpcState) captureAuth(ctx context.Context) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("authorization"); len(v) > 0 {
			s.auth = v[0]
		}
	}
}

type logSink struct {
	plogotlp.UnimplementedGRPCServer
	st *grpcState
}

func (s *logSink) Export(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.logs += req.Logs().LogRecordCount()
	s.st.captureAuth(ctx)
	return plogotlp.NewExportResponse(), nil
}

type metricSink struct {
	pmetricotlp.UnimplementedGRPCServer
	st *grpcState
}

func (s *metricSink) Export(ctx context.Context, req pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.metrics += req.Metrics().DataPointCount()
	s.st.captureAuth(ctx)
	return pmetricotlp.NewExportResponse(), nil
}

type traceSink struct {
	ptraceotlp.UnimplementedGRPCServer
	st *grpcState
}

func (s *traceSink) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.traces += req.Traces().SpanCount()
	s.st.captureAuth(ctx)
	return ptraceotlp.NewExportResponse(), nil
}

func testTraces() ptrace.Traces {
	td := ptrace.NewTraces()
	span := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("op")
	return td
}

func TestGRPCExport(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sink := &grpcState{}
	srv := grpc.NewServer()
	plogotlp.RegisterGRPCServer(srv, &logSink{st: sink})
	pmetricotlp.RegisterGRPCServer(srv, &metricSink{st: sink})
	ptraceotlp.RegisterGRPCServer(srv, &traceSink{st: sink})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("grpc-tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{
		Endpoint: lis.Addr().String(), Protocol: "grpc", Insecure: true,
		Timeout: 5 * time.Second, BearerTokenFile: tokenFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	if err := c.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	if err := c.ExportMetrics(context.Background(), testMetrics()); err != nil {
		t.Fatal(err)
	}
	if err := c.ExportTraces(context.Background(), testTraces()); err != nil {
		t.Fatal(err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.logs != 1 || sink.metrics != 1 || sink.traces != 1 {
		t.Fatalf("received logs=%d metrics=%d traces=%d", sink.logs, sink.metrics, sink.traces)
	}
	if sink.auth != "Bearer grpc-tok" {
		t.Fatalf("authorization = %q", sink.auth)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := New(Config{Endpoint: "host:4317", Protocol: "http"}); err == nil {
		t.Fatal("http endpoint without scheme must error")
	}
	if _, err := New(Config{Endpoint: "x", Protocol: "carrier-pigeon"}); err == nil {
		t.Fatal("unknown protocol must error")
	}
	if _, err := New(Config{Endpoint: "x:1", Protocol: "grpc", Insecure: true, CAFile: "/nonexistent"}); err == nil {
		t.Fatal("missing CA file must error")
	}
}

// Traces over OTLP/HTTP round-trip (gzip default), decoded by the server.
func TestHTTPTracesExport(t *testing.T) {
	var gotPath string
	var gotSpans int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		reader := io.Reader(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			reader = zr
		}
		body, _ := io.ReadAll(reader)
		req := ptraceotlp.NewExportRequest()
		if err := req.UnmarshalProto(body); err == nil {
			gotSpans = req.Traces().SpanCount()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if err := c.ExportTraces(context.Background(), testTraces()); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/traces" || gotSpans != 1 {
		t.Fatalf("path=%q spans=%d", gotPath, gotSpans)
	}
}

// An UNMARKED traces payload passes through to the inner exporter unbuffered
// (owned_test.go covers the marked one), and Buffered reports a clear error when
// the inner exporter cannot handle traces at all.
func TestBufferedTracesPassthrough(t *testing.T) {
	ls, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()

	inner := &tracesFakeSender{}
	b := NewBuffered(inner, ls, nil, nil, 10*time.Millisecond, nil)
	if err := b.ExportTraces(context.Background(), testTraces()); err != nil {
		t.Fatal(err)
	}
	if inner.traces != 1 {
		t.Fatalf("traces forwarded = %d", inner.traces)
	}

	// An inner exporter without trace support yields an error, not a panic.
	b2 := NewBuffered(&fakeSender{}, ls, nil, nil, 10*time.Millisecond, nil)
	if err := b2.ExportTraces(context.Background(), testTraces()); err == nil {
		t.Fatal("expected error for non-traces inner exporter")
	}
}

type tracesFakeSender struct {
	fakeSender
	traces int
}

func (t *tracesFakeSender) ExportTraces(context.Context, ptrace.Traces) error {
	t.traces++
	return nil
}

// An oversized logs payload is delivered as several POSTs, each within
// MaxSendBytes, reassembling to the original records. This is the end-to-end
// guarantee that a non-chunking producer's batch is never rejected wholesale.
func TestHTTPExportSplitsOversizedLogs(t *testing.T) {
	const cap = 16 << 10
	var mu sync.Mutex
	var sizes []int
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reader := io.Reader(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			reader = zr
		}
		raw, _ := io.ReadAll(reader)
		req := plogotlp.NewExportRequest()
		if err := req.UnmarshalProto(raw); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ld := req.Logs()
		mu.Lock()
		sizes = append(sizes, (&plog.ProtoMarshaler{}).LogsSize(ld))
		for i := 0; i < ld.ResourceLogs().Len(); i++ {
			rl := ld.ResourceLogs().At(i)
			for j := 0; j < rl.ScopeLogs().Len(); j++ {
				lrs := rl.ScopeLogs().At(j).LogRecords()
				for k := 0; k < lrs.Len(); k++ {
					bodies = append(bodies, lrs.At(k).Body().Str())
				}
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		Compression: "none", MaxSendBytes: cap})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// One resource, many records: forces a within-resource split.
	ld := buildLogs(1, 2000, 60)
	if err := c.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sizes) < 2 {
		t.Fatalf("oversized payload arrived in %d POST(s), want it split into several", len(sizes))
	}
	for i, sz := range sizes {
		if sz > cap {
			t.Errorf("POST %d was %d bytes, over the %d cap", i, sz, cap)
		}
	}
	if got := len(bodies); got != 2000 {
		t.Fatalf("reassembled %d records, want 2000 (none lost or duplicated)", got)
	}
}

// A redirecting endpoint (e.g. an http→https ingress) must surface as a
// transient status error, never be followed: Go converts a redirected POST
// into a body-less GET, which either falsely acks (a 200 from whatever page
// the redirect lands on, committing offsets for undelivered records) or
// draws a 405 from the collector's GET handler that IsPermanent would treat
// as a definitive rejection and drain the disk backlog into drops.
func TestHTTPRedirectNotFollowed(t *testing.T) {
	redirectedGET := false
	final := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			redirectedGET = true
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer final.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, final.URL+r.URL.Path, http.StatusFound)
	}))
	defer redir.Close()

	c, err := New(Config{Endpoint: redir.URL, Protocol: "http", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	exportErr := c.ExportMetrics(context.Background(), testMetrics())
	var se *HTTPStatusError
	if !errors.As(exportErr, &se) || se.Code != http.StatusFound {
		t.Fatalf("export err = %v, want HTTPStatusError with code 302", exportErr)
	}
	if IsPermanent(exportErr) {
		t.Fatal("a redirect must classify as transient: the buffered backlog must survive an endpoint misconfiguration")
	}
	if redirectedGET {
		t.Fatal("client followed the redirect (POST converted to GET)")
	}
}

// THE DRIFT internal/bearer resolves, from this side of it: a token file that
// momentarily fails to re-read (the window in which kubelet swaps a projected
// ServiceAccount token, or an operator replaces a Secret) used to fail the
// WHOLE EXPORT. The agent's own client-side cache and the metadata service's
// accept set both kept the last good value through exactly that window; this
// exporter returned an error, so the batch was retried or — past the retry
// budget — rewound or spooled, for a credential the process still held and the
// collector would still have accepted.
func TestBearerTokenSurvivesAFailedReread(t *testing.T) {
	var gotAuth atomic.Value
	gotAuth.Store("")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok42\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		BearerTokenFile: tokenFile})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	// Re-read on every call so the swap window below is reached without waiting
	// out the production interval.
	c.token = bearer.NewFile(tokenFile, nil, bearer.WithInterval(time.Nanosecond))

	if err := c.ExportMetrics(context.Background(), testMetrics()); err != nil {
		t.Fatal(err)
	}
	if got := gotAuth.Load().(string); got != "Bearer tok42" {
		t.Fatalf("Authorization = %q, want Bearer tok42", got)
	}

	// The swap window: the file is briefly absent.
	if err := os.Remove(tokenFile); err != nil {
		t.Fatal(err)
	}
	gotAuth.Store("")
	if err := c.ExportMetrics(context.Background(), testMetrics()); err != nil {
		t.Fatalf("export failed during a token-file swap window: %v; the last good token must be presented instead", err)
	}
	if got := gotAuth.Load().(string); got != "Bearer tok42" {
		t.Fatalf("Authorization = %q, want the last good Bearer tok42", got)
	}

	// With NO good value ever read, the export still fails: there is nothing to
	// present, and silently exporting unauthenticated would be worse.
	c2, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		BearerTokenFile: filepath.Join(t.TempDir(), "never-existed")})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c2.Close() }()
	if err := c2.ExportMetrics(context.Background(), testMetrics()); err == nil {
		t.Fatal("an unreadable token file with nothing cached must fail the export")
	}
}

func TestTLSMaterialNeedsAnHTTPSEndpoint(t *testing.T) {
	cfg := Config{Endpoint: "http://collector:4318", Protocol: "http", CAFile: "/ca.pem"}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "plain http") {
		t.Errorf("Validate = %v, want the CA file refused on a plaintext endpoint", err)
	}
	cfg.Endpoint = "https://collector:4318"
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate = %v for https", err)
	}
}
