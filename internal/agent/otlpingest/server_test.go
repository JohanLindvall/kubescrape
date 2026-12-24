// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bytes"
	"context"
	"fmt"
	mathrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/diskqueue"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/klauspost/compress/gzip"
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
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

type captureExporter struct {
	logs    []plog.Logs
	metrics []pmetric.Metrics
	fail    bool
}

func (c *captureExporter) ExportLogs(_ context.Context, ld plog.Logs) error {
	if c.fail {
		return context.DeadlineExceeded
	}
	c.logs = append(c.logs, ld)
	return nil
}

func (c *captureExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	if c.fail {
		return context.DeadlineExceeded
	}
	c.metrics = append(c.metrics, md)
	return nil
}

func httpTestServer(t *testing.T, exp Exporter) *httptest.Server {
	t.Helper()
	srv, _ := probedHTTPTestServer(t, exp)
	return srv
}

// probedHTTPTestServer is httpTestServer behind a handlerProbe (admit_test.go).
func probedHTTPTestServer(t *testing.T, exp Exporter) (*httptest.Server, *handlerProbe) {
	t.Helper()
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	mux.HandleFunc("POST /v1/metrics", s.handleHTTPMetrics)
	probe := &handlerProbe{next: mux}
	srv := httptest.NewServer(probe)
	t.Cleanup(srv.Close)
	return srv, probe
}

func TestHTTPLogsRoundTrip(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("container.id", "cafe01")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exported %d log batches", len(exp.logs))
	}
	a := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("enrichment missing from exported logs: %q", v.Str())
	}
}

func TestHTTPRejectsBadContentType(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	resp, err := http.Post(srv.URL+"/v1/logs", "application/json", bytes.NewReader([]byte("{}")))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("status = %d, want 415", resp.StatusCode)
	}
}

// A parameterized media type is still the right media type.
func TestHTTPParameterizedContentType(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf; charset=utf-8", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	if len(exp.logs) != 1 {
		t.Errorf("exported %d log batches", len(exp.logs))
	}
}

func TestHTTPMalformedPayload(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	resp, err := http.Post(srv.URL+"/v1/metrics", "application/x-protobuf", bytes.NewReader([]byte("not-proto")))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}

func TestHTTPExportFailure(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{fail: true})
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	body, _ := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", resp.StatusCode)
	}
}

type errExporter struct{ err error }

func (e *errExporter) ExportLogs(context.Context, plog.Logs) error          { return e.err }
func (e *errExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return e.err }

// A permanent upstream rejection must reach the HTTP sender as 400 (do not
// retry), as on the gRPC path, not as a retryable 503.
func TestHTTPExportPermanentRejection(t *testing.T) {
	srv := httpTestServer(t, &errExporter{err: &otlpexport.HTTPStatusError{Code: 400, Body: "bad"}})
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	body, _ := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 (permanent rejection must not be retried)", resp.StatusCode)
	}

	// A retryable upstream condition (spool back-pressure) stays 503.
	srv2 := httpTestServer(t, &errExporter{err: diskqueue.ErrFull})
	resp2, err := http.Post(srv2.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp2.Body.Close() }()
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 (back-pressure is retryable)", resp2.StatusCode)
	}
}

func pushedMetrics(containerID string) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", containerID)
	m := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("pushed_total")
	m.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)
	return md
}

func TestHTTPMetricsRoundTrip(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)
	body, err := pmetricotlp.NewExportRequestFromMetrics(pushedMetrics("cafe01")).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/metrics", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(exp.metrics) != 1 {
		t.Fatalf("exported %d metric batches", len(exp.metrics))
	}
	a := exp.metrics[0].ResourceMetrics().At(0).Resource().Attributes()
	if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("enrichment missing: %q", v.Str())
	}
}

// OTel SDKs commonly gzip OTLP/HTTP bodies.
func TestHTTPGzipBody(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("container.id", "cafe01")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	plain, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(plain)
	_ = zw.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(buf.Bytes()))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("gzip status %d", resp.StatusCode)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exported %d log batches", len(exp.logs))
	}
	a := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("enrichment missing after gzip decode: %q", v.Str())
	}

	for _, tc := range []struct{ enc, body string }{
		{"gzip", "not gzip"},
		{"zstd", "whatever"},
	} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader([]byte(tc.body)))
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", tc.enc)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("encoding %q status = %d, want 400", tc.enc, resp.StatusCode)
		}
	}
}

func TestServerGRPC(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	exp := &captureExporter{}
	srv := NewServer(ServerConfig{
		GRPCAddr: addr,
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exp,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	logs := plogotlp.NewGRPCClient(conn)
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("container.id", "cafe01")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	var lastErr error
	for range 100 {
		if _, lastErr = logs.Export(context.Background(), plogotlp.NewExportRequestFromLogs(ld)); lastErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatal(lastErr)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exported %d log batches", len(exp.logs))
	}
	a := exp.logs[0].ResourceLogs().At(0).Resource().Attributes()
	if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("gRPC logs not enriched: %q", v.Str())
	}

	metrics := pmetricotlp.NewGRPCClient(conn)
	if _, err := metrics.Export(context.Background(), pmetricotlp.NewExportRequestFromMetrics(pushedMetrics("cafe01"))); err != nil {
		t.Fatal(err)
	}
	if len(exp.metrics) != 1 {
		t.Fatalf("exported %d metric batches", len(exp.metrics))
	}
	ma := exp.metrics[0].ResourceMetrics().At(0).Resource().Attributes()
	if v, _ := ma.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("gRPC metrics not enriched: %q", v.Str())
	}

	exp.fail = true
	if _, err := logs.Export(context.Background(), plogotlp.NewExportRequestFromLogs(ld)); err == nil {
		t.Error("export failure must propagate to the gRPC sender")
	}
}

// retryInfoStatus attaches the RetryInfo detail without which senders do not
// retry a ResourceExhausted.
func retryInfoStatus(c codes.Code, msg string) error {
	st, err := status.New(c, msg).WithDetails(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(time.Second),
	})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

// GRPCForwardStatus must return retryable codes for transient forwarding
// failures and permanent codes only for definitive upstream rejections.
func TestGRPCForwardStatus(t *testing.T) {
	cases := []struct {
		err  error
		want codes.Code
	}{
		{diskqueue.ErrFull, codes.Unavailable},
		{&otlpexport.HTTPStatusError{Code: 503, Body: "overloaded"}, codes.Unavailable},
		{&otlpexport.HTTPStatusError{Code: 429, Body: "slow down"}, codes.Unavailable},
		{&otlpexport.HTTPStatusError{Code: 400, Body: "bad"}, codes.InvalidArgument},
		// Transient per otlpexport.IsPermanent: a rotating bearer token produces
		// it.
		{&otlpexport.HTTPStatusError{Code: 401, Body: "unauthorized"}, codes.Unavailable},
		{&otlpexport.HTTPStatusError{Code: 404, Body: "not here"}, codes.Unavailable},
		{context.DeadlineExceeded, codes.Unavailable},
		// A bare ResourceExhausted becomes Unavailable: without RetryInfo the
		// OTel SDK and the Collector drop the batch.
		{status.Error(codes.ResourceExhausted, "too large"), codes.Unavailable},
		// With RetryInfo it is retryable, and the specific code is kept.
		{retryInfoStatus(codes.ResourceExhausted, "too large"), codes.ResourceExhausted},
		{status.Error(codes.Unavailable, "collector restarting"), codes.Unavailable},
		{status.Error(codes.Aborted, "conflict"), codes.Aborted},
		// Senders treat these codes as permanent, but IsPermanent calls the
		// condition transient, so they must not be relayed.
		{status.Error(codes.Unauthenticated, "token rotating"), codes.Unavailable},
		{status.Error(codes.PermissionDenied, "denied"), codes.Unavailable},
		{status.Error(codes.Internal, "upstream bug"), codes.Unavailable},
	}
	for _, c := range cases {
		got := status.Code(GRPCForwardStatus(c.err))
		if got != c.want {
			t.Errorf("GRPCForwardStatus(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// A listener that cannot bind must make Run return an error, so main exits
// instead of looking healthy while apps push into a void.
func TestRunReturnsListenerError(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()

	srv := NewServer(ServerConfig{
		HTTPAddr: occupied.Addr().String(),
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &captureExporter{},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Run(ctx); err == nil {
		t.Fatal("Run = nil with the HTTP port already bound, want error")
	}

	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	_ = free.Close()
	ready := make(chan struct{})
	srv2 := NewServer(ServerConfig{
		HTTPAddr: addr,
		Ready:    func() { close(ready) },
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &captureExporter{},
	})
	ctx2, cancel2 := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv2.Run(ctx2) }()
	select {
	case <-ready:
	case err := <-errCh:
		t.Fatalf("Run returned %v before its listener was bound", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run never reported its listener bound")
	}
	cancel2()
	if err := <-errCh; err != nil {
		t.Fatalf("Run after ctx cancel = %v, want nil", err)
	}
}

// An oversized body must be 413, not truncated: a truncated protobuf could
// decode and be acked without its tail.
func TestHTTPBodyTooLarge(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	big := bytes.Repeat([]byte{0x0a}, maxIngestBody+2)
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(big))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
}

// Truncating an oversized compressed body reads as a gzip error, which must
// still answer 413 and not blame the sender with a 400. The decompressed cap
// is also 413.
func TestHTTPGzipBodyTooLarge(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})

	post := func(body []byte) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}

	// Incompressible, so the compressed body itself exceeds the cap.
	raw := make([]byte, maxIngestBody+(1<<20))
	rnd := mathrand.New(mathrand.NewSource(1))
	_, _ = rnd.Read(raw)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(raw)
	_ = zw.Close()
	if buf.Len() <= maxIngestBody {
		t.Fatalf("test payload compressed to %d bytes, below the cap", buf.Len())
	}
	if code := post(buf.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized compressed body status = %d, want 413", code)
	}

	// Zip bomb: small compressed, over the cap decompressed.
	var bomb bytes.Buffer
	zw = gzip.NewWriter(&bomb)
	_, _ = zw.Write(make([]byte, maxIngestBody+2))
	_ = zw.Close()
	if code := post(bomb.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("zip-bomb status = %d, want 413", code)
	}
}

// In a mixed batch, the resource with its own ID keeps its enrichment when the
// batch is split.
func TestAutoSplitKeepsResourceLevelID(t *testing.T) {
	md := pmetric.NewMetrics()
	rmA := md.ResourceMetrics().AppendEmpty()
	rmA.SetSchemaUrl("https://example.com/schema/1")
	rmA.Resource().Attributes().PutStr("container.id", "cafe01")
	mA := rmA.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	mA.SetName("a_metric")
	mA.Metadata().PutStr("prometheus.type", "gauge")
	mA.SetEmptyGauge().DataPoints().AppendEmpty().SetDoubleValue(1)
	rmB := md.ResourceMetrics().AppendEmpty()
	mB := rmB.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	mB.SetName("b_metric")
	dpB := mB.SetEmptyGauge().DataPoints().AppendEmpty()
	dpB.SetDoubleValue(1)
	dpB.Attributes().PutStr("k8s.pod.uid", "pod-uid-2")

	out := newEnricher(newMeta(), MetricsAuto).EnrichMetrics(context.Background(), md)
	got := collectPodNames(out)
	if got["web-1"] != 1 || got["web-2"] != 1 {
		t.Fatalf("mixed auto-split points = %+v (resource-level ID lost)", got)
	}
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		if name, _ := rm.Resource().Attributes().Get("k8s.pod.name"); name.Str() == "web-1" {
			if rm.SchemaUrl() != "https://example.com/schema/1" {
				t.Errorf("schema url = %q", rm.SchemaUrl())
			}
			m := rm.ScopeMetrics().At(0).Metrics().At(0)
			if v, ok := m.Metadata().Get("prometheus.type"); !ok || v.Str() != "gauge" {
				t.Errorf("metric metadata lost: %v", m.Metadata().AsRaw())
			}
		}
	}
}

func tracesWith(resAttrs map[string]string) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	for k, v := range resAttrs {
		rs.Resource().Attributes().PutStr(k, v)
	}
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("op")
	return td
}

type captureTraces struct{ traces []ptrace.Traces }

func (c *captureTraces) ExportTraces(_ context.Context, td ptrace.Traces) error {
	c.traces = append(c.traces, td)
	return nil
}

func TestHTTPTracesRoundTrip(t *testing.T) {
	texp := &captureTraces{}
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: &captureExporter{}, Traces: texp})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", s.handleHTTPTraces)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	body, err := ptraceotlp.NewExportRequestFromTraces(tracesWith(map[string]string{"container.id": "cafe01"})).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/traces", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if len(texp.traces) != 1 {
		t.Fatalf("forwarded traces = %d", len(texp.traces))
	}
	got := texp.traces[0].ResourceSpans().At(0).Resource().Attributes()
	if v, ok := got.Get("k8s.pod.name"); !ok || v.Str() != "web-1" {
		t.Fatalf("trace resource not enriched: %v", got.AsRaw())
	}
}

// With the fallback on, a resource with no ID resolves via the connection's
// peer IP; off, it stays untouched.
func TestPeerIPFallback(t *testing.T) {
	enr := NewEnricher(Config{Meta: newMeta(), PeerIPFallback: true})
	ld := plog.NewLogs()
	lr := ld.ResourceLogs().AppendEmpty()
	lr.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")

	ctx := withPeerIP(context.Background(), "10.1.2.3:41234")
	enr.EnrichLogs(ctx, ld)
	a := ld.ResourceLogs().At(0).Resource().Attributes()
	if v, ok := a.Get("k8s.pod.name"); !ok || v.Str() != "web-3" {
		t.Fatalf("peer-IP fallback did not enrich: %v", a.AsRaw())
	}

	enr2 := NewEnricher(Config{Meta: newMeta(), PeerIPFallback: false})
	ld2 := plog.NewLogs()
	ld2.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	enr2.EnrichLogs(ctx, ld2)
	if n := ld2.ResourceLogs().At(0).Resource().Attributes().Len(); n != 0 {
		t.Fatalf("fallback disabled but resource enriched: %d attrs", n)
	}

	ld3 := plog.NewLogs()
	ld3.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	enr.EnrichLogs(withPeerIP(context.Background(), "172.99.0.1:1"), ld3)
	if n := ld3.ResourceLogs().At(0).Resource().Attributes().Len(); n != 0 {
		t.Fatalf("unknown peer enriched: %d attrs", n)
	}
}

func TestPeerIPFallbackSplitMode(t *testing.T) {
	enr := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsDatapoint, PeerIPFallback: true})
	md := gaugeMetrics(nil, map[string]any{"path": "/x"}) // no IDs anywhere
	out := enr.EnrichMetrics(withPeerIP(context.Background(), "10.1.2.3:5"), md)
	got := collectPodNames(out)
	if got["web-3"] != 1 {
		t.Fatalf("split-mode peer fallback points = %+v", got)
	}
}

// The peer address reaches the enricher on both transports when the fallback
// is on. It is not stamped when off, the default: stamping allocates on every
// push for a value nothing reads.
func TestPeerAddressIsStampedOnlyWhenTheFallbackReadsIt(t *testing.T) {
	peerCtx := grpcpeer.NewContext(context.Background(),
		&grpcpeer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 41234}})
	idLess := func() plog.Logs {
		ld := plog.NewLogs()
		ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
		return ld
	}
	server := func(fallback bool) (*Server, *captureExporter) {
		exp := &captureExporter{}
		return NewServer(ServerConfig{
			Enricher: NewEnricher(Config{Meta: newMeta(), PeerIPFallback: fallback}),
			Exporter: exp,
		}), exp
	}
	podName := func(t *testing.T, exp *captureExporter) string {
		t.Helper()
		if len(exp.logs) != 1 {
			t.Fatalf("forwarded %d payloads, want 1", len(exp.logs))
		}
		v, _ := exp.logs[0].ResourceLogs().At(0).Resource().Attributes().Get("k8s.pod.name")
		return v.Str()
	}

	for _, fallback := range []bool{true, false} {
		want, wantPod := "", ""
		if fallback {
			want, wantPod = "10.1.2.3", "web-3"
		}
		t.Run(fmt.Sprintf("fallback=%v", fallback), func(t *testing.T) {
			s, _ := server(fallback)
			var got string
			if err := s.grpcExport(peerCtx, "logs", func(ctx context.Context) error {
				got = peerIP(ctx)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("gRPC: the forward saw peer %q, want %q", got, want)
			}

			// An id-less resource is attributed by its peer on both arms when the
			// fallback is on, and on neither when it is off.
			s, exp := server(fallback)
			if _, err := (&logsGRPC{s: s}).Export(peerCtx, plogotlp.NewExportRequestFromLogs(idLess())); err != nil {
				t.Fatal(err)
			}
			if got := podName(t, exp); got != wantPod {
				t.Errorf("gRPC: k8s.pod.name = %q, want %q", got, wantPod)
			}

			s, exp = server(fallback)
			body, err := plogotlp.NewExportRequestFromLogs(idLess()).MarshalProto()
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
			r.Header.Set("Content-Type", "application/x-protobuf")
			r.RemoteAddr = "10.1.2.3:41234"
			w := httptest.NewRecorder()
			s.handleHTTPLogs(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("HTTP: status %d", w.Code)
			}
			if got := podName(t, exp); got != wantPod {
				t.Errorf("HTTP: k8s.pod.name = %q, want %q", got, wantPod)
			}
		})
	}

	t.Run("off costs nothing", func(t *testing.T) {
		if testrace.Enabled {
			t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
		}
		s, _ := server(false)
		forward := func(context.Context) error { return nil }
		got := testing.AllocsPerRun(100, func() {
			if err := s.grpcExport(peerCtx, "logs", forward); err != nil {
				t.Fatal(err)
			}
		})
		if got != 0 {
			t.Errorf("an admitted gRPC push with the fallback off allocates %.0f times in the peer stamp, want 0", got)
		}
	})
}

func TestServerGRPCTraces(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	texp := &captureTraces{}
	srv := NewServer(ServerConfig{
		GRPCAddr: addr,
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &captureExporter{},
		Traces:   texp,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	traces := ptraceotlp.NewGRPCClient(conn)
	td := tracesWith(map[string]string{"container.id": "cafe01"})
	var lastErr error
	for range 100 {
		if _, lastErr = traces.Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td)); lastErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatal(lastErr)
	}
	if len(texp.traces) != 1 {
		t.Fatalf("forwarded traces = %d", len(texp.traces))
	}
	a := texp.traces[0].ResourceSpans().At(0).Resource().Attributes()
	if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Fatalf("trace resource not enriched over gRPC: %v", a.AsRaw())
	}
}

// Every in-flight push holds its body plus the decoded pdata, so over the
// bound a sender is refused retryably (429) with its payload intact.
func TestHTTPShedsOverInFlightBound(t *testing.T) {
	release := make(chan struct{})
	inFlight := make(chan struct{}, 1)
	blocking := blockingExporter(func() error {
		inFlight <- struct{}{}
		<-release
		return nil
	})
	s := NewServer(ServerConfig{
		Enricher:    newEnricher(newMeta(), MetricsAuto),
		Exporter:    blocking,
		MaxInFlight: 1,
	})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-inFlight // the one slot is taken

	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status %d over the in-flight bound; want 429 (retryable, sender keeps the payload)", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("no Retry-After on the shed response")
	}
	close(release)
}

// blockingExporter lets a test hold an in-flight slot.
type blockingExporter func() error

func (f blockingExporter) ExportLogs(context.Context, plog.Logs) error          { return f() }
func (f blockingExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return f() }

// The service-graph tier serves traces only (Exporter nil). It must answer
// Unimplemented or 404 for the other signals, not panic on the nil Exporter or
// ack telemetry it drops.
func TestTracesOnlyServerDoesNotServeLogsOrMetrics(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	traces := &captureTraces{}
	ready := make(chan struct{})
	srv := NewServer(ServerConfig{
		GRPCAddr: addr,
		HTTPAddr: "127.0.0.1:0",
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Traces:   traces,
		Ready:    sync.OnceFunc(func() { close(ready) }),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	// Ready fires only once every listener is bound: a green probe on an
	// unbound port would let a broken rollout proceed.
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("the server never reported ready")
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("container.id", "cafe01")
	rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("GET /")
	tc := ptraceotlp.NewGRPCClient(conn)
	var lastErr error
	for range 100 {
		if _, lastErr = tc.Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td)); lastErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("traces were refused by a traces-only server: %v", lastErr)
	}
	if len(traces.traces) != 1 {
		t.Fatalf("exported %d trace batches, want 1", len(traces.traces))
	}

	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	if _, err := plogotlp.NewGRPCClient(conn).Export(context.Background(), plogotlp.NewExportRequestFromLogs(ld)); err == nil {
		t.Error("a traces-only server accepted a logs push")
	} else if status.Code(err) != codes.Unimplemented {
		t.Errorf("logs push failed with %v, want Unimplemented (a named destination error)", status.Code(err))
	}
	if _, err := pmetricotlp.NewGRPCClient(conn).Export(context.Background(),
		pmetricotlp.NewExportRequestFromMetrics(pushedMetrics("cafe01"))); err == nil {
		t.Error("a traces-only server accepted a metrics push")
	} else if status.Code(err) != codes.Unimplemented {
		t.Errorf("metrics push failed with %v, want Unimplemented", status.Code(err))
	}
}

// On HTTP, /v1/logs and /v1/metrics are not routed.
func TestTracesOnlyServerHTTPRoutes(t *testing.T) {
	mux := http.NewServeMux()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Traces:   &captureTraces{},
	})
	// Mirror Run's registration rules.
	if s.cfg.Exporter != nil {
		t.Fatal("the fixture is not traces-only")
	}
	mux.HandleFunc("POST /v1/traces", s.handleHTTPTraces)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, path := range []string{"/v1/logs", "/v1/metrics"} {
		resp, err := http.Post(srv.URL+path, "application/x-protobuf", bytes.NewReader(nil))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("POST %s on a traces-only server = %d, want 404", path, resp.StatusCode)
		}
	}
}
