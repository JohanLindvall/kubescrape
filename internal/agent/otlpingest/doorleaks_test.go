// SPDX-License-Identifier: MIT

package otlpingest

// What an unauthenticated listener gives back, and what it allocates while
// refusing. The sender drives both, so both are bounded.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
)

// The refusal's error is logged and also echoed in the response body by
// WriteBodyError, so it must carry the offending header clipped, never
// verbatim.
func TestDoorRefusalErrorsCarryOnlyAClippedHeaderValue(t *testing.T) {
	huge := strings.Repeat("Z", 256*1024)
	cases := []struct {
		name, header, value string
	}{
		{"content type", "Content-Type", "application/x-" + huge},
		{"content encoding", "Content-Encoding", "br-" + huge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			br := newIngestBodyReader(maxIngestBody, &byteBudget{limit: maxBufferBytes}, log)

			req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(nil))
			req.Header.Set(tc.header, tc.value)
			_, _, err := br.Read(req)
			if err == nil {
				t.Fatal("the door admitted the request")
			}
			if strings.Contains(err.Error(), strings.Repeat("Z", maxLoggedValueBytes+1)) {
				t.Errorf("the refusal error is %d bytes: it re-renders the sender's header in full, "+
					"which is both the log line the clip exists to bound and the body the sender is sent",
					len(err.Error()))
			}
			// The refusal must still name the offending value. The encoding arm
			// reports the folded token it matched on.
			if !strings.Contains(strings.ToUpper(err.Error()), "ZZZ") {
				t.Errorf("the refusal dropped the value instead of clipping it: %v", err)
			}
			if out := buf.String(); len(out) > 4096 {
				t.Errorf("one refusal produced %d bytes of log", len(out))
			}
		})
	}
}

// Content-coding tokens are case-insensitive (RFC 9110 8.4.1).

// A proxy or SDK that title-cases header values must not lose every batch to a
// permanent 400. `x-gzip` is the older name of the same coding.
func TestContentEncodingIsMatchedCaseInsensitively(t *testing.T) {
	exp := &captureExporter{}
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: exp})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("container.id", "cafe01")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	body := gzipped(t, raw)

	for _, enc := range []string{"gzip", "Gzip", "GZIP", "x-gzip", "X-Gzip", " gzip "} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", enc)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("Content-Encoding: %q answered %d (%s); the token is case-insensitive and the "+
				"refusal is permanent, so the sender drops every batch it ever produces",
				enc, resp.StatusCode, strings.TrimSpace(string(got)))
		}
	}
	if len(exp.logs) != 6 {
		t.Errorf("forwarded %d payloads, want 6", len(exp.logs))
	}

	// A coding this receiver does not implement is still refused.
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "br")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("an unimplemented coding answered %d, want 400", resp.StatusCode)
	}
}

type failingExporter struct{ err error }

func (f *failingExporter) ExportLogs(context.Context, plog.Logs) error          { return f.err }
func (f *failingExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return f.err }

// The listeners authenticate nothing, so a forward failure must not tell the
// sender the endpoint URL, the collector's address or response body, or a
// tenant destination's error. The sender needs only the status; the detail
// goes to the log.
func TestForwardFailureTellsTheSenderNothingAboutTheCollector(t *testing.T) {
	// net/http's rendering of a failed POST (endpoint and resolved address),
	// and the collector's own response body.
	secrets := []string{
		"otel-collector.monitoring", "10.96.4.7", "tenant-b-endpoint", "s3cr3t-detail",
	}
	cases := []struct {
		name      string
		err       error
		httpCode  int
		grpcCode  codes.Code
		permanent bool
	}{
		{
			name: "transient dial failure",
			err: errors.New(`Post "https://otel-collector.monitoring:4318/v1/logs": ` +
				`dial tcp 10.96.4.7:4318: connect: connection refused`),
			httpCode: http.StatusServiceUnavailable,
			grpcCode: codes.Unavailable,
		},
		{
			name:      "permanent upstream rejection quoting the collector",
			err:       &otlpexport.HTTPStatusError{Code: 400, Body: "s3cr3t-detail from tenant-b-endpoint"},
			httpCode:  http.StatusBadRequest,
			grpcCode:  codes.InvalidArgument,
			permanent: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			s := NewServer(ServerConfig{
				Logger:   log,
				Enricher: newEnricher(newMeta(), MetricsAuto),
				Exporter: &failingExporter{err: tc.err},
			})
			mux := http.NewServeMux()
			mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
			srv := httptest.NewServer(mux)
			defer srv.Close()

			ld := plog.NewLogs()
			rl := ld.ResourceLogs().AppendEmpty()
			rl.Resource().Attributes().PutStr("container.id", "cafe01")
			rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
			raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
			if err != nil {
				t.Fatal(err)
			}

			resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()

			if resp.StatusCode != tc.httpCode {
				t.Errorf("HTTP status = %d, want %d", resp.StatusCode, tc.httpCode)
			}
			for _, secret := range secrets {
				if strings.Contains(string(body), secret) {
					t.Errorf("the 503/400 body disclosed %q to an unauthenticated sender: %q",
						secret, strings.TrimSpace(string(body)))
				}
			}
			if strings.TrimSpace(string(body)) == "" {
				t.Error("the sender was told nothing at all; the fixed text is a replacement, not a removal")
			}

			gerr := grpcExportLogs(s, ld)
			if gerr == nil {
				t.Fatal("the gRPC arm did not fail")
			}
			st, ok := status.FromError(gerr)
			if !ok {
				t.Fatalf("a bare error reached the sender: %v", gerr)
			}
			if st.Code() != tc.grpcCode {
				t.Errorf("gRPC code = %s, want %s", st.Code(), tc.grpcCode)
			}
			for _, secret := range secrets {
				if strings.Contains(st.Message(), secret) {
					t.Errorf("the gRPC status disclosed %q: %q", secret, st.Message())
				}
			}

			// The detail is in the operator's log.
			out := buf.String()
			if !strings.Contains(out, "otel-collector.monitoring") && !strings.Contains(out, "s3cr3t-detail") {
				t.Errorf("the failure detail reached neither the sender nor the log: %s", out)
			}
		})
	}
}

// Senders drop a batch on a ResourceExhausted without RetryInfo, so the
// redaction must keep that detail when it rebuilds the status.
func TestRedactedForwardStatusKeepsRetryInfo(t *testing.T) {
	// The upstream also carries details that describe the backend; only the
	// RetryInfo may reach the sender.
	up, err := status.New(codes.ResourceExhausted, "collector at https://otel-collector.monitoring:4317 is overloaded").
		WithDetails(
			&errdetails.DebugInfo{Detail: "dial tcp 10.96.4.7:4317 tenant-b"},
			&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Second)},
			&errdetails.ErrorInfo{Domain: "tenant-b.example", Metadata: map[string]string{"org": "acme"}},
		)
	if err != nil {
		t.Fatal(err)
	}
	upstream := fmt.Errorf("route tenant-b: %w", up.Err())

	got := redactedForwardStatus(upstream, forwardFailureText(upstream))
	st, ok := status.FromError(got)
	if !ok {
		t.Fatalf("not a status: %v", got)
	}
	if st.Code() != codes.ResourceExhausted {
		t.Errorf("code = %s, want ResourceExhausted (the sender must still see back-pressure)", st.Code())
	}
	if strings.Contains(st.Message(), "otel-collector.monitoring") {
		t.Errorf("the collector's endpoint survived the redaction: %q", st.Message())
	}
	details := st.Details()
	if len(details) != 1 {
		t.Fatalf("%d details reached the sender, want exactly the RetryInfo: %v", len(details), details)
	}
	if _, ok := details[0].(*errdetails.RetryInfo); !ok {
		t.Errorf("the surviving detail is %T, want *errdetails.RetryInfo: without it a conformant sender "+
			"treats ResourceExhausted as permanent and discards the batch", details[0])
	}
}

// A retryable upstream Unavailable keeps its code (grpcForwardCode) but loses
// the details that name the backend.
func TestRedactedForwardStatusDropsTheBackendsOwnDetails(t *testing.T) {
	up, err := status.New(codes.Unavailable, "backend down").WithDetails(
		&errdetails.DebugInfo{Detail: "dial tcp 10.96.4.7:4317 tenant-b-endpoint"},
		&errdetails.ErrorInfo{Domain: "otel-collector.monitoring", Metadata: map[string]string{"org": "s3cr3t-detail"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &failingExporter{err: fmt.Errorf("route tenant-b: %w", up.Err())},
	})
	gerr := grpcExportLogs(s, oneLogsPush())
	st, ok := status.FromError(gerr)
	if !ok {
		t.Fatalf("a bare error reached the sender: %v", gerr)
	}
	if st.Code() != codes.Unavailable {
		t.Errorf("gRPC code = %s, want Unavailable", st.Code())
	}
	if len(st.Details()) != 0 {
		t.Errorf("the backend's own status details reached an unauthenticated sender: %v", st.Details())
	}
}

// The admission hook must run after the strip: deciding on the raw attributes
// would let any pod be admitted under a namespace it merely claims. Each
// signal's forward step spells the order separately, so all three signals and
// both transports are pinned.
func TestAdmitHookSeesTheSanitizedResource(t *testing.T) {
	// forgedResource carries a resolvable container.id (namespace "default"), a
	// forged namespace and route, and its own service.name.
	forgedResource := func(at pcommon.Map) {
		at.PutStr("container.id", "cafe01")
		at.PutStr("k8s.namespace.name", "payments")
		at.PutStr(testResKey, "payments-route")
		at.PutStr("service.name", "attacker-app")
	}
	type push struct {
		signal string
		// grpc and http push through that transport's real entry point;
		// forwarded reads back the resource the exporter received.
		grpc      func(s *Server) error
		http      func(t *testing.T, s *Server) int
		forwarded func(exp *captureExporter, texp *captureTraces) (pcommon.Map, bool)
	}
	postTo := func(s *Server, handler func(http.ResponseWriter, *http.Request), path string, body []byte) int {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-protobuf")
		rec := httptest.NewRecorder()
		handler(rec, req)
		return rec.Code
	}
	logs := func() plog.Logs {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		forgedResource(rl.Resource().Attributes())
		rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
		return ld
	}
	metrics := func() pmetric.Metrics {
		md := pmetric.NewMetrics()
		rm := md.ResourceMetrics().AppendEmpty()
		forgedResource(rm.Resource().Attributes())
		dp := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
		return md
	}
	traces := func() ptrace.Traces {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		forgedResource(rs.Resource().Attributes())
		rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("op")
		return td
	}
	marshal := func(t *testing.T, m interface{ MarshalProto() ([]byte, error) }) []byte {
		t.Helper()
		b, err := m.MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pushes := []push{
		{
			signal: "logs",
			grpc:   func(s *Server) error { return grpcExportLogs(s, logs()) },
			http: func(t *testing.T, s *Server) int {
				return postTo(s, s.handleHTTPLogs, "/v1/logs", marshal(t, plogotlp.NewExportRequestFromLogs(logs())))
			},
			forwarded: func(exp *captureExporter, _ *captureTraces) (pcommon.Map, bool) {
				if len(exp.logs) != 1 {
					return pcommon.Map{}, false
				}
				return exp.logs[0].ResourceLogs().At(0).Resource().Attributes(), true
			},
		},
		{
			signal: "metrics",
			grpc: func(s *Server) error {
				_, err := (&metricsGRPC{s: s}).Export(context.Background(), pmetricotlp.NewExportRequestFromMetrics(metrics()))
				return err
			},
			http: func(t *testing.T, s *Server) int {
				return postTo(s, s.handleHTTPMetrics, "/v1/metrics",
					marshal(t, pmetricotlp.NewExportRequestFromMetrics(metrics())))
			},
			forwarded: func(exp *captureExporter, _ *captureTraces) (pcommon.Map, bool) {
				if len(exp.metrics) != 1 {
					return pcommon.Map{}, false
				}
				return exp.metrics[0].ResourceMetrics().At(0).Resource().Attributes(), true
			},
		},
		{
			signal: "traces",
			grpc: func(s *Server) error {
				_, err := (&tracesGRPC{s: s}).Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(traces()))
				return err
			},
			http: func(t *testing.T, s *Server) int {
				return postTo(s, s.handleHTTPTraces, "/v1/traces",
					marshal(t, ptraceotlp.NewExportRequestFromTraces(traces())))
			},
			forwarded: func(_ *captureExporter, texp *captureTraces) (pcommon.Map, bool) {
				if len(texp.traces) != 1 {
					return pcommon.Map{}, false
				}
				return texp.traces[0].ResourceSpans().At(0).Resource().Attributes(), true
			},
		},
	}
	for _, p := range pushes {
		for _, transport := range []string{"grpc", "http"} {
			t.Run(p.signal+"/"+transport, func(t *testing.T) {
				var seen []map[string]any
				enr := newEnricher(newMeta(), MetricsAuto)
				exp, texp := &captureExporter{}, &captureTraces{}
				s := NewServer(ServerConfig{
					Enricher: enr,
					Exporter: exp,
					Traces:   texp,
					Admit: func(a pcommon.Map) bool {
						seen = append(seen, a.AsRaw())
						return true
					},
					ReservedAttrs: ReservedAttrs{
						Resource: []string{testResKey},
						Identity: enr.SenderIdentityStrip(),
					},
				})
				if transport == "grpc" {
					if err := p.grpc(s); err != nil {
						t.Fatal(err)
					}
				} else if code := p.http(t, s); code != http.StatusOK {
					t.Fatalf("status = %d", code)
				}

				if len(seen) != 1 {
					t.Fatalf("the hook ran %d times, want 1", len(seen))
				}
				for _, forged := range []string{"k8s.namespace.name", testResKey} {
					if v, ok := seen[0][forged]; ok {
						t.Errorf("the hook was shown %s=%v — the sender's own unverified claim, which the "+
							"receiver deletes one step later, so a policy keyed on it gates nothing", forged, v)
					}
				}
				// A per-sender policy keys on what the sender owns: the lookup key
				// and the service name.
				for _, want := range []string{"container.id", "service.name"} {
					if _, ok := seen[0][want]; !ok {
						t.Errorf("the hook lost %q: the strip must not take the attribution input or the "+
							"sender's own name with it", want)
					}
				}
				// The resolved namespace still lands on the forwarded resource.
				res, ok := p.forwarded(exp, texp)
				if !ok {
					t.Fatal("the push was not forwarded exactly once")
				}
				if v, ok := res.Get("k8s.namespace.name"); !ok || v.Str() != "default" {
					t.Errorf("k8s.namespace.name = %q on the forwarded payload, want the resolved \"default\"", v.Str())
				}
			})
		}
	}
}

// This receiver's own refusal is not redacted. The loop guard names only the
// re-shard marker, and that name tells an operator which misconfigured
// kubescrape hop to fix.
func TestReceivePathRefusalKeepsItsOwnWordsWhereAForwardFailureDoesNot(t *testing.T) {
	const marker = "kubescrape.service_graph.forwarded"
	const forwardLine = "forwarding a pushed payload failed"
	server := func(logged *bytes.Buffer) *Server {
		return NewServer(ServerConfig{
			Enricher: newEnricher(newMeta(), MetricsAuto),
			Traces:   &captureTraces{},
			RejectTraces: func(context.Context, ptrace.Traces) error {
				return status.Error(codes.InvalidArgument,
					"refusing a payload carrying "+marker+" on an application port")
			},
			Logger: slog.New(slog.NewTextHandler(logged, nil)),
		})
	}

	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("container.id", "cafe01")
	rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("s")

	t.Run("grpc", func(t *testing.T) {
		var logged bytes.Buffer
		g := &tracesGRPC{s: server(&logged)}
		_, err := g.Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td))
		if err == nil {
			t.Fatal("the guard's refusal did not reach the caller")
		}
		st, ok := status.FromError(err)
		if !ok || st.Code() != codes.InvalidArgument {
			t.Fatalf("status = %v, want InvalidArgument", err)
		}
		if !strings.Contains(st.Message(), marker) {
			t.Errorf("the refusal %q no longer names the marker that caused it", st.Message())
		}
		if strings.Count(err.Error(), "rpc error:") != 1 {
			t.Errorf("the guard's status was re-wrapped in a status: %q", err)
		}
		if strings.Contains(logged.String(), forwardLine) {
			t.Errorf("a receive-path refusal was narrated as a failed forward:\n%s", logged.String())
		}
	})

	// The HTTP arm has its own copy of the branch (servePush). Both texts
	// answer 400, so check the body and the log, not just the status.
	t.Run("http", func(t *testing.T) {
		var logged bytes.Buffer
		s := server(&logged)
		body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/x-protobuf")
		w := httptest.NewRecorder()
		s.handleHTTPTraces(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", w.Code)
		}
		if got := w.Body.String(); !strings.Contains(got, marker) {
			t.Errorf("the refusal body %q no longer names the marker that caused it", got)
		}
		for _, redacted := range []string{
			forwardFailureText(status.Error(codes.InvalidArgument, "x")),
			forwardFailureText(errors.New("x")),
		} {
			if strings.Contains(w.Body.String(), redacted) {
				t.Errorf("the refusal was answered with the redacted forward-failure text %q", redacted)
			}
		}
		if strings.Contains(logged.String(), forwardLine) {
			t.Errorf("a receive-path refusal was narrated as a failed forward:\n%s", logged.String())
		}
	})
}
