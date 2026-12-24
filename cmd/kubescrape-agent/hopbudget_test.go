// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// An owner whose hop budget is full refuses, the application reads that as retryable,
// and its retry delivers the span once. Meanwhile a push that needs no hop is taken.
func TestFullHopBudgetReachesTheApplicationAsRetryable(t *testing.T) {
	const fillerEvents = 1_200_000 // charged about 112 MiB, more than the whole budget
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("s3cr3t"), 0o600); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	run := func(t *testing.T, run func(context.Context) error, ready <-chan struct{}) {
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan error, 1)
		go func() { stopped <- run(ctx) }()
		t.Cleanup(func() {
			cancel()
			if err := testsupport.Receive(t, "a receiver to stop", stopped); err != nil {
				t.Error(err)
			}
		})
		testsupport.WaitFor(t, "a receiver to be ready", func() bool {
			select {
			case <-ready:
				return true
			case err := <-stopped:
				stopped <- err
				t.Fatalf("a receiver stopped before it was ready: %v", err)
			default:
			}
			return false
		})
	}

	for _, protocol := range []string{"grpc", "http"} {
		t.Run(protocol, func(t *testing.T) {
			delivered, local := &captureTraces{}, &captureTraces{}
			filling, release := make(chan struct{}), make(chan struct{})
			hop, app := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
			icfg := otlpingest.InternalConfig{
				MaxRecvBytes: 17 << 20, Tokens: fixedTokens{"s3cr3t"}, Logger: log,
				Consume: func(ctx context.Context, td ptrace.Traces) error {
					if td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Events().Len() == fillerEvents {
						close(filling)
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return ownerReceive(delivered)(ctx, td)
				},
			}
			scfg := otlpingest.ServerConfig{Enricher: otlpingest.NewEnricher(otlpingest.Config{}), Logger: log}
			endpoint := hop
			if protocol == "grpc" {
				icfg.GRPCAddr, scfg.GRPCAddr = hop, app
			} else {
				icfg.HTTPAddr, scfg.HTTPAddr = hop, app
				endpoint = "http://" + hop
			}
			client, err := otlpexport.New(otlpexport.Config{
				Endpoint: endpoint, Protocol: protocol, Insecure: true, BearerTokenFile: token, RetryAttempts: 1, Timeout: 30 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			resharder := servicegraph.NewResharderWithClients("entry", map[string]servicegraph.TracesExporter{"owner": client}, 0, log)
			scfg.Traces = &sgEntry{resharder: resharder, owner: local}
			hopReady, appReady := make(chan struct{}), make(chan struct{})
			icfg.Ready, scfg.Ready = func() { close(hopReady) }, func() { close(appReady) }
			run(t, otlpingest.NewInternalReceiver(icfg).Run, hopReady)
			run(t, otlpingest.NewServer(scfg).Run, appReady)

			ownedBy := func(shard string) []byte {
				td := oneClientSpan()
				for i := byte(0); ; i++ {
					id := pcommon.TraceID{i, 1}
					if resharder.Ring().Owner(id[:]) == shard {
						td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetTraceID(id)
						body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
						if err != nil {
							t.Fatal(err)
						}
						return body
					}
				}
			}
			push := appPusher(t, protocol, app)

			filler := ptrace.NewTraces()
			events := filler.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().Events()
			events.EnsureCapacity(fillerEvents)
			for range fillerEvents {
				events.AppendEmpty()
			}
			filled := make(chan error, 1)
			go func() { filled <- client.ExportTraces(context.Background(), filler) }()
			select {
			case <-filling:
			case err := <-filled:
				t.Fatalf("the filler was answered instead of held: %v", err)
			}

			if ok, retryable := push(ownedBy("owner")); ok || !retryable {
				t.Errorf("a push to a full owner: ok=%v retryable=%v, want a retryable refusal", ok, retryable)
			}
			if ok, _ := push(ownedBy("entry")); !ok {
				t.Error("a push that needs no hop was refused")
			}
			if delivered.spans() != 0 || local.spans() != 1 {
				t.Errorf("before the retry: delivered %d, kept %d, want 0 and 1", delivered.spans(), local.spans())
			}
			close(release)
			if err := testsupport.Receive(t, "the filler's answer", filled); err != nil {
				t.Fatalf("filler: %v", err)
			}
			if ok, _ := push(ownedBy("owner")); !ok || delivered.spans() != 1 {
				t.Errorf("the retry: ok=%v, delivered %d spans, want 1", ok, delivered.spans())
			}
		})
	}
}

type fixedTokens []string

func (f fixedTokens) Tokens() []string { return f }
func (f fixedTokens) Cached() []string { return f }

// appPusher pushes as an application SDK does, and classifies the answer as OTLP says
// an SDK must.
func appPusher(t *testing.T, protocol, addr string) func(body []byte) (ok, retryable bool) {
	if protocol == "http" {
		return func(body []byte) (bool, bool) {
			resp, err := http.Post("http://"+addr+"/v1/traces", "application/x-protobuf", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
				return false, true
			}
			return resp.StatusCode == http.StatusOK, false
		}
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return func(body []byte) (bool, bool) {
		req := ptraceotlp.NewExportRequest()
		if err := req.UnmarshalProto(body); err != nil {
			t.Fatal(err)
		}
		_, err := ptraceotlp.NewGRPCClient(conn).Export(t.Context(), req)
		return err == nil, otlpexport.RetryableStatus(status.Convert(err))
	}
}
