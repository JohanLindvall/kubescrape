// SPDX-License-Identifier: MIT

package otlpingest

// The guards every OTLP listener needs, held against both receivers.

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

type pushReceiver interface {
	Run(context.Context) error
	grpcServer() *grpc.Server
	httpServer() *http.Server
}

type guardedReceiver struct {
	name             string
	grpcCap, httpCap int
	streams          int
	build            func(grpcAddr, httpAddr string, consume func(context.Context, ptrace.Traces) error, ready func()) pushReceiver
}

type tracesFunc func(context.Context, ptrace.Traces) error

func (f tracesFunc) ExportTraces(ctx context.Context, td ptrace.Traces) error { return f(ctx, td) }

func guardedReceivers() []guardedReceiver {
	const recv = 1 << 20 // below grpc-go's own 4 MiB default, which must not stand in for it
	log := slog.New(slog.DiscardHandler)
	return []guardedReceiver{
		{"application", recv, maxIngestBody, 4, func(g, h string, consume func(context.Context, ptrace.Traces) error, ready func()) pushReceiver {
			return NewServer(ServerConfig{
				GRPCAddr: g, HTTPAddr: h, MaxRecvBytes: recv, MaxInFlight: 4,
				Enricher: newEnricher(newMeta(), MetricsAuto),
				Traces:   tracesFunc(consume), Ready: ready, Logger: log,
			})
		}},
		{"internal hop", recv, recv, 64, func(g, h string, consume func(context.Context, ptrace.Traces) error, ready func()) pushReceiver {
			return NewInternalReceiver(InternalConfig{
				GRPCAddr: g, HTTPAddr: h, MaxRecvBytes: recv, Tokens: testTokens,
				Consume: consume, Ready: ready, Logger: log,
			})
		}},
	}
}

const traceExportMethod = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"

// deepTracesRequest nests a span attribute's value.
func deepTracesRequest(levels int) []byte {
	kv := protoField(protoField(nil, 1, []byte("deep")), 2, nestedAnyValue(levels, anyValueEmptyString))
	span := protoField(nil, 9, kv) // Span{attributes}
	ss := protoField(nil, 2, span) // ScopeSpans{spans}
	rs := protoField(nil, 2, ss)   // ResourceSpans{scope_spans}
	return protoField(nil, 1, rs)  // ExportTraceServiceRequest{resource_spans}
}

// oversizedTracesRequest is a legal request of more than size bytes.
func oversizedTracesRequest(t *testing.T, size int) []byte {
	td := oneTrace()
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).SetName(strings.Repeat("n", size))
	return marshalTraces(t, td)
}

func marshalTraces(t *testing.T, td ptrace.Traces) []byte {
	t.Helper()
	b, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Every payload here is one the receiver would accept with the guard missing, sent
// with a valid credential.
func TestEveryReceiverGuardsItsListeners(t *testing.T) {
	const (
		honestHeader = 16 << 10
		// Above the bound, below net/http's 1 MiB and grpc-go's 16 MiB defaults.
		hugeHeader = 256 << 10
	)
	guards := []struct {
		name     string
		header   int
		payload  func(t *testing.T, limit int) []byte
		wantGRPC codes.Code
		wantHTTP int
	}{
		{"nesting", 0, func(t *testing.T, _ int) []byte {
			// One level past the guard and inside pdata's own limit, which would
			// otherwise refuse it instead.
			b := deepTracesRequest(48)
			if err := ptraceotlp.NewExportRequest().UnmarshalProto(b); err != nil {
				t.Fatalf("pdata itself refuses the fixture: %v", err)
			}
			return b
		}, codes.Internal, http.StatusBadRequest},
		{"header bound", hugeHeader, func(t *testing.T, _ int) []byte { return marshalTraces(t, oneTrace()) },
			codes.Internal, http.StatusRequestHeaderFieldsTooLarge},
		{"payload cap", 0, oversizedTracesRequest, codes.ResourceExhausted, http.StatusRequestEntityTooLarge},
	}
	for _, r := range guardedReceivers() {
		grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
		var consumed atomic.Int64
		ready := make(chan struct{})
		runUntilCleanup(t, r.build(grpcAddr, httpAddr, func(context.Context, ptrace.Traces) error {
			consumed.Add(1)
			return nil
		}, func() { close(ready) }).Run, ready)

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		pushGRPC := func(t *testing.T, body []byte, header int) int {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer s3cr3t", "x-junk", strings.Repeat("a", header))
			return int(status.Code(conn.Invoke(ctx, traceExportMethod, &rawProto{b: body}, &rawProto{})))
		}
		pushHTTP := func(t *testing.T, body []byte, header int) int {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+httpAddr+"/v1/traces", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header.Set("Authorization", "Bearer s3cr3t")
			req.Header.Set("X-Junk", strings.Repeat("a", header))
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			return resp.StatusCode
		}

		for _, g := range guards {
			for _, tr := range []struct {
				name     string
				push     func(t *testing.T, body []byte, header int) int
				limit    int
				ok, want int
			}{
				{"gRPC", pushGRPC, r.grpcCap, int(codes.OK), int(g.wantGRPC)},
				{"HTTP", pushHTTP, r.httpCap, http.StatusOK, g.wantHTTP},
			} {
				t.Run(r.name+"/"+tr.name+"/"+g.name, func(t *testing.T) {
					ordinary := marshalTraces(t, oneTrace())
					before := consumed.Load()
					// Also lets the gRPC client see the server's SETTINGS frame, which
					// carries the header bound.
					if got := tr.push(t, ordinary, honestHeader); got != tr.ok {
						t.Fatalf("ordinary push = %d, want %d", got, tr.ok)
					}
					if got := tr.push(t, g.payload(t, tr.limit), g.header); got != tr.want {
						t.Errorf("guarded push = %d, want %d", got, tr.want)
					}
					if got := tr.push(t, ordinary, honestHeader); got != tr.ok {
						t.Errorf("ordinary push after the refusal = %d, want %d", got, tr.ok)
					}
					if got := consumed.Load() - before; got != 2 {
						t.Errorf("%d payloads were consumed, want the 2 ordinary ones", got)
					}
				})
			}
		}
	}
}

// closeNotifyConn reports when the server closes its end.
type closeNotifyConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *closeNotifyConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil {
		c.closed.Store(true)
	}
	return n, err
}

// The limits on one connection need time to pass, or many pushes to park, so they
// run in a bubble over an in-memory listener.
func TestEveryReceiverBoundsAConnection(t *testing.T) {
	const idleLimit = 120 * time.Second
	for _, r := range guardedReceivers() {
		dial := func(t *testing.T, srv *grpc.Server) (*grpc.ClientConn, *closeNotifyConn) {
			lis := bufconn.Listen(1 << 20)
			go func() { _ = srv.Serve(lis) }()
			raw := &closeNotifyConn{}
			dialed := false
			conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					if dialed {
						return nil, io.EOF
					}
					dialed = true
					c, err := lis.DialContext(ctx)
					raw.Conn = c
					return raw, err
				}))
			if err != nil {
				t.Fatal(err)
			}
			return conn, raw
		}
		push := func(conn *grpc.ClientConn) error {
			ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer s3cr3t")
			_, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(oneTrace()))
			return err
		}

		t.Run(r.name+"/gRPC/idle connection", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := r.build("", "", func(context.Context, ptrace.Traces) error { return nil }, nil).grpcServer()
				conn, raw := dial(t, srv)
				defer srv.Stop()
				defer func() { _ = conn.Close() }()
				if err := push(conn); err != nil {
					t.Fatal(err)
				}
				time.Sleep(idleLimit - time.Second)
				synctest.Wait()
				if raw.closed.Load() {
					t.Fatal("the connection was closed before the idle limit")
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if !raw.closed.Load() {
					t.Error("an idle connection outlived the limit: grpc-go's default keeps it forever")
				}
			})
		})

		t.Run(r.name+"/HTTP/idle connection", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := r.build("", "", func(context.Context, ptrace.Traces) error { return nil }, nil).httpServer()
				lis := bufconn.Listen(1 << 20)
				go func() { _ = srv.Serve(lis) }()
				defer func() { _ = srv.Close() }()
				c, err := lis.Dial()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = c.Close() }()
				var closed atomic.Bool
				go func() { _, _ = io.Copy(io.Discard, c); closed.Store(true) }()
				if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
					t.Fatal(err)
				}
				time.Sleep(idleLimit - time.Second)
				synctest.Wait()
				if closed.Load() {
					t.Fatal("the connection was closed before the idle limit")
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if !closed.Load() {
					t.Error("an idle connection outlived the limit: net/http would keep it for ReadTimeout or forever")
				}
			})
		})

		// One push past the limit waits at the client: neither handled nor refused.
		t.Run(r.name+"/gRPC/streams", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var entered, answered, failed atomic.Int64
				release := make(chan struct{})
				srv := r.build("", "", func(context.Context, ptrace.Traces) error {
					entered.Add(1)
					<-release
					return nil
				}, nil).grpcServer()
				conn, _ := dial(t, srv)
				defer srv.Stop()
				defer func() { _ = conn.Close() }()
				start := func() {
					go func() {
						if push(conn) != nil {
							failed.Add(1)
						}
						answered.Add(1)
					}()
				}
				// The first alone, so the client has the server's SETTINGS frame.
				start()
				synctest.Wait()
				for range r.streams {
					start()
				}
				synctest.Wait()
				if e, a := entered.Load(), answered.Load(); e != int64(r.streams) || a != 0 {
					t.Errorf("%d pushes entered and %d were answered, want %d and 0", e, a, r.streams)
				}
				close(release)
				synctest.Wait()
				if a, f := answered.Load(), failed.Load(); a != int64(r.streams)+1 || f != 0 {
					t.Errorf("%d pushes were answered and %d failed, want %d and 0", a, f, r.streams+1)
				}
			})
		})
	}
}
