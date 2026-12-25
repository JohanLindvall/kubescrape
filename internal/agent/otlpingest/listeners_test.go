// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// http.Server.Shutdown never interrupts an active handler, and ReadTimeout
// allows 60 seconds of trickle, far past the grace. Close must follow, or the
// handler could ack a push after the process has flushed its buffers; a
// transport error makes the sender retry on the replacement pod.
//
// The handler is released only after Run returns, so Shutdown always times out
// and Close is what unblocks the client.
func TestHTTPCloseFollowsAnExpiredShutdownGrace(t *testing.T) {
	addr := testsupport.FreeAddr(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	})
	ready := make(chan struct{})
	records := &testsupport.LogRecords{Level: slog.LevelWarn}
	l := listeners{
		Name:          "test",
		Logger:        slog.New(records),
		HTTP:          newPushHTTPServer(addr, h),
		Ready:         func() { close(ready) },
		shutdownGrace: 50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- l.Run(ctx) }()
	select {
	case <-ready:
	case err := <-runDone:
		t.Fatalf("Run returned before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("listener never became ready")
	}

	reqErr := make(chan error, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/v1/traces")
		if err == nil {
			_ = resp.Body.Close()
		}
		reqErr <- err
	}()
	<-entered

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("a ctx-cancelled shutdown must return nil, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return: without the Close a stuck handler holds the shutdown for its full 60s ReadTimeout window")
	}
	select {
	case err := <-reqErr:
		if err == nil {
			t.Fatal("the straggling request got a clean response after the listener force-closed; its sender must see a transport error so its retry lands on the replacement pod")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the straggler's connection was not closed by the expired grace")
	}
	warns := records.Take()
	if len(warns) != 1 || !strings.Contains(warns[0].Message, "still had pushes in flight") {
		t.Errorf("an expired grace with a push in flight logged %v, want the pushes-in-flight warning", warns)
	}
}

// httpServerFor returns each receiver's HTTP server. They share listeners.Run,
// so shutdown behavior must hold for both.
func httpServerFor(name, addr string, log *slog.Logger) *http.Server {
	switch name {
	case "application":
		return NewServer(ServerConfig{HTTPAddr: addr, Logger: log}).httpServer()
	case "internal":
		return NewInternalReceiver(InternalConfig{
			HTTPAddr: addr, MaxRecvBytes: 1 << 20, Tokens: testTokens, Logger: log,
		}).httpServer()
	default:
		panic("unknown receiver " + name)
	}
}

// An unused connection stays in StateNew until its first request arrives.
// http.Server.Shutdown treats StateNew as busy for up to 5 seconds, so an idle
// sender connection must be closed when shutdown begins instead of consuming
// the whole grace and logging a warning about pushes that never existed.
func TestUnusedHTTPConnectionDoesNotDelayShutdown(t *testing.T) {
	for _, name := range []string{"application", "internal"} {
		t.Run(name, func(t *testing.T) {
			addr := testsupport.FreeAddr(t)
			const grace = time.Second
			records := &testsupport.LogRecords{Level: slog.LevelWarn}
			srv := httpServerFor(name, addr, slog.New(records))

			accepted := make(chan struct{}, 1)
			prev := srv.ConnState
			srv.ConnState = func(c net.Conn, state http.ConnState) {
				if prev != nil {
					prev(c, state)
				}
				if state == http.StateNew {
					select {
					case accepted <- struct{}{}:
					default:
					}
				}
			}

			ready := make(chan struct{})
			l := listeners{
				Name:          "test",
				Logger:        slog.New(records),
				HTTP:          srv,
				Ready:         func() { close(ready) },
				shutdownGrace: grace,
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			runDone := make(chan error, 1)
			go func() { runDone <- l.Run(ctx) }()
			select {
			case <-ready:
			case err := <-runDone:
				t.Fatalf("Run returned before ready: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("listener never became ready")
			}

			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			select {
			case <-accepted:
			case err := <-runDone:
				t.Fatalf("Run returned before the unused connection was accepted: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("the listener never accepted the unused connection")
			}

			start := time.Now()
			cancel()
			select {
			case err := <-runDone:
				if err != nil {
					t.Fatalf("a ctx-cancelled shutdown must return nil, got %v", err)
				}
				if took := time.Since(start); took >= grace/2 {
					t.Errorf("shutdown with an unused connection took %v, want it prompt (under %v)", took, grace/2)
				}
			case <-time.After(grace + 5*time.Second):
				t.Fatal("Run did not return: an unused connection held shutdown for the whole grace")
			}
			if logged := records.Take(); len(logged) != 0 {
				t.Errorf("shutdown with no pushes in flight logged %v", logged)
			}
		})
	}
}

// An active handler is already past StateNew and must keep the grace period:
// closing unused connections at shutdown must not interrupt a push in progress.
func TestHTTPPushInProgressGetsShutdownGrace(t *testing.T) {
	addr := testsupport.FreeAddr(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	})
	const grace = time.Second
	records := &testsupport.LogRecords{Level: slog.LevelWarn}
	ready := make(chan struct{})
	l := listeners{
		Name:          "test",
		Logger:        slog.New(records),
		HTTP:          newPushHTTPServer(addr, h),
		Ready:         func() { close(ready) },
		shutdownGrace: grace,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- l.Run(ctx) }()
	select {
	case <-ready:
	case err := <-runDone:
		t.Fatalf("Run returned before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("listener never became ready")
	}

	respc := make(chan *http.Response, 1)
	errc := make(chan error, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/traces", http.NoBody)
		if err != nil {
			errc <- err
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			errc <- err
			return
		}
		respc <- resp
	}()
	select {
	case <-entered:
	case err := <-errc:
		t.Fatalf("the push never reached its handler: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the push never reached its handler")
	}

	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("Run returned before the grace while a push was still running: %v", err)
	case <-time.After(grace / 4):
	}
	releaseOnce()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("a ctx-cancelled shutdown must return nil, got %v", err)
		}
	case <-time.After(grace + 5*time.Second):
		t.Fatal("Run did not return after the in-flight push finished")
	}
	select {
	case resp := <-respc:
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("the in-flight push got status %d, want 200", resp.StatusCode)
		}
	case err := <-errc:
		t.Fatalf("the in-flight push was interrupted during shutdown: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight push never returned")
	}
	if logged := records.Take(); len(logged) != 0 {
		t.Errorf("a push that finished within the grace logged %v", logged)
	}
}

type blockingLogsService struct {
	plogotlp.UnimplementedGRPCServer
	entered chan struct{}
	release chan struct{}
}

func (b *blockingLogsService) Export(ctx context.Context, _ plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	b.entered <- struct{}{}
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	return plogotlp.NewExportResponse(), nil
}

// Both listeners stop together: if GracefulStop ran to completion first, the
// HTTP listener would keep acking pushes that the final flushes no longer
// cover. An RPC that outlives the grace is force-stopped, so Run returns on
// the grace.
func TestListenersStopBothDoorsTogetherUnderOneGrace(t *testing.T) {
	grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
	svc := &blockingLogsService{entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(svc.release)
	gs := grpc.NewServer()
	plogotlp.RegisterGRPCServer(gs, svc)
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	const grace = time.Second
	ready := make(chan struct{})
	l := listeners{
		Name:          "test",
		GRPC:          gs,
		GRPCAddr:      grpcAddr,
		HTTP:          newPushHTTPServer(httpAddr, ok),
		Ready:         func() { close(ready) },
		shutdownGrace: grace,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- l.Run(ctx) }()
	select {
	case <-ready:
	case err := <-runDone:
		t.Fatalf("Run returned before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("listeners never became ready")
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	pushErr := make(chan error, 1)
	go func() {
		ld := plog.NewLogs()
		ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		_, err := plogotlp.NewGRPCClient(conn).Export(context.Background(), plogotlp.NewExportRequestFromLogs(ld))
		pushErr <- err
	}()
	<-svc.entered // a gRPC push is now parked in its forward

	start := time.Now()
	cancel()
	time.Sleep(grace / 4) // well inside the grace, with the gRPC push still running
	client := &http.Client{Timeout: 2 * time.Second}
	if resp, err := client.Post("http://"+httpAddr+"/v1/logs", "application/x-protobuf", http.NoBody); err == nil {
		_ = resp.Body.Close()
		t.Errorf("the HTTP listener accepted a push %v into the shutdown (status %d) because a gRPC RPC was "+
			"still draining; both doors must close when the shutdown begins", time.Since(start), resp.StatusCode)
	}

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("a ctx-cancelled shutdown must return nil, got %v", err)
		}
		if took := time.Since(start); took > grace+2*time.Second {
			t.Errorf("Run took %v to return, past the %v grace", took, grace)
		}
	case <-time.After(grace + 5*time.Second):
		t.Fatal("Run did not return: a gRPC RPC outliving the grace held the shutdown open")
	}
	select {
	case err := <-pushErr:
		if err == nil {
			t.Error("the gRPC push force-stopped by the expired grace was answered OK; its sender must see a " +
				"transport error so its retry lands on the replacement pod")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the force-stopped gRPC push never returned to its sender")
	}
}
