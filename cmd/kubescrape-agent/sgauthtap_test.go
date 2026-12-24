// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// The auth tap runs on grpc-go's frame-read goroutine with the transport's mutex
// held, so blocking on the token mount would freeze every stream on the
// connection. The mount is a FIFO with no writer, where open(2) hangs, and the
// clock is stepped so that a refresh is due.
func TestServiceGraphAuthTapNeverReadsTheTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	now := time.Now()
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	log := slog.New(slog.DiscardHandler)
	tok, err := bearer.NewRotating(path, log, bearer.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	// Only after the initial, fatal read.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skipf("mkfifo unsupported here: %v", err)
	}
	// Release a reader parked in open(2).
	t.Cleanup(func() {
		if f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = f.Close()
		}
	})
	mu.Lock()
	now = now.Add(10 * time.Second) // past bearer.DefaultRefreshInterval
	mu.Unlock()

	rcv := &sgReceiver{tokens: tok.Tokens, cached: tok.Cached, log: log}
	type verdict struct {
		ctx context.Context
		err error
	}
	done := make(chan verdict, 1)
	go func() {
		info := &tap.Info{Header: metadata.Pairs("authorization", "Bearer s3cr3t")}
		ctx, err := rcv.authTap(context.Background(), info)
		done <- verdict{ctx, err}
	}()
	select {
	case v := <-done:
		if v.err != nil || v.ctx == nil {
			t.Fatalf("authTap refused the current token while the mount was wedged: ctx=%v err=%v", v.ctx, v.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("authTap blocked on the token file: the gRPC tap must answer from the cached accept set and never read the mount on the transport's goroutine")
	}

	// Returning in time is not enough: Tokens parks its read on another goroutine
	// after a grace the tap must not pay. Opening the write end without blocking
	// succeeds only if such a read has started. Polled, as it runs on its own
	// goroutine.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = f.Close()
			t.Fatal("authTap started a read of the token file: the tap must read the cached set (Rotating.Cached) and leave the refresh to Rotating.Run")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// authUnary would refuse these too, but only once the message is in memory.
func TestServiceGraphAuthTapRefusesBadCredentials(t *testing.T) {
	rcv := &sgReceiver{cached: func() []string { return []string{"s3cr3t"} }, log: slog.New(slog.DiscardHandler)}
	for name, info := range map[string]*tap.Info{
		"no info":     nil,
		"no token":    {},
		"wrong token": {Header: metadata.Pairs("authorization", "Bearer wrong")},
	} {
		before := obs.ServiceGraphUnauthorized.Value()
		if _, err := rcv.authTap(context.Background(), info); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: authTap = %v, want Unauthenticated", name, err)
		}
		if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
			t.Errorf("%s: counted %v refusals, want 1", name, d)
		}
	}
}

// A token can leave the accept set between the tap and the interceptor. The tap
// passed such a push, so only the interceptor counts it.
func TestServiceGraphPushRefusedAfterTheTapIsCountedOnce(t *testing.T) {
	ready := make(chan struct{})
	rcv := &sgReceiver{
		grpcAddr: testsupport.FreeAddr(t),
		cached:   func() []string { return []string{"s3cr3t"} },
		tokens:   func() []string { return []string{"rotated"} },
		consume:  func(context.Context, ptrace.Traces) error { return nil },
		ready:    sync.OnceFunc(func() { close(ready) }),
		log:      slog.New(slog.DiscardHandler),
	}
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(t.Context()) }()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver never became ready")
	}
	conn, err := grpc.NewClient(rcv.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	before := obs.ServiceGraphUnauthorized.Value()
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer s3cr3t"), 10*time.Second)
	defer cancel()
	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(oneClientSpan()))
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("Export = %v, want Unauthenticated", err)
	}
	if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
		t.Errorf("counted %v refusals, want 1", d)
	}
}
