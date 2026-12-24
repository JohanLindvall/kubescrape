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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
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
		if _, err := rcv.authTap(context.Background(), info); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: authTap = %v, want Unauthenticated", name, err)
		}
	}
}
