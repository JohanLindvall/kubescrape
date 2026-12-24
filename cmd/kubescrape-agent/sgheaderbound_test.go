// SPDX-License-Identifier: MIT

package main

// The internal receiver builds its own grpc.Server and must bound the header
// block itself. Authentication does not help: grpc-go decodes the whole block
// before the tap can read the token.

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestServiceGraphInternalReceiverBoundsTheHeaderBlock(t *testing.T) {
	var consumed int
	rcv := &sgReceiver{
		grpcAddr: testsupport.FreeAddr(t),
		tokens:   func() []string { return []string{"s3cr3t"} },
		cached:   func() []string { return []string{"s3cr3t"} },
		consume:  func(_ context.Context, td ptrace.Traces) error { consumed += td.SpanCount(); return nil },
		log:      slog.New(slog.DiscardHandler),
	}
	ready := make(chan struct{})
	rcv.ready = sync.OnceFunc(func() { close(ready) })
	ctx := t.Context()
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(ctx) }()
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
	client := ptraceotlp.NewGRPCClient(conn)

	td := ptrace.NewTraces()
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("ok")
	authed := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer s3cr3t")

	// An ordinary push first, so the client has seen the server's SETTINGS frame,
	// which carries the bound.
	rpcCtx, rpcCancel := context.WithTimeout(authed, 10*time.Second)
	defer rpcCancel()
	if _, err := client.Export(rpcCtx, ptraceotlp.NewExportRequestFromTraces(td)); err != nil {
		t.Fatalf("ordinary push: %v", err)
	}
	if consumed != 1 {
		t.Fatalf("consumed %d spans, want 1", consumed)
	}

	// From an authenticated peer, since the token cannot have been checked yet.
	big := metadata.AppendToOutgoingContext(authed, "x-junk", strings.Repeat("a", 256<<10))
	bigCtx, bigCancel := context.WithTimeout(big, 10*time.Second)
	defer bigCancel()
	if _, err := client.Export(bigCtx, ptraceotlp.NewExportRequestFromTraces(td)); err == nil {
		t.Fatal("a 256 KiB header block was accepted: grpc-go decodes the block before the auth tap runs, so the credential bounds nothing here")
	}
	if consumed != 1 {
		t.Fatalf("the refused push still reached consume: %d spans", consumed)
	}
}
