// SPDX-License-Identifier: MIT

package main

// pdata's decoder recurses per nesting level before any interceptor runs, so the
// codec must refuse deep messages. The internal receiver builds its own
// grpc.Server, so it has to wire that guard itself.

import (
	"context"
	"encoding/binary"
	"log/slog"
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

// rawTraceProto passes pre-built bytes through pdata's codec unchanged, so a
// payload no encoder would produce can be sent.
type rawTraceProto struct{ b []byte }

func (r *rawTraceProto) SizeProto() int              { return len(r.b) }
func (r *rawTraceProto) MarshalProto(dst []byte) int { return copy(dst, r.b) }
func (r *rawTraceProto) UnmarshalProto(b []byte) error {
	r.b = append([]byte(nil), b...)
	return nil
}

func protoField(dst []byte, field int, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(field)<<3|2)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

// nestedAnyValue builds AnyValue{array_value: {values: [AnyValue{...}]}} to the
// requested depth.
func nestedAnyValue(levels int) []byte {
	v := []byte{1<<3 | 2, 0} // AnyValue{string_value: ""}
	for range levels {
		v = protoField(nil, 5, protoField(nil, 1, v)) // AnyValue{array_value{values}}
	}
	return v
}

// deepTraceRequest wraps a nested attribute value in a legal
// ExportTraceServiceRequest.
func deepTraceRequest(levels int) []byte {
	kv := protoField(protoField(nil, 1, []byte("deep")), 2, nestedAnyValue(levels))
	span := protoField(nil, 9, kv) // Span{attributes}
	ss := protoField(nil, 2, span) // ScopeSpans{spans}
	rs := protoField(nil, 2, ss)   // ResourceSpans{scope_spans}
	return protoField(nil, 1, rs)  // ExportTraceServiceRequest{resource_spans}
}

func TestServiceGraphInternalReceiverRefusesADeeplyNestedPush(t *testing.T) {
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

	// Authenticated, so the payload reaches the decoder.
	rpcCtx, rpcCancel := context.WithTimeout(
		metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer s3cr3t"), 10*time.Second)
	defer rpcCancel()

	// One level past the guard and still inside pdata's own limit; deeper would be
	// refused even with the guard unwired.
	deep := &rawTraceProto{b: deepTraceRequest(48)}
	if err := ptraceotlp.NewExportRequest().UnmarshalProto(deep.b); err != nil {
		t.Fatalf("pdata itself refuses the fixture (%v), so its refusal below would not prove the guard is wired", err)
	}
	err = conn.Invoke(rpcCtx, "/opentelemetry.proto.collector.trace.v1.TraceService/Export", deep, &rawTraceProto{})
	if err == nil {
		t.Fatal("a payload past the nesting bound was decoded on the internal hop: the guard is not wired into its codec")
	}

	td := ptrace.NewTraces()
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("ok")
	if _, err := ptraceotlp.NewGRPCClient(conn).Export(rpcCtx, ptraceotlp.NewExportRequestFromTraces(td)); err != nil {
		t.Fatalf("ordinary push through the guarded codec: %v", err)
	}
	if consumed != 1 {
		t.Fatalf("consumed %d spans, want 1", consumed)
	}
}
