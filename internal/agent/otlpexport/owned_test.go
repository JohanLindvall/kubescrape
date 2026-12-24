// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// traceSender is a fakeSender that also takes traces and can be set down: a
// spooled payload is accepted while it is, a passed-through one is not.
type traceSender struct {
	fakeSender
	mu       sync.Mutex
	down     bool
	spanName []string
}

func (f *traceSender) ExportTraces(_ context.Context, td ptrace.Traces) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return errors.New("collector is down")
	}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				f.spanName = append(f.spanName, spans.At(k).Name())
			}
		}
	}
	return nil
}

func (f *traceSender) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

func (f *traceSender) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.spanName...)
}

func tracesWith(name string) ptrace.Traces {
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetName(name)
	return td
}

func openTraceBuffered(t *testing.T, dir string, send *traceSender) (*Buffered, *Buffer) {
	t.Helper()
	tb, err := OpenBuffer(dir+"/traces", 0)
	if err != nil {
		t.Fatal(err)
	}
	return NewBuffered(send, nil, nil, tb, 10*time.Millisecond, nil), tb
}

// An owned payload is a tail-sampling decision whose senders were already
// acked, so it is spooled: accepted while the collector is down and delivered
// later.
func TestOwnedTracesAreSpooled(t *testing.T) {
	send := &traceSender{}
	send.setDown(true)
	b, tb := openTraceBuffered(t, t.TempDir(), send)
	defer func() { _ = tb.Close() }()

	if err := b.ExportTraces(Own(context.Background()), tracesWith("checkout")); err != nil {
		t.Fatalf("an owned traces payload must be accepted by the spool while the collector is down: %v", err)
	}
	if got := send.got(); len(got) != 0 {
		t.Fatalf("the payload reached the collector while it was down: %v", got)
	}
	if tb.stats().BacklogBytes == 0 {
		t.Fatal("nothing was written to the traces spool")
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the spool Close deferred above; t.Context() alone ends after them
	go b.Run(ctx)
	send.setDown(false)
	testsupport.WaitFor(t, "the spooled trace to be delivered", func() bool { return len(send.got()) == 1 })
}

// A forwarded trace is passed through, so a failed send reaches the pushing
// application, whose SDK retries. Spooling it would ack away the only other
// copy.
func TestForwardedTracesArePassedThrough(t *testing.T) {
	send := &traceSender{}
	send.setDown(true)
	b, tb := openTraceBuffered(t, t.TempDir(), send)
	defer func() { _ = tb.Close() }()

	if err := b.ExportTraces(context.Background(), tracesWith("checkout")); err == nil {
		t.Fatal("an unmarked traces payload must fail the push when the collector is down, not be spooled")
	}
	if tb.stats().BacklogBytes != 0 {
		t.Fatal("an unmarked traces payload was written to the spool; the sender is acked for data that has not shipped")
	}

	send.setDown(false)
	if err := b.ExportTraces(context.Background(), tracesWith("retried")); err != nil {
		t.Fatal(err)
	}
	if got := send.got(); len(got) != 1 || got[0] != "retried" {
		t.Fatalf("pass-through delivery: got %v", got)
	}
}

// An owned trace survives a restart of the process.
func TestOwnedTracesSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	send := &traceSender{}
	send.setDown(true)
	b, tb := openTraceBuffered(t, dir, send)
	if err := b.ExportTraces(Own(context.Background()), tracesWith("checkout")); err != nil {
		t.Fatal(err)
	}
	if err := tb.Close(); err != nil {
		t.Fatal(err)
	}

	send2 := &traceSender{}
	b2, tb2 := openTraceBuffered(t, dir, send2)
	defer func() { _ = tb2.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the spool Close deferred above; t.Context() alone ends after them
	go b2.Run(ctx)
	testsupport.WaitFor(t, "the trace spooled by the previous process to be delivered", func() bool { return len(send2.got()) == 1 })
	if got := send2.got(); got[0] != "checkout" {
		t.Fatalf("redelivered the wrong span: %v", got)
	}
}

// The marker asks for durability where it is available and does not require it:
// a tier without -buffer-dir must keep working.
func TestOwnedTracesPassThroughWithoutASpool(t *testing.T) {
	send := &traceSender{}
	b := NewBuffered(send, nil, nil, nil, 10*time.Millisecond, nil)
	if err := b.ExportTraces(Own(context.Background()), tracesWith("checkout")); err != nil {
		t.Fatal(err)
	}
	if got := send.got(); len(got) != 1 {
		t.Fatalf("owned payload with no spool must be sent directly: %v", got)
	}
}

func TestOwnedMarker(t *testing.T) {
	ctx := context.Background()
	if Owned(ctx) {
		t.Fatal("a bare context must not be owned")
	}
	o := Own(ctx)
	if !Owned(o) {
		t.Fatal("Own did not mark the context")
	}
	if Own(o) != o {
		t.Fatal("Own must be idempotent (a second call allocated another context)")
	}
}
