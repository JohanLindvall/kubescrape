// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/JohanLindvall/diskqueue"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// A deliberate Close must not be recovered from. A producer that outlives the
// bounded shutdown join gets the same ErrClosed as from a dead handle;
// reopening then would leak a flock and a preallocated segment that nothing
// closes.
func TestCloseIsNotRecoveredFrom(t *testing.T) {
	buf, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("OpenBuffer: %v", err)
	}
	if err := buf.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed, _ := buf.handles()

	if err := buf.add([]byte("a straggler")); !errors.Is(err, diskqueue.ErrClosed) {
		t.Fatalf("add after Close = %v, want ErrClosed", err)
	}
	if q, _ := buf.handles(); q != closed {
		_ = q.Close() // do not leave the leaked queue's flock behind
		t.Fatal("an enqueue after Close reopened the queue: the new one is never closed, and the enqueue failed anyway")
	}
}

// A read on a handle this process retired (a recover swap or Close) is
// expected. Counting it would hide real disk failures in the same metric.
func TestReadOnARetiredHandleIsNotCountedAsAReadFailure(t *testing.T) {
	buf, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("OpenBuffer: %v", err)
	}
	s := &sink[plog.Logs]{buf: buf, kind: "logs", log: quietLogger()}
	if err := buf.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	before := obs.BufferReadErrors.WithLabelValues("logs", "false").Value()
	s.drainUntilEmpty(context.Background()) // reserves on the retired handle
	if got := obs.BufferReadErrors.WithLabelValues("logs", "false").Value() - before; got != 0 {
		t.Fatalf("a read on a handle we retired counted %v disk-buffer read failures, want 0", got)
	}
}

// The wait between attempts is cancellable: at SIGTERM every draining sink is
// in one, and sitting it out would spend the shutdown budget.
func TestTrySendAbandonsItsBackoffWhenCancelled(t *testing.T) {
	s := &sink[plog.Logs]{
		kind:    "logs",
		log:     quietLogger(),
		backoff: time.Hour, // a wait no test may sit out
		send:    func(context.Context, plog.Logs) error { return context.DeadlineExceeded },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan sendResult, 1)
	ld := plog.NewLogs()
	// alive=false, so the cheap-lap early return does not skip the wait under
	// test.
	go func() { done <- s.trySend(ctx, func(c context.Context) error { return s.send(c, ld) }, false) }()
	cancel()

	select {
	case got := <-done:
		if got != sendCancelled {
			t.Fatalf("trySend = %v, want sendCancelled", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("trySend sat out its backoff after the context was cancelled")
	}
}
