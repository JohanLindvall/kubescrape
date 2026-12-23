// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

// blockingHandler models a node whose log collector has stopped reading: the
// write to stderr does not return until released.
type blockingHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *blockingHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *blockingHandler) WithGroup(string) slog.Handler            { return h }

func (h *blockingHandler) Handle(context.Context, slog.Record) error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}

// b.mu is taken by every enqueue, drain iteration and buffer-stats read, so
// reporting a failed reopen while holding it would let one slow log consumer
// stall every producer on the node.
func TestRecoverDoesNotLogUnderTheBufferLock(t *testing.T) {
	dir := t.TempDir()
	buf, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	h := &blockingHandler{entered: make(chan struct{}, 1), release: make(chan struct{})}
	buf.kind, buf.log = "logs", slog.New(h)

	// Make the reopen fail: the queue's directory becomes a regular file.
	q, _ := buf.handles()
	if err := os.RemoveAll(dir + "/logs"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/logs", []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { defer close(done); buf.recover(q) }()

	select {
	case <-h.entered:
	case <-time.After(10 * time.Second):
		close(h.release)
		t.Fatal("the failed reopen was never reported")
	}

	// The handler is now blocked mid-write; a reader of b.mu must still get
	// through.
	got := make(chan struct{})
	go func() { defer close(got); buf.stats() }()
	select {
	case <-got:
	case <-time.After(5 * time.Second):
		close(h.release)
		<-done
		t.Fatal("stats() blocked behind a log write: recover is emitting under b.mu, " +
			"so one slow log consumer stalls every enqueue and every drain on this buffer")
	}

	close(h.release)
	<-done
	_ = buf.Close()
}
