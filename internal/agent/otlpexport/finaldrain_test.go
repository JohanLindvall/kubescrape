// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// Run returns when its context is cancelled, so exports made during shutdown
// (last flushes, final log-metrics and self-metrics) only reach the spool.
// FinalDrain ships them; otherwise they wait for the pod's next start on this
// node, or are lost if there is none.
func TestFinalDrainShipsPostShutdownExports(t *testing.T) {
	send := &fakeSender{}
	b, ls, ms := openBuffer(t, t.TempDir(), send, 0)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()

	if err := b.ExportMetrics(context.Background(), metricsWith("live")); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "the pre-shutdown export", func() bool { return len(send.gotMetrics()) == 1 })

	cancel()
	<-done

	// Exports made after that reach only the spool.
	for _, name := range []string{"final_log_metrics", "final_self_metrics"} {
		if err := b.ExportMetrics(context.Background(), metricsWith(name)); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(send.gotMetrics()); got != 1 {
		t.Fatalf("delivered %d payloads before the final drain, want 1 (Run must already be stopped)", got)
	}

	dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dcancel()
	if err := b.FinalDrain(dctx); err != nil {
		t.Errorf("FinalDrain = %v after emptying the spool", err)
	}

	if got := len(send.gotMetrics()); got != 3 {
		t.Fatalf("delivered %d payloads after FinalDrain, want 3: the shutdown-time exports were left in the spool", got)
	}
}

// FinalDrain must return even when the collector is down, so a dead endpoint
// cannot outlive the pod's termination grace.
func TestFinalDrainIsBounded(t *testing.T) {
	send := &fakeSender{failNext: 1 << 30} // log sends never succeed
	b, ls, ms := openBuffer(t, t.TempDir(), send, 0)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()

	if err := b.ExportLogs(context.Background(), logsWith("stuck")); err != nil {
		t.Fatal(err)
	}

	dctx, dcancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer dcancel()
	start := time.Now()
	_ = b.FinalDrain(dctx)
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("FinalDrain took %v against a dead collector; it must stay bounded by its context", el)
	}
}

// What a final drain leaves behind waits for the next start on this node, or is lost with
// the node, so it must be reported. An empty spool has nothing to report, however little
// time there was.
func TestFinalDrainReportsWhatItLeaves(t *testing.T) {
	for _, tc := range []struct {
		name    string
		batches int
		budget  time.Duration
		running bool // a Run that does not stop owns the spool
		want    string
	}{
		{"collector never answers", 3, time.Second, false, "logs: 3 batches"},
		{"no time left", 2, 0, false, "logs: 2 batches"},
		{"background drain does not stop", 1, drainSendGrace / 2, true, "logs: 1 batches"},
		{"empty", 0, time.Second, false, ""},
		{"empty and no time left", 0, 0, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				send := &hangingSender{entered: make(chan struct{}, 10)}
				b, closeSpool := logSpool(t, send)
				defer closeSpool()
				for range tc.batches {
					if err := b.ExportLogs(t.Context(), logsWith("left")); err != nil {
						t.Fatal(err)
					}
				}
				if tc.running {
					ctx, cancel := context.WithCancel(t.Context())
					done := make(chan struct{})
					go func() { b.Run(ctx); close(done) }()
					<-send.entered
					cancel()
					defer func() { <-done }()
				}
				ctx, cancel := context.WithTimeout(t.Context(), tc.budget)
				defer cancel()
				err := b.FinalDrain(ctx)
				if tc.want == "" {
					if err != nil {
						t.Errorf("FinalDrain = %v with nothing in the spool", err)
					}
				} else if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("FinalDrain = %v, want an error with %q", err, tc.want)
				}
			})
		})
	}
}

// gateSender blocks its first log export until released, holding a drain
// mid-cycle.
type gateSender struct {
	fakeSender
	n       atomic.Int32
	entered chan struct{} // closed when that first send starts
	release chan struct{} // closed to let it finish
}

func (g *gateSender) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if g.n.Add(1) == 1 {
		close(g.entered)
		<-g.release
	}
	return g.fakeSender.ExportLogs(ctx, ld)
}

// The agent joins Run on a bounded budget, so FinalDrain can start while Run is
// still inside a send. The two share the queue reader and the sink's
// cur/delivered/stuck state; without the drain token -race reports it here.
func TestFinalDrainOverlapsRunSafely(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		send := &gateSender{entered: make(chan struct{}), release: make(chan struct{})}
		dir := t.TempDir()
		ls, err := OpenBuffer(dir+"/logs", 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ls.Close() }()
		ms, err := OpenBuffer(dir+"/metrics", 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ms.Close() }()
		b := NewBuffered(send, ls, ms, nil, 10*time.Millisecond, nil)

		want := []string{"first", "second", "third"}
		for _, name := range want {
			if err := b.ExportLogs(context.Background(), logsWith(name)); err != nil {
				t.Fatal(err)
			}
		}

		runCtx, runCancel := context.WithCancel(context.Background())
		runDone := make(chan struct{})
		go func() { b.Run(runCtx); close(runDone) }()

		<-send.entered // Run is inside a send: mid-cycle, holding a reservation

		// SIGTERM: Run is still in the blocked send, the state a bounded join
		// leaves behind.
		runCancel()

		drainDone := make(chan struct{})
		dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dcancel()
		go func() { _ = b.FinalDrain(dctx); close(drainDone) }()

		// Lets an unserialised FinalDrain run its own cycle. Not synctest.Wait, which would
		// order the two for the race detector.
		time.Sleep(time.Second)
		close(send.release)

		<-runDone
		<-drainDone

		got := send.gotLogs()
		if len(got) != len(want) {
			t.Fatalf("delivered %v, want each of %v exactly once", got, want)
		}
		seen := map[string]bool{}
		for _, g := range got {
			seen[g] = true
		}
		for _, w := range want {
			if !seen[w] {
				t.Errorf("batch %q was never delivered", w)
			}
		}
	})
}

// slowSender takes half of drainSendGrace to accept a log export, and counts one whose
// context ended first as aborted.
type slowSender struct {
	fakeSender
	entered chan struct{}
	aborted atomic.Int32
}

func (s *slowSender) ExportLogs(ctx context.Context, ld plog.Logs) error {
	s.entered <- struct{}{}
	select {
	case <-ctx.Done():
		s.aborted.Add(1)
		return ctx.Err()
	case <-time.After(drainSendGrace / 2):
		return s.fakeSender.ExportLogs(ctx, ld)
	}
}

// The collector may have accepted a send that is aborted, and the final drain sends it
// again. So a cancelled Run lets the send in flight end, but not for long.
func TestCancelledRunFinishesTheSendInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		send := &slowSender{entered: make(chan struct{}, 1)}
		b, closeSpool := logSpool(t, send)
		defer closeSpool()
		if err := b.ExportLogs(t.Context(), logsWith("in flight")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { b.Run(ctx); close(done) }()
		<-send.entered
		cancel()
		<-done
		if err := b.FinalDrain(t.Context()); err != nil {
			t.Error(err)
		}
		if got := send.gotLogs(); len(got) != 1 || send.aborted.Load() != 0 {
			t.Errorf("delivered %v with %d aborted sends, want the batch once and no aborted send", got, send.aborted.Load())
		}
	})
}

func TestCancelledRunAbortsASendThatDoesNotEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		send := &hangingSender{entered: make(chan struct{}, 1)}
		b, closeSpool := logSpool(t, send)
		defer closeSpool()
		if err := b.ExportLogs(t.Context(), logsWith("stuck")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { b.Run(ctx); close(done) }()
		<-send.entered
		start := time.Now()
		cancel()
		<-done
		if took := time.Since(start); took != drainSendGrace {
			t.Errorf("Run returned %v after it was cancelled, want the grace of %v", took, drainSendGrace)
		}
	})
}

// hangingSender never answers a log export.
type hangingSender struct {
	fakeSender
	entered chan struct{}
}

func (s *hangingSender) ExportLogs(ctx context.Context, _ plog.Logs) error {
	s.entered <- struct{}{}
	<-ctx.Done()
	return ctx.Err()
}

func logSpool(t *testing.T, send Exporter) (b *Buffered, closeSpool func()) {
	ls, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return NewBuffered(send, ls, nil, nil, time.Millisecond, nil), func() { _ = ls.Close() }
}
