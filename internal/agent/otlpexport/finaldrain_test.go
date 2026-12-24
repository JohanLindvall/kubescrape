// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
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
	b.FinalDrain(dctx)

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
	b.FinalDrain(dctx)
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("FinalDrain took %v against a dead collector; it must stay bounded by its context", el)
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
		go func() { b.FinalDrain(dctx); close(drainDone) }()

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
