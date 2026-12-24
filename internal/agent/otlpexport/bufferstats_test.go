// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// A filling buffer must be observable before it refuses writes: the other
// buffer metrics only move once data is already refused or dropped.
func TestBufferStatsTrackBacklog(t *testing.T) {
	send := &fakeSender{}
	b, ls, ms := openBuffer(t, t.TempDir(), send, 4096)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()

	st := b.Stats()
	for _, sig := range []string{"logs", "metrics"} {
		s, ok := st[sig]
		if !ok {
			t.Fatalf("no stats for %q", sig)
		}
		if s.Backlog != 0 {
			t.Errorf("%s backlog = %d on a fresh spool, want 0", sig, s.Backlog)
		}
		if s.Cap != 4096 {
			t.Errorf("%s cap = %d, want the configured 4096 so utilisation is computable", sig, s.Cap)
		}
	}

	for range 5 {
		if err := b.ExportLogs(context.Background(), logsWith("x")); err != nil {
			t.Fatal(err)
		}
	}
	got := b.Stats()["logs"]
	if got.Backlog <= 0 {
		t.Fatalf("logs backlog = %d after 5 undrained batches, want > 0", got.Backlog)
	}
	if got.Segments < 1 {
		t.Errorf("logs segments = %d, want at least 1", got.Segments)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	testsupport.WaitFor(t, "the backlog to drain to zero", func() bool { return b.Stats()["logs"].Backlog == 0 })
	cancel()
	<-done
}
