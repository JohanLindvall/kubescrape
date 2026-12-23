// SPDX-License-Identifier: MIT

package leader

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A graceful stop releases the lease to a successor. Reported as a loss, every
// rolling update would look like an unplanned failover.
func TestGracefulStopReportsAReleaseNotALoss(t *testing.T) {
	var buf syncBuffer
	started := make(chan struct{})
	cfg := testConfig(func(ctx context.Context) {
		close(started)
		<-ctx.Done()
	})
	cfg.Log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("never acquired the lease")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	out := buf.String()
	if strings.Contains(out, "lost leadership") {
		t.Errorf("a graceful shutdown was reported as a lost lease:\n%s", out)
	}
	if !strings.Contains(out, "released leadership on shutdown") {
		t.Errorf("the release is not reported at all:\n%s", out)
	}
	// The lease name is the same on every replica.
	if !strings.Contains(out, "identity=pod-a") {
		t.Errorf("the release does not name the replica:\n%s", out)
	}
	if !strings.Contains(out, "acquired leadership") {
		t.Errorf("the acquisition is not reported:\n%s", out)
	}
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "released leadership") && !strings.Contains(line, "level=INFO") {
			t.Errorf("the release line is not Info: %s", line)
		}
	}
}
