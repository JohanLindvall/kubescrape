// SPDX-License-Identifier: MIT

package metaclient

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// lockProbe records whether c.mu was held while a log record was handled, by TryRLock. In
// a single-goroutine test only the emitting call can hold it.
type lockProbe struct {
	inner slog.Handler
	c     *Client
	held  atomic.Bool
}

func (p *lockProbe) Enabled(ctx context.Context, l slog.Level) bool { return p.inner.Enabled(ctx, l) }

func (p *lockProbe) Handle(ctx context.Context, r slog.Record) error {
	if p.c.mu.TryRLock() {
		p.c.mu.RUnlock()
	} else {
		p.held.Store(true)
	}
	return p.inner.Handle(ctx, r)
}

func (p *lockProbe) WithAttrs(a []slog.Attr) slog.Handler { return p.inner.WithAttrs(a) }
func (p *lockProbe) WithGroup(n string) slog.Handler      { return p.inner.WithGroup(n) }

// Every metadata lookup on the node goes through c.mu, and a log write blocks when nothing
// drains stderr, so warning under the lock would stall them all.
func TestCacheEvictionWarnIsNotEmittedUnderTheLock(t *testing.T) {
	s := newSrv(t)
	s.maxAge = "60"

	buf := &syncBuf{}
	probe := &lockProbe{inner: slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})}
	c := New(Config{Base: s.URL, Timeout: 5 * time.Second, Log: slog.New(probe)})
	probe.c = c

	now := time.Now()
	c.now = func() time.Time { return now }

	// Entries too fresh for the idle sweep, so the insert below takes the arbitrary
	// trim, the branch that warns.
	c.mu.Lock()
	for i := 0; i <= maxCacheEntries; i++ {
		c.cache[fmt.Sprintf("u%d", i)] = cacheEntry{used: now}
	}
	c.mu.Unlock()

	if _, err := c.PodByName(context.Background(), "ns", "p"); err != nil {
		t.Fatal(err)
	}

	if out := buf.String(); !strings.Contains(out, "hard cap") {
		t.Fatalf("the at-cap warning did not fire, so nothing was probed:\n%s", out)
	}
	if probe.held.Load() {
		t.Error("the cache-at-cap warning was emitted while c.mu was held: every concurrent lookup on the node blocks behind that log write")
	}
}
