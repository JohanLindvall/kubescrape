// SPDX-License-Identifier: MIT

package cli

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
)

// GateWatch describes one process's wait for its readiness gates.
type GateWatch struct {
	// Pending returns the gates not yet satisfied, in a stable order. It is
	// called once per Poll, so it must be cheap.
	Pending func() []string
	// Poll is the steady check cadence. Never a backoff: it would delay a rollout
	// that is waiting on readiness.
	Poll time.Duration
	// Grace is how long the gates may stay pending before the first warning,
	// ReWarn how often it is repeated after that.
	Grace, ReWarn time.Duration
	// NotReady is the warning's message and Note, when set, its remediation
	// hint. ShuttingDown is the message when the process ends with gates pending.
	NotReady, Note, ShuttingDown string
}

// WatchGates polls w.Pending until it is empty, returning true and how long that
// took, or until ctx ends, returning false. Past w.Grace it warns, naming the
// pending gates, at most once per w.ReWarn.
func WatchGates(ctx context.Context, log *slog.Logger, w GateWatch) (ready bool, waited time.Duration) {
	start := time.Now()
	var warn logdedupe.Throttle
	t := time.NewTimer(w.Poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			if pending := w.Pending(); len(pending) > 0 {
				log.Warn(w.ShuttingDown,
					"gates", strings.Join(pending, ","), "elapsed", time.Since(start).Round(time.Second))
			}
			return false, time.Since(start)
		case <-t.C:
		}
		pending := w.Pending()
		if len(pending) == 0 {
			return true, time.Since(start)
		}
		// Check the grace first: Allow would claim a throttle slot and delay the
		// first warning past the grace.
		if elapsed := time.Since(start); elapsed >= w.Grace && warn.Allow(w.ReWarn) {
			args := []any{"gates", strings.Join(pending, ","), "elapsed", elapsed.Round(time.Second)}
			if w.Note != "" {
				args = append(args, "note", w.Note)
			}
			log.Warn(w.NotReady, args...)
		}
		t.Reset(w.Poll)
	}
}
