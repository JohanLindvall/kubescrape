// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// shutdownTotal bounds the whole shutdown sequence run() controls, and
// shutdownStep any single step of it.
//
// This Deployment runs on the default 30s termination grace, and the two deferred
// listener stoppers (obs.ListenerShutdownTimeout, 5s each) run after the sequence,
// so the total must stay well below 20s or the kubelet kills the final exports.
const (
	shutdownTotal = 15 * time.Second
	shutdownStep  = metrics.FinalExportTimeout
)

// shutdownHTTP releases the parked container lookups and then drains the HTTP
// server within budget. A missed deadline is a WARN, not an error.
//
// Drain must come first: Shutdown only waits for active handlers, so a lookup
// still parked at the deadline is cut without a response when the process exits.
// Drained, it gets a 503 with Retry-After.
func shutdownHTTP(ctx context.Context, srv *http.Server, drain func() int, inFlight func() int64, budget time.Duration, log *slog.Logger) error {
	if n := drain(); n > 0 {
		// The count spans both parking spots: the store's per-ID waiters and
		// the requests waiting on the initial sync.
		log.Info("released blocked container lookups so they can be answered", "lookups", n)
	}
	sctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	err := srv.Shutdown(sctx)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded):
		log.Warn("http shutdown budget exceeded; requests still in flight will be cut without a response when the process exits",
			"budget", budget, "requestsInFlight", inFlight())
		return nil
	default:
		return fmt.Errorf("http shutdown: %w", err)
	}
}

// joinOnEarlyReturn is run()'s deferred join for an early return: it stops and
// drains the started goroutines before the deferred exporter.Close.
//
// Once joined it must not even ask for a budget: with the shared deadline spent,
// that call logs a "shutdown deadline exceeded" WARN contradicting the "shutdown
// complete" already logged.
func joinOnEarlyReturn(joined bool, stop func(), wg *sync.WaitGroup, budget func() time.Duration) {
	if joined {
		return
	}
	stop()
	_ = cli.WaitFor(wg, budget())
}
