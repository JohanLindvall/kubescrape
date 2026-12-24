// SPDX-License-Identifier: MIT

package server

// main logs Drain's count as the lookups a shutdown released, so a second call
// must not report the same parks again.

import (
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/store"
)

// The counter is set directly: a really parked request decrements it as soon as
// Drain closes the channel, so a second call could read 0 by timing alone.
func TestDrainReportsTheReadinessParksExactlyOnce(t *testing.T) {
	api := newAPI(store.New(time.Minute), time.Second)
	api.readyParked.Store(3)

	if got := api.Drain(); got != 3 {
		t.Fatalf("first Drain reported %d, want the 3 parked requests", got)
	}
	if got := api.Drain(); got != 0 {
		t.Errorf("second Drain reported %d, want 0: those parks were released by the first call, and the caller logs a nonzero count as a loss", got)
	}
	// The handlers decrement the counter on their way out, so the guard must be
	// the sync.Once, not the counter reaching zero.
	if got := api.readyParked.Load(); got != 3 {
		t.Errorf("readyParked = %d, want it untouched by Drain: the handlers decrement it on their way out", got)
	}
}

// Config.Store may be nil; Drain must still close the channel and report its
// own parks once.
func TestDrainWithoutAStoreIsStillIdempotent(t *testing.T) {
	api := newAPI(nil, time.Second)
	api.readyParked.Store(1)
	if got := api.Drain(); got != 1 {
		t.Fatalf("first Drain reported %d, want 1", got)
	}
	if got := api.Drain(); got != 0 {
		t.Errorf("second Drain reported %d, want 0", got)
	}
	select {
	case <-api.draining:
	default:
		t.Error("Drain did not close the draining channel")
	}
}
