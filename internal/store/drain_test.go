// SPDX-License-Identifier: MIT

package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Without Drain a parked lookup outlives http.Server.Shutdown's budget and the
// process exit cuts its connection. The wake must be retryable, not a 404: the
// container may well exist, and another pod can answer.
func TestDrainReleasesParkedLookups(t *testing.T) {
	s, _ := newTestStore(time.Minute)

	// Far longer than the test, so a drain that does not wake this times out.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	type result struct {
		ok  bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		_, ok, err := s.GetContainer(ctx, "parked1")
		done <- result{ok, err}
	}()
	waitForCount(t, s, 1)

	if released := s.Drain(); released != 1 {
		t.Fatalf("Drain released %d, want 1", released)
	}

	select {
	case got := <-done:
		if got.ok || !errors.Is(got.err, ErrShuttingDown) {
			t.Fatalf("parked lookup: ok=%v err=%v, want ErrShuttingDown", got.ok, got.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parked lookup was not released by Drain")
	}

	if got := s.DrainedLookups(); got != 1 {
		t.Fatalf("DrainedLookups = %d, want 1", got)
	}
	// The cap counter is the abuse signal: a rolling update must not move it.
	if got := s.ShedLookups(); got != 0 {
		t.Fatalf("ShedLookups = %d, want 0 (a drain is not a shed)", got)
	}
	if got := s.BlockedLookups(); got != 0 {
		t.Fatalf("waiter count after drain = %d, want 0", got)
	}

	// Drain must delete the map entries, or an upsert racing it closes a closed
	// channel and panics.
	s.UpsertPod(makePod("uid1", "pod1", "node1", "1", map[string]string{"app": "parked1"}))
	if _, ok, err := s.GetContainer(ctx, "parked1"); !ok || err != nil {
		t.Fatalf("resolvable lookup after drain: ok=%v err=%v, want it served", ok, err)
	}
}

// The informers are stopping, so the ID it would wait for can never arrive.
func TestDrainRefusesLaterBlockingLookups(t *testing.T) {
	s, _ := newTestStore(time.Minute)
	s.Drain()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	_, ok, err := s.GetContainer(ctx, "later1")
	if ok || !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("lookup after drain: ok=%v err=%v, want ErrShuttingDown", ok, err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("lookup after drain blocked %v, want an immediate refusal", d)
	}
	if got := s.DrainedLookups(); got != 1 {
		t.Fatalf("DrainedLookups = %d, want 1", got)
	}

	// A hit is still served: shutting down bounds waiting, not answering.
	s.UpsertPod(makePod("uid1", "pod1", "node1", "1", map[string]string{"app": "known1"}))
	if _, ok, err := s.GetContainer(ctx, "known1"); !ok || err != nil {
		t.Fatalf("known lookup after drain: ok=%v err=%v, want it served", ok, err)
	}
}
