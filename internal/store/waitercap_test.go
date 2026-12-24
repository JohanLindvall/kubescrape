// SPDX-License-Identifier: MIT

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// The store must apply the default cap its memory budget derives: that many lookups
// all park, and the next is shed retryably. The cost per waiter is measured by
// internal/server's TestParkedLookupCostFitsItsBudget.
func TestTheDefaultCapIsTheCapTheStoreApplies(t *testing.T) {
	s := New(time.Minute)

	ctx := t.Context()
	// Distinct IDs no upsert will supply, so each parks on its own waiter until
	// the context ends.
	for i := range DefaultMaxWaiters {
		go func() { _, _, _ = s.GetContainer(ctx, fmt.Sprintf("%064x", i)) }()
	}
	deadline := time.Now().Add(30 * time.Second)
	for s.BlockedLookups() < DefaultMaxWaiters {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of the derived %d lookups parked: the store sheds BELOW its own default, "+
				"so the cap leaves memory the budget allowed unspent and reports ordinary demand as abuse "+
				"on kubescrape_container_lookups_shed_total", s.BlockedLookups(), DefaultMaxWaiters)
		}
		time.Sleep(time.Millisecond)
	}

	// The deadline turns a missing cap into a failure rather than a hang.
	shedCtx, shedCancel := context.WithTimeout(ctx, 10*time.Second)
	defer shedCancel()
	before := s.ShedLookups()
	_, ok, err := s.GetContainer(shedCtx, fmt.Sprintf("%064x", DefaultMaxWaiters))
	if !errors.Is(err, ErrTooManyWaiters) {
		t.Fatalf("lookup %d returned (ok=%v, err=%v), want ErrTooManyWaiters: the default cap is not the "+
			"cap the store applies, so DefaultMaxWaiters bounds nothing", DefaultMaxWaiters+1, ok, err)
	}
	if got := s.ShedLookups() - before; got != 1 {
		t.Fatalf("ShedLookups moved by %d, want 1: the refusal is the operator's only signal that the cap bound", got)
	}
}

// A lookup can park here or in internal/server's readiness wait, at the same cost,
// so both spend one budget. Counting only one would let the documented cap be
// exceeded.
func TestTheTwoParkingSpotsShareOneBudget(t *testing.T) {
	t.Run("an external park denies a waiter", func(t *testing.T) {
		s := New(time.Minute, WithMaxWaiters(2))
		for i := range 2 {
			if !s.TryPark() {
				t.Fatalf("external park %d refused below the cap of 2", i)
			}
		}
		if got := s.BlockedLookups(); got != 2 {
			t.Fatalf("BlockedLookups = %d with two external parks held, want 2: the gauge is blind to "+
				"the spot that is full", got)
		}
		// Refused retryably, never as a miss. The timeout turns uncounted external
		// parks into a failure rather than a hang.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		before := s.ShedLookups()
		_, ok, err := s.GetContainer(ctx, fmt.Sprintf("%064x", 1))
		if !errors.Is(err, ErrTooManyWaiters) {
			t.Fatalf("GetContainer returned (ok=%v, err=%v) while the cap of 2 was spent by external parks, "+
				"want ErrTooManyWaiters: the two spots have a budget each, so the cap bounds neither", ok, err)
		}
		if got := s.ShedLookups() - before; got != 1 {
			t.Fatalf("ShedLookups moved by %d, want 1", got)
		}
		s.Unpark()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel2()
		if _, _, err := s.GetContainer(ctx2, fmt.Sprintf("%064x", 2)); err != nil {
			t.Fatalf("GetContainer after Unpark returned %v, want it to park and then miss: the slot was "+
				"never returned", err)
		}
	})

	t.Run("a waiter denies an external park", func(t *testing.T) {
		s := New(time.Minute, WithMaxWaiters(1))
		ctx := t.Context()
		go func() { _, _, _ = s.GetContainer(ctx, fmt.Sprintf("%064x", 1)) }()
		deadline := time.Now().Add(10 * time.Second)
		for s.BlockedLookups() < 1 {
			if time.Now().After(deadline) {
				t.Fatal("no lookup parked")
			}
			time.Sleep(time.Millisecond)
		}
		before := s.ShedLookups()
		if s.TryPark() {
			t.Fatal("an external park was admitted while the store's own waiter had already spent the " +
				"cap of 1: -max-blocked-lookups bounds each spot separately, so a fleet parked on the " +
				"readiness gate holds the cap's worth of memory TWICE")
		}
		if got := s.ShedLookups() - before; got != 1 {
			t.Fatalf("ShedLookups moved by %d, want 1: a refusal an operator cannot see", got)
		}
	})
}

// The option is what -max-blocked-lookups rides on.
func TestNewStoreStartsAtTheDefaultCapAndTheOptionOverridesIt(t *testing.T) {
	if s := New(0); s.maxWaiters != DefaultMaxWaiters {
		t.Fatalf("New store maxWaiters = %d, want DefaultMaxWaiters = %d", s.maxWaiters, DefaultMaxWaiters)
	}
	if s := New(0, WithMaxWaiters(DefaultMaxWaiters*3)); s.maxWaiters != DefaultMaxWaiters*3 {
		t.Fatalf("New with WithMaxWaiters: maxWaiters = %d, want %d", s.maxWaiters, DefaultMaxWaiters*3)
	}
}
