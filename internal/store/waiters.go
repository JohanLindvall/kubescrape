// SPDX-License-Identifier: MIT

package store

// Blocked container lookups: their memory budget, how they park and how they
// are released.

import (
	"errors"
	"slices"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// The blocked-lookup cap is a MEMORY budget: each waiter pins a parked HTTP
// handler (two goroutines, connection buffers, the request, an fd) on an
// unauthenticated route.
//
// A legitimate blocked lookup is an agent waiting the ~1s between a container
// starting and the kubelet posting its ID: at most one per node by default,
// more with -ingest-metadata-wait. When the cap binds, the lookup gets a
// retryable 503. Raising -max-blocked-lookups by n needs n x WaiterCostBytes
// more pod memory.
const (
	// WaiterCostBytes is what one parked lookup is budgeted at. The worst
	// admissible request holds 47 KB: an agent's poll (30 KB) plus one copy of
	// the largest request head net/http admits, about 16 KB on a reused
	// connection. The rest is RSS overhead and headroom.
	//
	// This holds only because the HTTP handler drops the parsed head before it
	// parks: parsing expands a head 20-30 times, so holding it would cost
	// several times this budget. internal/server's waitercost_test.go measures
	// it.
	WaiterCostBytes = 64 << 10
	// WaiterBudgetBytes is what all parked lookups, TryPark's included, may
	// occupy: a quarter of the 128Mi the chart requests.
	WaiterBudgetBytes = 32 << 20
	// DefaultMaxWaiters bounds the blocked container lookups unless
	// -max-blocked-lookups overrides it.
	DefaultMaxWaiters = WaiterBudgetBytes / WaiterCostBytes
)

// maxWaiterIDLen bounds the container-ID strings held as waiter keys; a longer
// ID is a plain miss. A key that is a slice of a longer string keeps all of it
// alive, so callers must copy an ID cut out of request text.
const maxWaiterIDLen = kubemeta.MaxContainerIDLen

// ErrTooManyWaiters reports that a container lookup was refused because the
// maximum number is already blocked. Surface it as retryable (HTTP 503), never
// as "not found".
var ErrTooManyWaiters = errors.New("too many blocked container lookups")

// ErrShuttingDown reports that a blocking container lookup was refused because
// Drain has been called. Surface it as retryable (HTTP 503), never as "not
// found": the next replica can answer.
var ErrShuttingDown = errors.New("store is shutting down")

// WithMaxWaiters overrides the blocked-lookup cap; 0 or less sheds every
// blocking lookup. Each waiter needs WaiterCostBytes of the pod's memory.
func WithMaxWaiters(n int) Option { return func(s *Store) { s.maxWaiters = n } }

// Drain releases every parked container lookup so its handler can answer, and
// refuses every later one, returning how many were released. Idempotent.
//
// It must run BEFORE http.Server.Shutdown, which stops waiting at its deadline
// without closing active connections: a lookup still parked then is cut off by
// the process exit with no response. A woken lookup re-checks the index and
// otherwise returns ErrShuttingDown.
func (s *Store) Drain() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return 0
	}
	s.draining = true
	released := 0
	for id := range s.waiters {
		released += s.wakeLocked(id) // deleting the key mid-range is legal
	}
	return released
}

// wakeLocked releases every lookup parked on one container ID and reports how
// many. Deleting the key is what prevents a second close of the same channel,
// so every wake must go through here.
func (s *Store) wakeLocked(id string) int {
	ws := s.waiters[id]
	if len(ws) == 0 {
		return 0
	}
	for _, ch := range ws {
		close(ch)
	}
	s.nWaiters -= len(ws)
	delete(s.waiters, id)
	return len(ws)
}

func (s *Store) removeWaiter(id string, ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.waiters[id]
	for i, c := range ws {
		if c == ch {
			s.waiters[id] = slices.Delete(ws, i, i+1)
			s.nWaiters--
			break
		}
	}
	if len(s.waiters[id]) == 0 {
		delete(s.waiters, id)
	}
}

// TryPark reserves one slot of the blocked-lookup budget for a container lookup
// that parks OUTSIDE this store (internal/server's waitReady, while the caches
// sync), and reports whether it may park. The caller MUST pair a true return
// with Unpark. A refusal counts as a shed lookup.
//
// The handover to GetContainer is not atomic: a lookup in transit holds a
// handler but no slot, and may be shed if another request takes the freed one.
func (s *Store) TryPark() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nWaiters+s.nExternal >= s.maxWaiters {
		s.shed.Add(1)
		return false
	}
	s.nExternal++
	return true
}

// Unpark returns a slot taken by TryPark.
func (s *Store) Unpark() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nExternal > 0 {
		s.nExternal--
	}
}

// BlockedLookups reports how many container lookups are blocked now, here and
// through TryPark. Published by obs.RegisterWaiterStats.
func (s *Store) BlockedLookups() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nWaiters + s.nExternal
}

// ShedLookups reports how many blocking lookups the waiter cap has refused.
func (s *Store) ShedLookups() int64 { return s.shed.Load() }

// DrainedLookups reports how many blocking lookups were refused because the
// store is shutting down.
func (s *Store) DrainedLookups() int64 { return s.drained.Load() }
