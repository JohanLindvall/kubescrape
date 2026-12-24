// SPDX-License-Identifier: MIT

package store

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// pendingExpiry is one stamped tombstone waiting to be swept. It is only a
// hint: the sweep re-reads expireAt on the record or entry, which may have been
// resurrected, re-stamped or replaced since.
//
// isPod selects the map to look in; an empty uid must not be read as a
// container id.
type pendingExpiry struct {
	when  time.Time
	uid   types.UID
	id    string
	isPod bool
}

// stampLocked lists a tombstone for sweep. EVERY assignment to an expireAt must
// be paired with a call, or the tombstone is never reclaimed. Stamps are in
// expiry order (now plus a fixed ttl), which lets sweep stop at the first
// unexpired one.
func (s *Store) stampLocked(p pendingExpiry) {
	s.pending = append(s.pending, p)
}

// expired reports whether a tombstone stamp has lapsed. A zero expireAt means
// live.
func expired(expireAt, now time.Time) bool {
	return !expireAt.IsZero() && now.After(expireAt)
}

// sweep removes expired tombstones. It walks the pending list, not the store,
// because it holds the exclusive lock: its cost must follow what expired
// (TestSweepCostDoesNotScaleWithTheStore).
func (s *Store) sweep() {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for ; n < len(s.pending); n++ {
		p := s.pending[n]
		if !expired(p.when, now) {
			break // stamped in expiry order: nothing behind this is due either
		}
		if p.isPod {
			s.sweepPodLocked(p.uid, now)
		} else {
			s.sweepContainerLocked(p.id, now)
		}
	}
	if n > 0 {
		// Bump only when something was removed, or memos would lapse on the
		// ticker. No node is stamped: a tombstone has already left byNode.
		defer s.bumpLocked()
	}
	if n == 0 {
		return
	}
	// Compact rather than reslice, which would reallocate as the array walks
	// forward.
	rest := copy(s.pending, s.pending[n:])
	clear(s.pending[rest:]) // the moved-from tail keeps its strings alive
	s.pending = s.pending[:rest]
	s.pending = shrinkPending(s.pending)
}

// shrinkPending gives back the memory of a pending array that a burst grew,
// once it is less than a quarter full. It must not wait for the list to empty,
// which never happens under steady churn. The new array is at most half as
// large and has room to grow, so the two cannot thrash.
func shrinkPending(p []pendingExpiry) []pendingExpiry {
	c := cap(p)
	if c <= maxIdlePendingStamps || len(p) >= c/4 {
		return p
	}
	if len(p) == 0 {
		return nil
	}
	return append(make([]pendingExpiry, 0, max(2*len(p), maxIdlePendingStamps)), p...)
}

// maxIdlePendingStamps is the pending capacity always kept for reuse (~64 KB).
const maxIdlePendingStamps = 1024

// sweepContainerLocked removes one container entry if its own stamp has lapsed;
// a restart may have re-indexed the ID since.
func (s *Store) sweepContainerLocked(id string, now time.Time) {
	if e := s.byContainer[id]; e != nil && expired(e.expireAt, now) {
		delete(s.byContainer, id)
	}
}

// sweepPodLocked removes one lapsed pod tombstone from every index.
func (s *Store) sweepPodLocked(uid types.UID, now time.Time) {
	rec := s.pods[uid]
	if rec == nil || !expired(rec.expireAt, now) {
		return // already gone, resurrected, or re-stamped by a replayed delete
	}
	for _, ip := range recordAddresses(rec) {
		s.dropClaimantLocked(ip, rec)
	}
	s.removeRecordLocked(rec, uid)
}

// Run sweeps expired tombstones until ctx is done.
func (s *Store) Run(ctx context.Context) {
	interval := min(max(s.ttl/4, 5*time.Second), time.Minute)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweep()
		}
	}
}

func (s *Store) expireEntryLocked(id string, e *containerEntry) {
	if s.ttl <= 0 {
		delete(s.byContainer, id)
		return
	}
	e.expireAt = s.now().Add(s.ttl)
	s.stampLocked(pendingExpiry{when: e.expireAt, id: id})
}
