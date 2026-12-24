// SPDX-License-Identifier: MIT

package store

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// GetContainer looks up metadata by container ID (with or without the runtime
// scheme prefix). If the ID is not yet known it blocks until that container is
// indexed or ctx is done. The initial lookup always happens, so an expired ctx
// makes it non-blocking.
//
// The error is non-nil only when the lookup was REFUSED: ErrTooManyWaiters or
// ErrShuttingDown, both retryable. A plain miss is (false, nil).
func (s *Store) GetContainer(ctx context.Context, id string) (ContainerResult, bool, error) {
	id = kubemeta.NormalizeContainerID(id)
	if id == "" {
		return ContainerResult{}, false, nil
	}
	s.mu.RLock()
	res, ok, gone := s.lookupLocked(id)
	s.mu.RUnlock()
	if ok {
		return res, true, nil
	}
	if gone {
		// An expired tombstone never becomes resolvable again, so do not wait.
		return ContainerResult{}, false, nil
	}
	if len(id) > maxWaiterIDLen {
		// Never a real runtime ID; do not hold client-chosen bytes as a waiter
		// key.
		return ContainerResult{}, false, nil
	}
	// parkedAt is when this lookup first parked; zero while it never has.
	var parkedAt time.Time
	for {
		// Re-check under the read lock first, so that a burst of woken waiters
		// does not serialise on the write lock.
		s.mu.RLock()
		res, ok, gone = s.lookupLocked(id)
		s.mu.RUnlock()
		if ok || gone {
			noteWait(parkedAt, waitResolved)
			return res, ok, nil
		}
		if ctx.Err() != nil {
			// Return before registering: a lookup that cannot block (?wait=0, a
			// client that hung up) must not take the exclusive lock twice.
			noteWait(parkedAt, waitTimeout)
			return ContainerResult{}, false, nil
		}
		s.mu.Lock()
		res, ok, gone = s.lookupLocked(id)
		if ok || gone {
			s.mu.Unlock()
			noteWait(parkedAt, waitResolved)
			return res, ok, nil
		}
		if s.draining {
			// The informers are stopping, so the ID can never be indexed.
			// Checked before the cap, so that a full cap does not hide the real
			// reason.
			s.mu.Unlock()
			s.drained.Add(1)
			return ContainerResult{}, false, ErrShuttingDown
		}
		if s.nWaiters+s.nExternal >= s.maxWaiters {
			// Shed load: each waiter pins a handler for its whole wait.
			// Readiness parks (TryPark) spend the same budget.
			s.mu.Unlock()
			s.shed.Add(1)
			return ContainerResult{}, false, ErrTooManyWaiters
		}
		ch := make(chan struct{})
		s.waiters[id] = append(s.waiters[id], ch)
		s.nWaiters++
		s.mu.Unlock()
		if parkedAt.IsZero() {
			parkedAt = time.Now()
		}

		select {
		case <-ctx.Done():
			s.removeWaiter(id, ch)
			// The deadline and the wakeup can be ready together, so check once
			// more before reporting a miss.
			s.mu.RLock()
			res, ok, _ = s.lookupLocked(id)
			s.mu.RUnlock()
			if ok {
				noteWait(parkedAt, waitResolved)
			} else {
				noteWait(parkedAt, waitTimeout)
			}
			return res, ok, nil
		case <-ch:
		}
	}
}

// lookupLocked resolves a normalized container ID. gone reports an expired but
// unswept entry: the ID can never reappear, so callers must not wait for it.
func (s *Store) lookupLocked(id string) (res ContainerResult, ok, gone bool) {
	e := s.byContainer[id]
	if e == nil {
		return ContainerResult{}, false, false
	}
	now := s.now()
	if expired(e.expireAt, now) {
		return ContainerResult{}, false, true
	}
	rec := s.pods[e.podUID]
	if rec == nil || expired(rec.expireAt, now) {
		return ContainerResult{}, false, true
	}
	return ContainerResult{Container: e.container, Pod: rec.pod, OwnerRefs: rec.ownerRefs}, true, false
}

// GetPodByName returns the pod with the given namespace and name. A deleted pod
// stays resolvable (with DeletedAt set) until its tombstone expires or a new
// pod takes the name.
func (s *Store) GetPodByName(namespace, name string) (NodePod, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec := s.byPodName[namespace+"/"+name]
	if rec == nil || expired(rec.expireAt, s.now()) {
		return NodePod{}, false
	}
	return NodePod{Pod: rec.pod, OwnerRefs: rec.ownerRefs}, true
}

// GetPodByUID returns the pod with the given UID. A deleted pod stays
// resolvable until its tombstone expires, so that late telemetry is still
// attributed.
func (s *Store) GetPodByUID(uid string) (NodePod, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec := s.pods[types.UID(uid)]
	if rec == nil || expired(rec.expireAt, s.now()) {
		return NodePod{}, false
	}
	return NodePod{Pod: rec.pod, OwnerRefs: rec.ownerRefs}, true
}

// GetPodByIP returns the live pod owning the given pod IP in any spelling.
// Deleted and finished pods never resolve, since their IP may already belong to
// a new pod, and hostNetwork pods are not indexed.
func (s *Store) GetPodByIP(ip string) (NodePod, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec := s.byPodIP[peerip.Canonical(ip)]
	if rec == nil || rec.pod.DeletedAt != nil || kubemeta.FinishedPhase(rec.pod.Phase) {
		return NodePod{}, false
	}
	return NodePod{Pod: rec.pod, OwnerRefs: rec.ownerRefs}, true
}

// PodsOnNode returns all live pods scheduled on the given node.
func (s *Store) PodsOnNode(node string) []NodePod {
	s.mu.RLock()
	defer s.mu.RUnlock()

	m := s.byNode[node]
	out := make([]NodePod, 0, len(m))
	for _, rec := range m {
		out = append(out, NodePod{Pod: rec.pod, OwnerRefs: rec.ownerRefs})
	}
	return out
}

// The outcomes kubescrape_container_lookup_wait_seconds is labelled by.
const (
	waitResolved = "resolved"
	waitTimeout  = "timeout"
)

// noteWait observes how long an answered lookup was parked. Lookups that never
// parked are not observed: the histogram measures the informer's lag.
func noteWait(parkedAt time.Time, outcome string) {
	if parkedAt.IsZero() {
		return
	}
	obs.ContainerLookupWait.WithLabelValues(outcome).Observe(time.Since(parkedAt).Seconds())
}
