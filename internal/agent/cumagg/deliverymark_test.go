// SPDX-License-Identifier: MIT

package cumagg

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// chunkDwell is how long the mark spends in each chunk after the first; see the
// ResetExemplars hook.
const chunkDwell = 20 * time.Millisecond

// markHarness drives one Export and parks the delivery mark inside its FIRST
// chunk until the waiter is PARKED on the series mutex (waitUntilParkedOnMutex).
//
// The waiter is then served mid-pass through sync.Mutex's starvation mode, which
// needs it to RUN during one of the later chunks' dwells; it gets seven chances.
// Unchunked, no scheduling can serve it before the whole pass ends.
type markHarness struct {
	store   *Store[*series]
	calls   atomic.Int64  // ResetExemplars calls, i.e. series marked so far
	parked  chan struct{} // closed from inside the first chunk's lock hold
	release chan struct{} // closed by the test to let that hold end
	once    sync.Once
}

func newMarkHarness(maxCard int) *markHarness {
	h := &markHarness{parked: make(chan struct{}), release: make(chan struct{})}
	now := time.Unix(1_700_000_000, 0)
	h.store = NewStore(Options[*series]{
		Scope:          "test",
		Name:           "test metrics",
		MaxCardinality: maxCard,
		// Eviction off: this is about the pass that runs AFTER the send.
		Now:       func() time.Time { return now },
		NewSeries: func() *series { return &series{} },
		Render: func(sm pmetric.ScopeMetrics, _ time.Time) {
			h.store.Lock()
			defer h.store.Unlock()
			dps := SumMetric(sm, "calls", "", "")
			for _, s := range h.store.series {
				h.store.MarkRenderedLocked(s)
				dps.AppendEmpty().SetIntValue(int64(s.calls))
			}
		},
		ResetExemplars: func(*series) {
			n := h.calls.Add(1)
			if n == 1 {
				// Holding the mark's own lock until the test releases makes the
				// waiter's acquisition a consequence of the chunking, not of
				// scheduling luck.
				h.once.Do(func() { close(h.parked) })
				<-h.release
				return
			}
			// The first series of every LATER chunk dwells under the lock.
			// Without it the remainder runs inside one scheduling quantum: the
			// woken waiter never runs, sync.Mutex never enters starvation mode,
			// and the test measures the scheduler.
			if (n-1)%snapChunk == 0 {
				time.Sleep(chunkDwell)
			}
		},
	})
	return h
}

func (h *markHarness) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

// The delivery mark takes the mutex that ingest takes per edge and per span, so
// it must release it between chunks: a waiter queued while the first chunk is
// parked is served while series are still unmarked.
func TestDeliveryMarkReleasesTheLockBetweenChunks(t *testing.T) {
	const series = 8 * snapChunk
	h := newMarkHarness(series + 1)
	now := time.Unix(1_700_000_000, 0)
	for i := range series {
		h.store.Lock()
		s, _, ok := h.store.AdmitLocked([]byte{byte(i), byte(i >> 8)}, now)
		if !ok {
			t.Fatalf("series %d refused by the cardinality cap", i)
		}
		s.calls++
		h.store.ObservedLocked(s, now)
		h.store.Unlock()
	}

	done := make(chan error, 1)
	go func() { done <- h.store.Export(context.Background(), h, pcommon.NewResource()) }()

	// The mark is now parked inside its first chunk, holding the mutex.
	<-h.parked

	acquired := make(chan struct{})
	var markedWhenServed atomic.Int64
	go lockWaiter(h.store, func() { markedWhenServed.Store(h.calls.Load()) }, acquired)
	// Nothing can take the mutex from the waiter meanwhile: the only other
	// holder is the parked mark.
	waitUntilParkedOnMutex(t)
	close(h.release)

	<-acquired
	if err := <-done; err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got := h.calls.Load(); got != series {
		t.Fatalf("the mark touched %d series, want %d", got, series)
	}
	if served := markedWhenServed.Load(); served >= series {
		t.Errorf("a queued Lock() was served only after all %d series had been marked: the delivery mark is holding the series mutex for the whole map, which is a receive-path stall linear in MaxCardinality", series)
	} else {
		t.Logf("the waiter was served after %d of %d series were marked", served, series)
	}
}

// Eviction and pointer collection are ONE walk of the map: a whole-map pass
// cannot be chunked, so a second one would double the lock hold.
func TestLivePointersLockedEvictsAndReturnsTheSurvivorsInOneWalk(t *testing.T) {
	h := newHarness(10, time.Minute)
	h.observe("stale")
	h.export(t) // renders and delivers, so "stale" is evictable once it ages

	h.now = h.now.Add(10 * time.Minute)
	h.observe("fresh")

	h.store.Lock()
	live := h.store.LivePointersLocked(nil, h.now)
	h.store.Unlock()

	if len(live) != 1 {
		t.Fatalf("survivors = %d, want 1 (the stale series is evicted by the same walk that collects)", len(live))
	}
	if h.evicted.n != 1 {
		t.Fatalf("evicted counter = %d, want 1", h.evicted.n)
	}
	if got := h.store.Len(); got != 1 {
		t.Fatalf("the store holds %d series, want 1", got)
	}
}

// A zero StaleAfter disables eviction; the walk still has to return every series.
func TestLivePointersLockedWithEvictionDisabledReturnsEverything(t *testing.T) {
	h := newHarness(10, 0)
	h.observe("a")
	h.export(t)
	h.now = h.now.Add(10 * time.Hour)

	h.store.Lock()
	live := h.store.LivePointersLocked(nil, h.now)
	h.store.Unlock()

	if len(live) != 1 || h.evicted.n != 0 {
		t.Fatalf("survivors = %d, evicted = %d, want 1 and 0: staleAfter=0 disables eviction", len(live), h.evicted.n)
	}
}

// lockWaiter takes the lock, records what the pass had done by then, and signals.
// It is a named function so waitUntilParkedOnMutex can find it in a goroutine
// dump.
func lockWaiter(l sync.Locker, served func(), acquired chan<- struct{}) {
	l.Lock()
	served()
	l.Unlock()
	close(acquired)
}

// waitUntilParkedOnMutex returns once a lockWaiter goroutine is asleep in
// sync.Mutex.Lock, not still spinning or unscheduled: the starvation handoff
// starts from that state.
func waitUntilParkedOnMutex(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	for deadline := time.Now().Add(5 * time.Second); ; {
		n := runtime.Stack(buf, true)
		for g := range strings.SplitSeq(string(buf[:n]), "\n\n") {
			if strings.Contains(g, "[sync.Mutex.Lock") && strings.Contains(g, "cumagg.lockWaiter(") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the waiter never parked on the series mutex")
		}
		time.Sleep(time.Millisecond)
	}
}
