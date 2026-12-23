// SPDX-License-Identifier: MIT

package cumagg

import "time"

// snapChunk is how many series one chunked lock-hold touches. The receive path
// folds every span and edge under this mutex, so a hold across the whole
// cardinality cap (~5 ms at 20k) would stall it.
const snapChunk = 512

// The render scratch shrinks after staying much larger than the live series
// count for several renders; otherwise one burst to the cardinality cap keeps
// its peak for the process' life. The hysteresis spares an oscillating workload
// the reallocation.
const (
	snapShrinkFactor = 4  // shrink at under a quarter occupancy
	snapShrinkRuns   = 3  // ... sustained for this many renders
	snapShrinkFloor  = 64 // ... but never below this many slots
)

// Snapshotter copies every live series' values out under the Store's mutex, in
// chunks, into a reusable scratch, so the caller builds the pdata payload
// WITHOUT the lock the receive path needs. S is the Store's series type, E the
// caller's snapshot element: label slices may be aliased (immutable after
// admission), per-bucket arrays must be copied.
//
// NOT safe for concurrent use: the caller serializes renders with a lock of its
// own, taken BEFORE the Store's mutex.
type Snapshotter[S Series, E any] struct {
	// CopyLocked copies s's values into e, reusing e's slices. It runs under the
	// Store's mutex and must not take it.
	CopyLocked func(e *E, s S)
	// Fit pre-sizes e's arrays, WITHOUT the lock, so the copy under it does not
	// allocate.
	Fit func(e *E)
	// Release drops what e ALIASES from a series (its labels) and keeps the
	// arrays it owns. It is called on the slots past a smaller render's length,
	// which would otherwise pin the labels of evicted series for the process'
	// life.
	Release func(e *E)

	ptrs  []S // the series order the copy walks, taken in one cheap pass
	snap  []E // the copied values, read lock-free by the build
	small int // consecutive renders that used far less of snap than it holds
}

// Take evicts the stale series, marks each survivor rendered and returns their
// snapshot, valid until the next Take.
//
// A series observed between two chunks goes back to Observed; one admitted
// during the walk rides the next payload.
func (sn *Snapshotter[S, E]) Take(st *Store[S], now time.Time) []E {
	st.mu.Lock()
	ptrs := st.LivePointersLocked(sn.ptrs[:0], now)
	sn.ptrs = ptrs
	st.mu.Unlock()

	sn.grow(len(ptrs))
	snap := sn.snap
	st.eachChunked(ptrs, func(i int, s S) {
		st.MarkRenderedLocked(s)
		sn.CopyLocked(&snap[i], s)
	})
	clear(ptrs) // do not pin evicted series until the next render
	return snap[:len(ptrs)]
}

// grow sizes the scratch to n slots. Called without the Store's lock.
func (sn *Snapshotter[S, E]) grow(n int) {
	switch {
	case cap(sn.snap) < n:
		grown := make([]E, n)
		copy(grown, sn.snap)
		sn.snap = grown
		sn.small = 0
	case sn.oversized(n):
		// Start over at the live size: the tail's exemplar arrays alone can hold
		// tens of MB after one burst.
		sn.snap = make([]E, n, max(snapShrinkFloor, 2*n))
		sn.small = 0
	default:
		whole := sn.snap[:cap(sn.snap)] // slots an earlier, larger render filled
		for i := n; i < len(whole); i++ {
			sn.Release(&whole[i])
		}
		sn.snap = sn.snap[:n]
	}
	for i := range sn.snap {
		sn.Fit(&sn.snap[i])
	}
}

// oversized reports whether the scratch has been oversized for snapShrinkRuns
// renders running.
func (sn *Snapshotter[S, E]) oversized(n int) bool {
	if cap(sn.snap) <= snapShrinkFloor || n*snapShrinkFactor >= cap(sn.snap) {
		sn.small = 0
		return false
	}
	sn.small++
	return sn.small >= snapShrinkRuns
}

// eachChunked calls f for every entry of ptrs, taking the series lock once per
// snapChunk of them. f runs under the lock and must not take it.
func (st *Store[S]) eachChunked(ptrs []S, f func(i int, s S)) {
	for start := 0; start < len(ptrs); start += snapChunk {
		end := min(start+snapChunk, len(ptrs))
		st.mu.Lock()
		for i := start; i < end; i++ {
			f(i, ptrs[i])
		}
		st.mu.Unlock()
	}
}
