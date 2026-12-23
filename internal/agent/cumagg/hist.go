// SPDX-License-Identifier: MIT

package cumagg

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// Hist is one cumulative latency histogram with per-bucket exemplars. Callers
// hold the Store's mutex for every method.
//
// Buckets stays nil until the first observation, so that a side never measured
// (a virtual-node edge has no server) renders no zero-count point
// (HistSnap.Present).
type Hist struct {
	Count   uint64
	Sum     float64
	Buckets []uint64 // nbuckets (len(bounds)+1) once observed
	// Ex holds the latest exemplar per bucket since the last DELIVERED export; nil
	// until one is recorded.
	Ex []Exemplar
}

// Observe folds v, already placed in bucket idx (BucketIndex), into a histogram
// of nbuckets buckets. The caller computes idx so it can do so outside the lock
// and reuse it for the exemplar.
func (h *Hist) Observe(idx, nbuckets int, v float64) {
	if h.Buckets == nil {
		h.Buckets = make([]uint64, nbuckets)
	}
	h.Count++
	h.Sum += v
	h.Buckets[idx]++
}

// SetExemplar records this sample as bucket idx's exemplar (RecordExemplar).
func (h *Hist) SetExemplar(idx, nbuckets int, v float64, ts pcommon.Timestamp, tid pcommon.TraceID, sid pcommon.SpanID) {
	h.Ex = RecordExemplar(h.Ex, nbuckets, idx, v, ts, tid, sid)
}

// ClearExemplars is the Store's after-DELIVERY hook.
func (h *Hist) ClearExemplars() { ClearExemplars(h.Ex) }

// HistSnap is a render's copy of a Hist, in its own reused arrays, read without
// the lock.
type HistSnap struct {
	Present bool // the histogram was observed at all (Buckets != nil)
	Count   uint64
	Sum     float64
	Buckets []uint64
	// Ex holds only the SET exemplars, in bucket order. Copying every slot would
	// put megabytes of memcpy under the series mutex at the cardinality cap.
	Ex []Exemplar
}

// Fit pre-sizes the arrays, without the lock, so that CopyFrom under the mutex
// does not allocate.
func (h *HistSnap) Fit(nbuckets int) {
	if cap(h.Buckets) < nbuckets {
		h.Buckets = make([]uint64, 0, nbuckets)
		h.Ex = make([]Exemplar, 0, nbuckets)
	}
}

// CopyFrom copies src, reusing this snapshot's arrays. The caller holds the
// Store's lock.
func (h *HistSnap) CopyFrom(src *Hist) {
	h.Present = src.Buckets != nil
	h.Count, h.Sum = src.Count, src.Sum
	h.Buckets = append(h.Buckets[:0], src.Buckets...)
	h.Ex = h.Ex[:0]
	for i := range src.Ex {
		if src.Ex[i].Set {
			h.Ex = append(h.Ex, src.Ex[i])
		}
	}
}

// PutHistPoint writes h into p; the attributes are the caller's.
func PutHistPoint(p pmetric.HistogramDataPoint, h *HistSnap, bounds []float64, start, ts pcommon.Timestamp) {
	p.SetStartTimestamp(start)
	p.SetTimestamp(ts)
	p.SetCount(h.Count)
	p.SetSum(h.Sum)
	p.ExplicitBounds().FromRaw(bounds)
	p.BucketCounts().FromRaw(h.Buckets)
	if len(h.Ex) > 0 {
		p.Exemplars().EnsureCapacity(len(h.Ex))
	}
	for i := range h.Ex {
		PutExemplar(p.Exemplars(), h.Ex[i])
	}
}
