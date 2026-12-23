// SPDX-License-Identifier: MIT

package attrs

import (
	"sync"
	"sync/atomic"
)

// genCache is a two-generation cache keyed by a string, for values that cost far
// more to compute than to look up.
//
// At the cap it evicts and never refuses to admit: refusing would recompute on
// every call once the working set exceeds the cap. The current generation becomes
// the previous one, and a hit there is promoted, so entries in use survive a
// rotation and memory stays bounded at 2x the cap.
//
// Where entries differ widely in size a count does not bound memory, so
// newWeightedGenCache adds a weight budget: a generation rotates at whichever it
// reaches first.
//
// Hits in the current generation are lock-free. A nil *genCache is a no-op cache.
type genCache[V any] struct {
	mu   sync.Mutex
	cur  atomic.Pointer[sync.Map]
	prev atomic.Pointer[sync.Map]
	n    int // entries admitted into cur; guarded by mu
	max  int
	// weigh, when set, is an entry's cost against maxWeight; w is the weight
	// admitted into cur (guarded by mu).
	weigh     func(V) int
	w         int
	maxWeight int
}

func newGenCache[V any](limit int) *genCache[V] {
	c := &genCache[V]{max: limit}
	c.cur.Store(&sync.Map{})
	return c
}

// newWeightedGenCache is newGenCache that also rotates once the weight admitted into
// the current generation reaches maxWeight.
func newWeightedGenCache[V any](limit, maxWeight int, weigh func(V) int) *genCache[V] {
	c := newGenCache[V](limit)
	c.weigh, c.maxWeight = weigh, maxWeight
	return c
}

// load returns a cached value, promoting a hit in the previous generation.
func (c *genCache[V]) load(key string) (V, bool) {
	var zero V
	if c == nil {
		return zero, false
	}
	if v, ok := c.cur.Load().Load(key); ok {
		return v.(V), true
	}
	if prev := c.prev.Load(); prev != nil {
		if v, ok := prev.Load(key); ok {
			val := v.(V)
			c.store(key, val)
			return val, true
		}
	}
	return zero, false
}

// store admits key, rotating generations at the cap.
func (c *genCache[V]) store(key string, v V) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.cur.Load()
	if _, loaded := cur.LoadOrStore(key, v); loaded {
		return
	}
	c.n++
	if c.weigh != nil {
		c.w += c.weigh(v)
	}
	if c.n >= c.max || (c.weigh != nil && c.w >= c.maxWeight) {
		c.prev.Store(cur)
		c.cur.Store(&sync.Map{})
		c.n, c.w = 0, 0
	}
}
