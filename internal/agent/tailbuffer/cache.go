// SPDX-License-Identifier: MIT

package tailbuffer

// The decision cache: a span arriving AFTER its trace was judged follows the remembered
// verdict, which keeps the trace whole.
//
// An entry answers two questions that expire differently:
//
// - "What was the verdict?" is bounded by AGE (decisionCacheTTL). Past it a straggler
//   gets a fresh window, like a new trace.
// - "Which rate budgets did the decision SPEND?" is bounded by the CAPACITY
//   (decisionCacheSize) alone, so that a re-decision does not charge the rateLimiting
//   and composite budgets twice. It must record the spend the evaluator reported
//   (tailsample.Decision.Charged), never the mere fact of a decision: a trace a budget
//   refused paid nothing, and would then be admitted free.
//
// So the map fills to the cap (~10 MB at the default) and evicts the oldest. An evicted
// trace starts a fresh window that DOES re-charge.

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// decisionCache remembers verdicts by trace id. Not safe for concurrent use: it lives
// under Buffer.mu.
//
// Everything is stored BY VALUE and nothing stored holds a pointer, so the garbage
// collector never scans the map, which fills to its cap and stays there.
type decisionCache struct {
	max int
	ttl time.Duration
	m   map[pcommon.TraceID]decision
	// fifo is insertion order, for capacity eviction. A slot is LIVE only while the map
	// entry for its id still carries the slot's seq, so a superseded slot cannot evict
	// a trace's newer verdict.
	fifo []cacheSlot
	head int
	// seq numbers the puts.
	seq uint64
	// base is the clock reading of the first put, the zero point of decision.at. An
	// offset keeps time.Time's monotonic reading: a stepped wall clock must not age
	// every verdict at once.
	base    time.Time
	hasBase bool
}

type decision struct {
	// charged is WHICH rate buckets the deciding evaluation actually SPENT.
	charged tailsample.ChargedMask
	// at is when the verdict was made, as an offset from decisionCache.base.
	at   time.Duration
	seq  uint64
	keep bool
}

// cacheSlot is one FIFO position: the trace and the put that wrote it.
type cacheSlot struct {
	id  pcommon.TraceID
	seq uint64
}

func newDecisionCache(limit int, ttl time.Duration) *decisionCache {
	return &decisionCache{max: limit, ttl: ttl, m: make(map[pcommon.TraceID]decision, min(limit, 1024))}
}

func (c *decisionCache) age(d decision, now time.Time) time.Duration {
	return now.Sub(c.base) - d.at
}

// live reports whether s is still the slot of its trace's current entry.
func (c *decisionCache) live(s cacheSlot) bool {
	d, ok := c.m[s.id]
	return ok && d.seq == s.seq
}

// get returns the remembered verdict, if there is a live one. An entry past the TTL
// answers no but STAYS, because charged still reads it.
func (c *decisionCache) get(id pcommon.TraceID, now time.Time) (keep, ok bool) {
	d, ok := c.m[id]
	if !ok || c.age(d, now) >= c.ttl {
		return false, false
	}
	return d.keep, true
}

// charged reports which rate buckets a remembered decision for this trace SPENT, at any
// age, for the evaluator's Trace.Charged.
func (c *decisionCache) charged(id pcommon.TraceID) tailsample.ChargedMask {
	return c.m[id].charged // a miss is the zero value: spent nothing
}

// put remembers a verdict and what producing it charged, evicting the oldest entry if
// the cache is full.
//
// The charge mask ACCUMULATES over the entry being replaced: a re-decision only checks
// the buckets already paid and reports them unset, so overwriting would forget the
// payment and the trace's THIRD window would pay again.
func (c *decisionCache) put(id pcommon.TraceID, keep bool, charged tailsample.ChargedMask, now time.Time) {
	if !c.hasBase {
		c.base, c.hasBase = now, true
	}
	if old, ok := c.m[id]; ok {
		charged |= old.charged
		// Deleting it retires its FIFO slot, which names old.seq.
		delete(c.m, id)
	}
	if len(c.m) >= c.max {
		c.evict(now)
	}
	c.seq++
	c.m[id] = decision{keep: keep, charged: charged, at: now.Sub(c.base), seq: c.seq}
	c.fifo = append(c.fifo, cacheSlot{id: id, seq: c.seq})
	c.compact()
}

// evict drops the oldest entry to make room. It counts only when the verdict was still
// LIVE: that means the cap is too small for the arrival pattern.
func (c *decisionCache) evict(now time.Time) {
	for c.head < len(c.fifo) {
		s := c.fifo[c.head]
		c.head++
		d, ok := c.m[s.id]
		if !ok || d.seq != s.seq {
			continue // a superseded slot
		}
		delete(c.m, s.id)
		if c.age(d, now) < c.ttl {
			obs.TailSampleCacheEvicted.Inc()
		}
		return
	}
}

// compact keeps the FIFO's memory proportional to the live entries.
func (c *decisionCache) compact() {
	// Drop leading dead slots here too: evict runs only at the cap, so below it
	// re-decisions would grow the FIFO without bound.
	for c.head < len(c.fifo) && !c.live(c.fifo[c.head]) {
		c.head++
	}
	// Dead slots can also sit in the interior. Rebuild once the slice has drifted well
	// past the live set: amortized O(1) per put.
	if len(c.fifo)-c.head > 2*len(c.m)+compactFloor {
		n := 0
		for _, s := range c.fifo[c.head:] {
			if c.live(s) {
				c.fifo[n] = s
				n++
			}
		}
		c.fifo = c.fifo[:n]
		c.head = 0
		return
	}
	if c.head == 0 || c.head < len(c.fifo)/2 {
		return
	}
	n := copy(c.fifo, c.fifo[c.head:])
	c.fifo = c.fifo[:n]
	c.head = 0
}

// compactFloor keeps the rebuild from running constantly on a nearly-empty cache.
const compactFloor = 64

// len reports the entry count (for tests).
func (c *decisionCache) len() int { return len(c.m) }
