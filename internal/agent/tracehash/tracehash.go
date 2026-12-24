// SPDX-License-Identifier: MIT

// Package tracehash owns the trace-ID sampling arithmetic shared by the head
// sampler (agent/tracesample) and the tail sampler's probabilistic policy
// (agent/tailsample), plus the token bucket behind both spans/second caps.
//
// Both stages hash the trace id unsalted and compare it against the same
// threshold arithmetic, so they nest rather than compound: a 50% tail policy
// keeps exactly the traces a 0.5 head sampler passed. A trace also decides the
// same way on every shard, retry and restart, so it is never split.
//
// Changing the hash re-rolls which traces are kept, so during a rollout a trace
// judged by both functions can be split between shards.
//
// agent/servicegraph's ring.TokenFor must not use this hash: it places spans
// where Tempo's ring would, and must not correlate with the keep decision.
package tracehash

import (
	"encoding/binary"
	"math"

	"github.com/JohanLindvall/haste/rapidhash"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Threshold converts a keep fraction in [0,1] into the threshold Keep compares
// against. Percentages must be passed as pct/100, so that float rounding gives a
// 50 tail policy and a 0.5 head probability the same threshold.
func Threshold(fraction float64) uint64 {
	if fraction >= 1 {
		return math.MaxUint64
	}
	return uint64(fraction * float64(math.MaxUint64))
}

// Keep reports the sampling decision for a trace id against a Threshold. The id
// is hashed because senders' ids are not always random. Sum64Uint128 equals
// Sum64(id[:]) but takes the id in registers; this runs per span.
func Keep(id pcommon.TraceID, threshold uint64) bool {
	if threshold == math.MaxUint64 {
		// Only skips the hash; keepHash repeats the rule.
		return true
	}
	lo := binary.LittleEndian.Uint64(id[0:8])
	hi := binary.LittleEndian.Uint64(id[8:16])
	return keepHash(rapidhash.Sum64Uint128(lo, hi), threshold)
}

// keepHash keeps everything at a threshold of MaxUint64: the strict comparison
// alone would drop the one hash equal to it. It is separate so that a test can
// pass that hash directly.
func keepHash(h, threshold uint64) bool {
	return threshold == math.MaxUint64 || h < threshold
}
