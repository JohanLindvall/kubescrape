// SPDX-License-Identifier: MIT

package servicegraph

// The shard ring decides which shard owns a trace. The key must be the trace id,
// the one thing a client span and its server span always agree on, and every shard
// must compute the same owner without coordination.

import (
	"cmp"
	"slices"
	"sort"
)

// DefaultTokensPerShard is how many virtual tokens each shard places on the
// circle. It is higher than Tempo's 128 because the tier is small and its tokens
// are fixed, so an uneven draw is permanent: 128 tokens gave 12-35% between the
// lightest and heaviest shard, 1024 gives 3-9%, for 8 bytes per token.
const DefaultTokensPerShard = 1024

// FNV-1 32-bit parameters (not FNV-1a: the multiply comes first). Spelled out
// because hash.Hash32 would allocate on the per-span path.
const (
	fnvOffset32 = 2166136261
	fnvPrime32  = 16777619
)

// TokenFor is Grafana Tempo's util.TokenFor: FNV-1 32-bit over the tenant bytes
// followed by the trace-id bytes. It must stay identical to Tempo's, so that
// traces are distributed as they would be there. Ring.Owner passes no tenant.
func TokenFor(tenant string, traceID []byte) uint32 {
	h := uint32(fnvOffset32)
	for i := 0; i < len(tenant); i++ {
		h *= fnvPrime32
		h ^= uint32(tenant[i])
	}
	for _, c := range traceID {
		h *= fnvPrime32
		h ^= uint32(c)
	}
	return h
}

// Ring maps a trace id to the shard that owns it: the first token at or after the
// key's hash, clockwise and wrapping. There is one owner per trace; the pairing
// state is in memory, so a replica would double the wire cost for little.
//
// Unlike Tempo, which gossips random tokens, each shard's tokens are derived from
// its name, so every shard computes the same ring from the same config. Two shards
// that disagree split traces silently. Changing the derivation (shardTokens,
// mix32, fnv1a32, DefaultTokensPerShard) causes that for the length of a rolling
// update; TestRingDerivationKnownAnswers pins it.
//
// Membership follows the config, not liveness. A dead shard keeps its arc, and
// pushes touching it fail until it returns (see Reshard). Handing the arc to a
// neighbour would, on every restart, break all in-flight pairs and tail-sampled
// traces on both shards. Adding or removing a shard moves about 1/N of the keys.
type Ring struct {
	shards []string // sorted, deduplicated
	tokens []uint32 // ascending, deduplicated
	owner  []int32  // owner[i] indexes shards, for tokens[i]
}

// NewRing builds the ring for shards. Input order must not matter: two agents
// disagreeing about the ring silently split traces. Empty names are ignored, and
// tokensPerShard <= 0 takes DefaultTokensPerShard. With no shards, Owner is always
// "".
func NewRing(shards []string, tokensPerShard int) *Ring {
	if tokensPerShard <= 0 {
		tokensPerShard = DefaultTokensPerShard
	}
	names := append([]string(nil), shards...)
	slices.Sort(names)
	names = dedupeStrings(names)
	r := &Ring{shards: names}
	if len(names) == 0 {
		return r
	}
	type entry struct {
		token uint32
		owner int32
	}
	all := make([]entry, 0, len(names)*tokensPerShard)
	for i, name := range names {
		for _, t := range shardTokens(name, tokensPerShard) {
			all = append(all, entry{token: t, owner: int32(i)})
		}
	}
	// Token collisions are broken by shard name, so every shard builds the same
	// ring, and the duplicate is dropped so that the binary search has one answer.
	slices.SortFunc(all, func(a, b entry) int {
		return cmp.Or(cmp.Compare(a.token, b.token), cmp.Compare(a.owner, b.owner))
	})
	r.tokens = make([]uint32, 0, len(all))
	r.owner = make([]int32, 0, len(all))
	for i, e := range all {
		if i > 0 && e.token == all[i-1].token {
			continue
		}
		r.tokens = append(r.tokens, e.token)
		r.owner = append(r.owner, e.owner)
	}
	return r
}

// Owner returns the shard owning traceID, or "" when the ring is empty.
func (r *Ring) Owner(traceID []byte) string {
	return r.OwnerForTenant("", traceID)
}

// OwnerForTenant is Owner under Tempo's tenant-qualified key (see TokenFor).
func (r *Ring) OwnerForTenant(tenant string, traceID []byte) string {
	if len(r.tokens) == 0 {
		return ""
	}
	return r.shards[r.owner[r.index(TokenFor(tenant, traceID))]]
}

// index is the ring position owning key: the first token >= key, wrapping. It runs
// per span. Do not switch to slices.BinarySearch without measuring: it was 8.7%
// slower.
func (r *Ring) index(key uint32) int {
	i := sort.Search(len(r.tokens), func(i int) bool { return r.tokens[i] >= key })
	if i == len(r.tokens) {
		return 0 // wrapped past the largest token
	}
	return i
}

// Shards returns the ring's shard names, sorted and deduplicated.
func (r *Ring) Shards() []string {
	return append([]string(nil), r.shards...)
}

// Ownership reports the exact fraction of the key space each shard owns, summing
// to 1. Only tests call it.
func (r *Ring) Ownership() map[string]float64 {
	out := make(map[string]float64, len(r.shards))
	for _, s := range r.shards {
		out[s] = 0
	}
	n := len(r.tokens)
	if n == 0 {
		return out
	}
	const space = float64(1 << 32)
	if n == 1 {
		out[r.shards[r.owner[0]]] = 1
		return out
	}
	for i := range n {
		prev := r.tokens[(i-1+n)%n]
		// Token i owns (tokens[i-1], tokens[i]]; the subtraction wraps for i=0.
		arc := uint64(r.tokens[i] - prev)
		out[r.shards[r.owner[i]]] += float64(arc) / space
	}
	return out
}

// shardTokens derives a shard's virtual tokens from its name alone: a SplitMix32
// stream seeded with a hash of the name. Hashing name+index instead would give
// correlated tokens and clustered arcs.
func shardTokens(name string, n int) []uint32 {
	state := fnv1a32(name)
	out := make([]uint32, n)
	for i := range out {
		state += 0x9e3779b9 // SplitMix32's golden-ratio increment
		out[i] = mix32(state)
	}
	return out
}

// mix32 is SplitMix32's finalizer.
func mix32(z uint32) uint32 {
	z ^= z >> 16
	z *= 0x21f0aaad
	z ^= z >> 15
	z *= 0x735a2d97
	z ^= z >> 15
	return z
}

// fnv1a32 seeds the token stream; unlike TokenFor it need not match Tempo.
func fnv1a32(s string) uint32 {
	h := uint32(fnvOffset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= fnvPrime32
	}
	return h
}

func dedupeStrings(sorted []string) []string {
	out := sorted[:0]
	for i, s := range sorted {
		if s == "" || (i > 0 && s == sorted[i-1]) {
			continue
		}
		out = append(out, s)
	}
	return out
}
