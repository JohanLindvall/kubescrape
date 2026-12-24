// SPDX-License-Identifier: MIT

package servicegraph

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"testing"
)

// randTraceIDs builds n pseudo-random trace ids from a fixed seed, so the
// statistical assertions are deterministic.
func randTraceIDs(n int) [][]byte {
	rng := rand.New(rand.NewPCG(0x5eed, 0xf00d))
	out := make([][]byte, n)
	for i := range out {
		id := make([]byte, 16)
		hi, lo := rng.Uint64(), rng.Uint64()
		for b := range 8 {
			id[b] = byte(hi >> (8 * b))
			id[8+b] = byte(lo >> (8 * b))
		}
		out[i] = id
	}
	return out
}

func shardNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("kubescrape-servicegraph-%d", i)
	}
	return out
}

// TokenFor must match Tempo's hash, which is hash/fnv's New32. FNV-1a would
// distribute just as well, so only this test would notice the slip.
func TestTokenForMatchesStdlib(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range 1000 {
		id := make([]byte, 16)
		for j := range id {
			id[j] = byte(rng.Uint32())
		}
		tenant := ""
		if i%3 == 0 {
			tenant = fmt.Sprintf("tenant-%d", i)
		}
		h := fnv.New32()
		_, _ = h.Write([]byte(tenant))
		_, _ = h.Write(id)
		if got, want := TokenFor(tenant, id), h.Sum32(); got != want {
			t.Fatalf("TokenFor(%q, %x) = %d, hash/fnv New32 = %d", tenant, id, got, want)
		}
	}
	// A known answer, so changing the constants cannot break both sides identically.
	if got := TokenFor("", nil); got != fnvOffset32 {
		t.Fatalf("TokenFor(\"\", nil) = %d, want the FNV offset basis %d", got, uint32(fnvOffset32))
	}
}

// The token derivation is a cross-version contract: if old and new binaries place
// tokens differently, the halves of a request land on two owners for as long as a
// rollout lasts. The other ring tests compare rings built by one binary and cannot
// catch that. Changing these literals is a wire change.
func TestRingDerivationKnownAnswers(t *testing.T) {
	want := []uint32{0x06921e15, 0xfbe3b7df, 0x51aaec8e, 0xf70df6b0}
	if got := shardTokens("kubescrape-servicegraph-0", 4); !slices.Equal(got, want) {
		t.Fatalf("shardTokens(kubescrape-servicegraph-0, 4) = %#x, want %#x: the token derivation changed, which re-routes traces across a rollout", got, want)
	}

	owners := []int{1, 1, 2, 0, 1, 0, 0, 0, 2, 1, 0, 1, 0, 0, 2, 2}
	r := NewRing(shardNames(3), 0) // DefaultTokensPerShard is part of what is pinned
	for i, w := range owners {
		id := make([]byte, 16)
		for j := range id {
			id[j] = byte(i*31 + j*7)
		}
		if got, want := r.Owner(id), fmt.Sprintf("kubescrape-servicegraph-%d", w); got != want {
			t.Errorf("trace id %x is owned by %s, want %s: the ring derivation changed, which re-routes traces across a rollout", id, got, want)
		}
	}
}

// Rings built from differently ordered name lists must agree, or two shards would
// send the halves of one request to different owners and no edge would form.
func TestOwnerStable(t *testing.T) {
	names := shardNames(8)
	a := NewRing(names, 0)
	shuffled := append([]string(nil), names...)
	rand.New(rand.NewPCG(7, 7)).Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})
	// Nor may duplicates or an empty entry perturb the ring: a rendered config
	// can repeat a name.
	shuffled = append(shuffled, shuffled[0], "")
	b := NewRing(shuffled, 0)

	for _, id := range randTraceIDs(10000) {
		o1, o2 := a.Owner(id), b.Owner(id)
		if o1 != o2 {
			t.Fatalf("ring order changed ownership of %x: %q vs %q", id, o1, o2)
		}
		if o1 != a.Owner(id) {
			t.Fatalf("Owner is not deterministic for %x", id)
		}
	}
}

func TestEmptyRing(t *testing.T) {
	r := NewRing(nil, 0)
	if got := r.Owner([]byte{1, 2, 3}); got != "" {
		t.Fatalf("empty ring Owner = %q, want \"\"", got)
	}
	if len(r.Shards()) != 0 {
		t.Fatalf("empty ring has shards %v", r.Shards())
	}
	// One shard owns everything (the n == 1 wrap case).
	one := NewRing([]string{"only"}, 1)
	if got := one.Ownership()["only"]; got != 1 {
		t.Fatalf("single-token ring ownership = %v, want 1", got)
	}
	if got := one.Owner([]byte{9}); got != "only" {
		t.Fatalf("single shard Owner = %q", got)
	}
}

// Checks both the exact arc ownership and an actual draw of trace ids.
func TestDistribution(t *testing.T) {
	const (
		shards    = 8
		samples   = 100_000
		tolerance = 0.15 // +/-15% of the uniform share
	)
	r := NewRing(shardNames(shards), 0)

	uniform := 1.0 / shards
	for name, frac := range r.Ownership() {
		if dev := (frac - uniform) / uniform; dev < -tolerance || dev > tolerance {
			t.Errorf("arc ownership of %s = %.4f (%.1f%% off uniform %.4f)", name, frac, dev*100, uniform)
		}
	}

	counts := make(map[string]int, shards)
	for _, id := range randTraceIDs(samples) {
		counts[r.Owner(id)]++
	}
	if len(counts) != shards {
		t.Fatalf("only %d of %d shards received traces", len(counts), shards)
	}
	expect := float64(samples) / shards
	for name, n := range counts {
		dev := (float64(n) - expect) / expect
		t.Logf("%s: %d spans (%.1f%% off uniform)", name, n, dev*100)
		if dev < -tolerance || dev > tolerance {
			t.Errorf("shard %s got %d of %d traces (%.1f%% off uniform %.0f)", name, n, samples, dev*100, expect)
		}
	}
}

// Growing from N to N+1 shards must move about 1/(N+1) of the keys. Modulo sharding
// would move nearly all of them and orphan every in-flight half-edge.
func TestScaleMovesOneOverN(t *testing.T) {
	const n = 8
	before := NewRing(shardNames(n), 0)
	after := NewRing(shardNames(n+1), 0)

	ids := randTraceIDs(100_000)
	moved, movedToNew := 0, 0
	newShard := fmt.Sprintf("kubescrape-servicegraph-%d", n)
	for _, id := range ids {
		o1, o2 := before.Owner(id), after.Owner(id)
		if o1 == o2 {
			continue
		}
		moved++
		if o2 == newShard {
			movedToNew++
		}
	}
	frac := float64(moved) / float64(len(ids))
	want := 1.0 / float64(n+1)
	t.Logf("scaling %d -> %d moved %.2f%% of keys (ideal %.2f%%)", n, n+1, frac*100, want*100)
	if frac < want*0.7 || frac > want*1.3 {
		t.Errorf("scaling moved %.3f of keys, want ~%.3f (1/N)", frac, want)
	}
	// Consistent hashing never reshuffles keys between incumbents.
	if movedToNew != moved {
		t.Errorf("%d of %d moved keys went somewhere other than the new shard", moved-movedToNew, moved)
	}
}

// Why the default is not Cortex's 128: more tokens means less skew, and the default
// must be on the flat part of that curve for a single-digit shard count.
func TestTokensPerShardTightensDistribution(t *testing.T) {
	names := shardNames(4)
	spread := func(tokens int) float64 {
		r := NewRing(names, tokens)
		lo, hi := 1.0, 0.0
		for _, f := range r.Ownership() {
			lo, hi = min(lo, f), max(hi, f)
		}
		return hi - lo
	}
	few, many := spread(16), spread(DefaultTokensPerShard)
	t.Logf("ownership spread: 16 tokens/shard = %.4f, %d tokens/shard = %.4f", few, DefaultTokensPerShard, many)
	if many >= few {
		t.Errorf("more tokens did not tighten the distribution: %v vs %v", many, few)
	}
	if many > 0.05 {
		t.Errorf("default tokens/shard leaves a %.3f ownership spread over 4 shards", many)
	}
}

func BenchmarkOwner(b *testing.B) {
	r := NewRing(shardNames(8), 0)
	ids := randTraceIDs(1024)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		_ = r.Owner(ids[i&1023])
		i++
	}
}

// Ownership reports the exact fraction of the key space each shard owns, summing
// to 1.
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
