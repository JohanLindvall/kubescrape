// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// rateCfg has one rule, which spends a spans-per-second budget: the one policy
// class where deciding a trace twice has a cost.
func rateCfg(perSecond float64) tailsample.Config {
	return tailsample.Config{Policies: []tailsample.PolicyConfig{{
		Name: "rate", Type: tailsample.TypeRateLimiting,
		RateLimiting: &tailsample.RateLimitingConfig{SpansPerSecond: perSecond},
	}}}
}

func manySpans(trace uint64, n int) []spanSpec {
	out := make([]spanSpec, n)
	for i := range out {
		out[i] = spanSpec{trace: trace, span: uint64(i) + 1, end: 10}
	}
	return out
}

// A straggler past the decision cache's TTL has its trace decided a second
// time. That must not spend the rate budget again, or late spans shrink what is
// left for new traces; the new trace at the end would then be dropped.
func TestReDecisionDoesNotRechargeTheRateBudget(t *testing.T) {
	c := &capture{}
	b, clk := newTestBuffer(t, Config{
		Config: rateCfg(20), DecisionWait: "5s", DecisionCacheTTL: "10s",
	}, c)
	ctx := context.Background()

	if err := b.ExportTraces(ctx, payload("checkout", manySpans(1, 10)...)); err != nil {
		t.Fatal(err)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx)

	clk.advance(11 * time.Second)
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 1, span: 99, end: 10})); err != nil {
		t.Fatal(err)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx) // re-decides trace 1 — must CHECK the budget, not spend it

	// A new ten-span trace must still fit the budget.
	if err := b.ExportTraces(ctx, payload("checkout", manySpans(2, 10)...)); err != nil {
		t.Fatal(err)
	}
	clk.advance(6 * time.Second)
	b.Sweep(ctx)

	if got := c.traces()[traceID(2)]; got != 10 {
		t.Fatalf("the new trace exported %d of its 10 spans: a re-decided trace was charged twice and ate its budget", got)
	}
}

// The charge must survive every re-decision. A re-decision only peeks at the
// budget and reports Charged == false, so storing that verbatim would forget
// the payment and bill the trace again at the next straggler.
func TestTheChargeSurvivesEveryReDecision(t *testing.T) {
	c := &capture{}
	b, clk := newTestBuffer(t, Config{
		Config: rateCfg(20), DecisionWait: "5s", DecisionCacheTTL: "1m",
	}, c)
	ctx := context.Background()
	decide := func(specs ...spanSpec) {
		t.Helper()
		if err := b.ExportTraces(ctx, payload("checkout", specs...)); err != nil {
			t.Fatal(err)
		}
		clk.advance(6 * time.Second)
		b.Sweep(ctx)
	}

	decide(manySpans(1, 10)...) // spends 10 of the 20
	if b.cache.charged(traceID(1)) == 0 {
		t.Fatal("the decision that billed the budget is not remembered as charged")
	}
	for window := 2; window <= 3; window++ {
		clk.advance(61 * time.Second) // past the TTL: a straggler opens a fresh window
		decide(spanSpec{trace: 1, span: uint64(window), end: 10})
		if b.cache.charged(traceID(1)) == 0 {
			t.Fatalf("window %d forgot that trace 1 had paid, so window %d charges the budget again", window, window+1)
		}
	}

	decide(manySpans(2, 10)...)
	if got := c.traces()[traceID(2)]; got != 10 {
		t.Fatalf("the new trace exported %d of its 10 spans: a re-decided trace was charged twice and ate its budget", got)
	}
}

// The verdict expires at the TTL, which gives a straggler a fresh window; the
// record of what was billed outlives it, which stops a second charge.
func TestDecisionCacheRemembersTheChargePastTheVerdict(t *testing.T) {
	now := time.Unix(1700000000, 0)
	c := newDecisionCache(10, time.Minute)
	c.put(traceID(1), true, 1, now)

	if keep, ok := c.get(traceID(1), now); !ok || !keep {
		t.Fatal("the verdict should be live immediately after the put")
	}
	later := now.Add(2 * time.Minute)
	if _, ok := c.get(traceID(1), later); ok {
		t.Fatal("an expired verdict must not be applied: past the TTL a straggler is a new trace")
	}
	if c.charged(traceID(1)) == 0 {
		t.Fatal("the cache forgot this trace had paid, so the re-decision will charge the rate budget a second time")
	}
	if c.charged(traceID(2)) != 0 {
		t.Fatal("a trace never decided reads as charged")
	}
}

// Evicting under the size cap is counted only when it takes a live verdict.
// Counting expired ones would signal "your cap is too small" in every steady
// state.
func TestOnlyLiveVerdictEvictionsAreCounted(t *testing.T) {
	now := time.Unix(1700000000, 0)
	c := newDecisionCache(2, time.Minute)

	before := obs.TailSampleCacheEvicted.Value()
	c.put(traceID(1), true, 1, now)
	c.put(traceID(2), true, 1, now)
	c.put(traceID(3), true, 1, now) // evicts trace 1, whose verdict is still live
	if got := obs.TailSampleCacheEvicted.Value() - before; got != 1 {
		t.Fatalf("evicting a live verdict counted %v times, want 1", got)
	}
	if _, ok := c.m[traceID(1)]; ok {
		t.Fatal("the evicted trace is still remembered")
	}

	// Let everything age out, then evict again.
	old := now.Add(2 * time.Minute)
	before = obs.TailSampleCacheEvicted.Value()
	c.put(traceID(4), true, 1, old)
	c.put(traceID(5), true, 1, old)
	if got := obs.TailSampleCacheEvicted.Value() - before; got != 0 {
		t.Fatalf("reclaiming expired tombstones counted %v evictions, want 0", got)
	}
}

// Entries outlive their verdicts, so decisionCacheSize is the only bound on the
// map.
func TestDecisionCacheStaysBounded(t *testing.T) {
	now := time.Unix(1700000000, 0)
	c := newDecisionCache(8, time.Minute)
	for i := range 1000 {
		c.put(traceID(uint64(i)), i%2 == 0, 1, now.Add(time.Duration(i)*time.Millisecond))
	}
	if c.len() > 8 {
		t.Fatalf("cache holds %d entries, above its cap of 8", c.len())
	}
	if len(c.fifo) > 32 {
		t.Fatalf("the eviction FIFO grew to %d slots for a cap of 8", len(c.fifo))
	}
}

// Re-deciding a trace must not grow the FIFO: evict, which advances its head,
// runs only once the map is at its cap.
func TestDecisionCacheFIFODoesNotGrowUnbounded(t *testing.T) {
	c := newDecisionCache(1024, time.Hour)
	now := time.Now()
	var id pcommon.TraceID
	id[0] = 1
	// Far more re-decisions than the cap over a few traces, so evict never
	// runs.
	for i := range 100000 {
		id[1] = byte(i % 8)
		c.put(id, true, 1, now)
	}
	if got := c.len(); got > 8 {
		t.Fatalf("map holds %d entries, want <= 8", got)
	}
	if got := len(c.fifo); got > 2*c.len()+compactFloor+8 {
		t.Errorf("fifo holds %d slots for %d live entries — it is not being compacted", got, c.len())
	}
}

// A decision the rate policy refused spent nothing, so the trace must not be
// remembered as charged: its next window would only peek at the budget, and the
// spans it admits would never be billed. A new trace at the end shows whether
// the re-decision spent its token.
func TestARefusedDecisionIsNotRememberedAsCharged(t *testing.T) {
	c := &capture{}
	// The bucket holds 10 tokens and runs on real time, which a test cannot
	// inject. The test takes under a millisecond, so refill is negligible
	// against margins of a whole token.
	b, clk := newTestBuffer(t, Config{
		Config: rateCfg(10), DecisionWait: "5s", DecisionCacheTTL: "10s",
	}, c)
	ctx := context.Background()
	decide := func(specs ...spanSpec) {
		t.Helper()
		if err := b.ExportTraces(ctx, payload("checkout", specs...)); err != nil {
			t.Fatal(err)
		}
		clk.advance(6 * time.Second)
		b.Sweep(ctx)
	}

	decide(manySpans(1, 8)...) // spends 8 of the 10
	if b.cache.charged(traceID(1)) == 0 {
		t.Fatal("the decision that billed the budget is not remembered as charged")
	}

	decide(manySpans(2, 6)...) // refused: 6 > the 2 tokens left, and nothing is spent
	if got := c.traces()[traceID(2)]; got != 0 {
		t.Fatalf("the over-budget trace exported %d spans", got)
	}
	if b.cache.charged(traceID(2)) != 0 {
		t.Fatal("a trace the rate policy REFUSED is remembered as charged, so its next window admits spans nothing ever billed")
	}

	// Past the TTL a straggler opens a fresh window for trace 2. It fits the
	// two remaining tokens and must spend one.
	clk.advance(11 * time.Second)
	decide(spanSpec{trace: 2, span: 99, end: 10})
	if got := c.traces()[traceID(2)]; got != 1 {
		t.Fatalf("the straggler exported %d spans, want 1", got)
	}

	decide(manySpans(3, 2)...)
	if got := c.traces()[traceID(3)]; got != 0 {
		t.Fatalf("a new trace exported %d spans on a budget the re-decision was supposed to have spent", got)
	}
}
