// SPDX-License-Identifier: MIT

package tailsample

import (
	"testing"
	"time"
)

func nSpans(id byte, n int) Trace {
	defs := make([]spanDef, n)
	for i := range defs {
		defs[i] = spanDef{start: 0, end: 1}
	}
	return mkTrace(id, nil, defs...)
}

// charged marks every bucket already-charged, so it does not depend on bucket
// allocation order.
func charged(tr Trace) Trace { tr.Charged = ^ChargedMask(0); return tr }

func rateEvaluator(t *testing.T, perSecond float64) *Evaluator {
	t.Helper()
	ev, err := New(Config{Policies: []PolicyConfig{{
		Name: "rate", Type: TypeRateLimiting,
		RateLimiting: &RateLimitingConfig{SpansPerSecond: perSecond},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

// A re-decided trace must not pay the spans/second budget again: its spans were
// already counted, and a second charge would drop the next new trace.
func TestChargedReDecisionDoesNotSpendTheBudget(t *testing.T) {
	t.Parallel()
	ev := rateEvaluator(t, 20) // burst 20

	first := ev.Decide(nSpans(1, 10))
	if !first.Sampled || first.Policy != "rate" {
		t.Fatalf("first decision: %+v", first)
	}

	again := ev.Decide(charged(nSpans(1, 10)))
	if !again.Sampled || again.Policy != "rate" {
		t.Fatalf("the re-decision must still be attributed to the policy that fits: %+v", again)
	}

	// An unrelated trace still has the budget it was owed.
	other := ev.Decide(nSpans(2, 10))
	if !other.Sampled {
		t.Fatal("a new trace was dropped because a re-decided trace was charged twice")
	}
}

// Charged skips the spend, not the check: it cannot smuggle a trace past the cap.
func TestChargedStillRespectsTheBudget(t *testing.T) {
	t.Parallel()
	ev := rateEvaluator(t, 10) // burst 10
	if d := ev.Decide(nSpans(1, 10)); !d.Sampled {
		t.Fatal("first trace should fit the whole burst")
	}
	if d := ev.Decide(charged(nSpans(1, 10))); d.Sampled {
		t.Fatal("a charged re-decision was admitted against an empty bucket")
	}
}

func TestChargedReDecisionDoesNotSpendACompositeBudget(t *testing.T) {
	t.Parallel()
	ev, err := New(Config{Policies: []PolicyConfig{{
		Name: "comp", Type: TypeComposite,
		Composite: &CompositeConfig{
			MaxTotalSpansPerSecond: 20,
			SubPolicies: []PolicyConfig{
				{Name: "all", Type: TypeAlwaysSample},
			},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if d := ev.Decide(nSpans(1, 10)); !d.Sampled {
		t.Fatalf("first: %+v", d)
	}
	if d := ev.Decide(charged(nSpans(1, 10))); !d.Sampled {
		t.Fatalf("charged re-decision: %+v", d)
	}
	if d := ev.Decide(nSpans(2, 10)); !d.Sampled {
		t.Fatal("a new trace was dropped because a re-decided trace was charged twice against the composite budget")
	}
}

// The charge memory is per bucket. With one shared bit, a composite whose first
// sub-policy refused the trace and whose second admitted it would let the
// re-decision peek the first's refilled bucket and admit the trace free.
func TestChargedIsPerBucket(t *testing.T) {
	t.Parallel()
	ev, err := New(Config{Policies: []PolicyConfig{{
		Name: "comp", Type: TypeComposite,
		Composite: &CompositeConfig{
			MaxTotalSpansPerSecond: 20, // 10 per sub
			SubPolicies: []PolicyConfig{
				{Name: "x", Type: TypeAlwaysSample},
				{Name: "y", Type: TypeAlwaysSample},
			},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0)
	fixedClock(ev, &now)

	if d := ev.Decide(nSpans(1, 10)); d.Policy != "comp/x" {
		t.Fatalf("first trace should spend x's whole share: %+v", d)
	}
	second := ev.Decide(nSpans(2, 10)) // x empty → y admits, spends y's bucket only
	if second.Policy != "comp/y" || second.Charged == 0 {
		t.Fatalf("second trace should fall through to y and bill it: %+v", second)
	}

	// A re-decision after x's bucket refilled. This trace only paid y, so x must
	// charge, not peek.
	now = now.Add(time.Second)
	re := nSpans(2, 10)
	re.Charged = second.Charged
	d := ev.Decide(re)
	if !d.Sampled || d.Policy != "comp/x" {
		t.Fatalf("re-decision: %+v", d)
	}
	if d.Charged == 0 {
		t.Fatal("the re-decision admitted through a bucket the trace never paid without billing it")
	}
	// The spend is real: the next trace no longer finds x's budget.
	if next := ev.Decide(nSpans(3, 10)); next.Policy == "comp/x" {
		t.Fatal("x's budget survived the re-decision — it was peeked, not charged")
	}
}

// Decision.Charged reports the spend, not the fact of a decision. A refusal
// deducted nothing; reported as charged, the re-decision would peek a budget the
// trace never paid.
func TestDecisionReportsWhetherItSpentTheBudget(t *testing.T) {
	t.Parallel()
	ev := rateEvaluator(t, 10) // burst 10
	now := time.Unix(1700000000, 0)
	fixedClock(ev, &now)

	if d := ev.Decide(nSpans(1, 8)); !d.Sampled || d.Charged == 0 {
		t.Fatalf("the decision that spent 8 of the 10 tokens: %+v", d)
	}
	refused := ev.Decide(nSpans(2, 6)) // 6 > the 2 tokens left
	if refused.Sampled {
		t.Fatalf("the trace was admitted over its budget: %+v", refused)
	}
	if refused.Charged != 0 {
		t.Fatal("a refused rateLimiting decision reported a charge it never made")
	}

	// Nothing was billed, so the re-decision must bill.
	straggler := nSpans(2, 1)
	straggler.Charged = refused.Charged
	again := ev.Decide(straggler)
	if !again.Sampled || again.Charged == 0 {
		t.Fatalf("the re-decision of a trace that never paid: %+v", again)
	}
	if d := ev.Decide(nSpans(3, 2)); d.Sampled {
		t.Fatal("a new trace was admitted on the token the re-decision was supposed to have spent")
	}
}

// A decision that did bill reports it, and its re-decision spends nothing.
func TestAChargedReDecisionReportsNoFurtherSpend(t *testing.T) {
	t.Parallel()
	ev := rateEvaluator(t, 20)
	first := ev.Decide(nSpans(1, 10))
	if first.Charged == 0 {
		t.Fatal("the first decision billed the budget but did not say so")
	}
	redecide := nSpans(1, 10)
	redecide.Charged = first.Charged
	again := ev.Decide(redecide)
	if !again.Sampled {
		t.Fatalf("re-decision: %+v", again)
	}
	if again.Charged != 0 {
		t.Fatal("a re-decision that only PEEKED the budget reported a spend, so the trace would be billed again on the next window")
	}
}
