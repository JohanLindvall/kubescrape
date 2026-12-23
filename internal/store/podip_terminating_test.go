// SPDX-License-Identifier: MIT

package store

// The pod-IP index's precedence where a terminating pod is involved, on the claim
// path and on promotion. Acquisition order (ipSeq) decides and the terminating bit
// does not: an address is held until the sandbox is torn down.
//
// Only a terminating pod with the higher ipSeq tells this from a
// live-beats-terminating rule, so the claim path and promotion each have such a
// case. Getting it wrong is silent: lookups name the wrong pod, and noteContested
// skips claims with a terminating side.

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// A draining holder keeps its address against an earlier acquirer that is merely
// re-asserting. The hand-off comes with the drainer's deletion, via promotion.
func TestADrainingHolderKeepsItsAddressUntilItIsReleased(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(runningPod("stale-uid", "stale", "1", "10.0.0.5", tOld))     // acquires first: seq 1
	s.UpsertPod(runningPod("drain-uid", "drain", "1", "10.0.0.5", tOld))     // later acquisition: holds it
	s.UpsertPod(terminatingPod("drain-uid", "drain", "2", "10.0.0.5", tOld)) // now draining, still seq 2

	// Same address, so a re-assert: its ipSeq does not move.
	s.UpsertPod(runningPod("stale-uid", "stale", "2", "10.0.0.5", tOld))

	np, ok := s.GetPodByIP("10.0.0.5")
	if !ok || np.Pod.Name != "drain" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want drain: a draining pod still holds its address until its "+
			"sandbox is torn down, so an earlier acquirer re-asserting must not take it back", np.Pod.Name, ok)
	}

	s.DeletePod(types.UID("drain-uid"))
	np, ok = s.GetPodByIP("10.0.0.5")
	if !ok || np.Pod.Name != "stale" {
		t.Fatalf("GetPodByIP = %q (ok=%v) after the holder was deleted, want stale: the surviving "+
			"claimant must be promoted", np.Pod.Name, ok)
	}
}

// The mirror: a drained pod's status updates carry the recycled IP for its whole
// grace period and must not take it back from the later acquirer.
func TestTerminatingClaimantDoesNotStealFromTheLaterAcquirer(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(runningPod("drain-uid", "drain", "1", "10.0.0.5", tOld))     // acquires first: seq 1
	s.UpsertPod(runningPod("live-uid", "live", "1", "10.0.0.5", tOld))       // later acquisition: holds it
	s.UpsertPod(terminatingPod("drain-uid", "drain", "2", "10.0.0.5", tOld)) // draining, keeps seq 1

	np, ok := s.GetPodByIP("10.0.0.5")
	if !ok || np.Pod.Name != "live" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want live: a terminating pod re-asserting a recycled "+
			"address must yield to the later acquirer", np.Pod.Name, ok)
	}
}

// A pod that acquires an address a drainer is holding takes it. That is an
// ordinary release, so noteContested must not count it.
func TestALaterAcquisitionTakesTheAddressFromADrainer(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(runningPod("drain-uid", "drain", "1", "10.0.0.5", tOld))     // seq 1: holds it
	s.UpsertPod(terminatingPod("drain-uid", "drain", "2", "10.0.0.5", tOld)) // draining
	// Scheduled later and handed the drainer's address: seq 2.
	s.UpsertPod(runningPod("next-uid", "next", "1", "", tOld))
	s.UpsertPod(runningPod("next-uid", "next", "2", "10.0.0.5", tOld))

	np, ok := s.GetPodByIP("10.0.0.5")
	if !ok || np.Pod.Name != "next" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want next: a genuine later acquisition must take the "+
			"address from a drainer", np.Pod.Name, ok)
	}
	if got := s.ContestedPodIPs(); got != 0 {
		t.Fatalf("ContestedPodIPs = %d, want 0: a hand-off from a terminating holder is the ordinary "+
			"release, not a window in which a peer-IP lookup could have been wrong", got)
	}
}

// Promotion applies the same precedence: the later acquirer wins even when it is
// draining, and its own deletion promotes again.
func TestPromotionPrefersTheLaterAcquirerEvenWhenItIsDraining(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(runningPod("stale-uid", "stale", "1", "10.0.0.9", tOld))     // seq 1
	s.UpsertPod(runningPod("drain-uid", "drain", "1", "10.0.0.9", tOld))     // seq 2
	s.UpsertPod(runningPod("owner-uid", "owner", "1", "10.0.0.9", tOld))     // seq 3: holds it
	s.UpsertPod(terminatingPod("drain-uid", "drain", "2", "10.0.0.9", tOld)) // draining, keeps seq 2

	// The survivors are a live seq-1 claimant and a draining seq-2 one.
	s.DeletePod(types.UID("owner-uid"))

	np, ok := s.GetPodByIP("10.0.0.9")
	if !ok {
		t.Fatal("the address resolves to nothing after its holder was deleted")
	}
	if np.Pod.Name != "drain" {
		t.Fatalf("promoted %q, want drain: promotion must follow the claim path's precedence — the "+
			"later acquisition, whether or not that pod is draining", np.Pod.Name)
	}

	// Preferring the drainer strands nothing: its deletion promotes the last
	// claimant.
	s.DeletePod(types.UID("drain-uid"))
	if np, ok := s.GetPodByIP("10.0.0.9"); !ok || np.Pod.Name != "stale" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want stale: the surviving claimant must be promoted",
			np.Pod.Name, ok)
	}
}

// The initial LIST delivers pods in name order, so ipSeq minted there is not
// acquisition evidence. A drainer first seen in it therefore carries no sequence,
// and the live claimant holds the address in both orders.
func TestStartupListOrderDoesNotHandTheAddressToAStaleDrainer(t *testing.T) {
	for _, liveFirst := range []bool{true, false} {
		s := New(time.Minute)
		live := func() { s.UpsertPod(runningPod("live-uid", "a-live", "1", "10.0.0.5", tOld)) }
		drain := func() { s.UpsertPod(terminatingPod("drain-uid", "z-drain", "1", "10.0.0.5", tOld)) }
		if liveFirst {
			live()
			drain()
		} else {
			drain()
			live()
		}
		s.UpsertPod(terminatingPod("drain-uid", "z-drain", "2", "10.0.0.5", tOld))

		np, ok := s.GetPodByIP("10.0.0.5")
		if !ok || np.Pod.Name != "a-live" {
			t.Fatalf("liveFirst=%v: GetPodByIP = %q (ok=%v), want a-live: a pod first seen draining carries "+
				"no acquisition evidence, so the list order must not hand it the address", liveFirst, np.Pod.Name, ok)
		}
	}
}

// That rule covers first sightings only: a drainer first seen alone still
// resolves, and a later acquisition still takes the address from it.
func TestAFirstSeenDrainerStillHoldsAnUnclaimedAddress(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(terminatingPod("drain-uid", "drain", "1", "10.0.0.7", tOld))
	if np, ok := s.GetPodByIP("10.0.0.7"); !ok || np.Pod.Name != "drain" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want drain: an address nobody else claims is still its", np.Pod.Name, ok)
	}
	s.UpsertPod(runningPod("next-uid", "next", "1", "", tOld))
	s.UpsertPod(runningPod("next-uid", "next", "2", "10.0.0.7", tOld))
	if np, ok := s.GetPodByIP("10.0.0.7"); !ok || np.Pod.Name != "next" {
		t.Fatalf("GetPodByIP = %q (ok=%v), want next: a genuine later acquisition takes the address", np.Pod.Name, ok)
	}
}
