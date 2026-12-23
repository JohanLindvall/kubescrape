// SPDX-License-Identifier: MIT

package store

// The node-targets ETag memo answers 304 on equal tokens without re-deriving, so
// they must move for every change a read could see and for nothing else. A missing
// bump serves a stale target list; a spurious one re-derives on every poll.

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// generation reads the store-wide token that every bumpLocked advances. Callers
// outside the store read NodeGeneration, which cannot show an operation that
// touches no node.
func (s *Store) generation() uint64 { return s.gen.Load() }

// Each case starts from one live pod ("a", on node-1) and one tombstone ("gone"),
// with the clock at the tombstone's stamp.
func TestGenerationAdvancesOnlyOnRealChange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ttl     time.Duration
		op      func(s *Store, clk *fakeClock)
		advance bool
	}{
		{"byte-identical re-delivery (resync)", time.Minute, func(s *Store, _ *fakeClock) {
			s.UpsertPod(makePod("a", "a", "node-1", "1", map[string]string{"app": "c1"}))
		}, false},
		{"delete of an unknown uid", time.Minute, func(s *Store, _ *fakeClock) {
			s.DeletePod(types.UID("never-seen"))
		}, false},
		{"sweep with nothing due", time.Minute, func(s *Store, _ *fakeClock) {
			s.sweep()
		}, false},
		{"upsert with a new resourceVersion", time.Minute, func(s *Store, _ *fakeClock) {
			s.UpsertPod(makePod("a", "a", "node-1", "2", map[string]string{"app": "c1"}))
		}, true},
		{"delete of a known uid (tombstoned)", time.Minute, func(s *Store, _ *fakeClock) {
			s.DeletePod(types.UID("a"))
		}, true},
		{"delete of a known uid (ttl 0, removed)", 0, func(s *Store, _ *fakeClock) {
			s.DeletePod(types.UID("a"))
		}, true},
		{"sweep that removes an expired tombstone", time.Minute, func(s *Store, clk *fakeClock) {
			clk.Advance(2 * time.Minute)
			s.sweep()
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, clk := newTestStore(tc.ttl)
			s.UpsertPod(makePod("a", "a", "node-1", "1", map[string]string{"app": "c1"}))
			s.UpsertPod(makePod("gone", "gone", "node-2", "1", map[string]string{"app": "c2"}))
			s.DeletePod(types.UID("gone"))
			before := s.generation()
			tc.op(s, clk)
			if moved := s.generation() != before; moved != tc.advance {
				t.Fatalf("the store-wide token moved=%v, want %v: a token that does not move on a change serves a "+
					"stale memo; one that moves on a non-change rebuilds it for nothing", moved, tc.advance)
			}
		})
	}
}

// The node-targets memo is per node, so its token must be too: a store-wide one
// would lapse every node's memo on a pod event anywhere.
func TestNodeGenerationMovesOnlyForTheNodeThatChanged(t *testing.T) {
	s, _ := newTestStore(time.Minute)
	s.UpsertPod(makePod("a", "a", "node-1", "1", nil))
	s.UpsertPod(makePod("b", "b", "node-2", "1", nil))
	n1, n2 := s.NodeGeneration("node-1"), s.NodeGeneration("node-2")

	s.UpsertPod(makePod("b", "b", "node-2", "2", nil))
	s.UpsertPod(makePod("c", "c", "node-2", "1", nil))
	s.DeletePod(types.UID("c"))
	if got := s.NodeGeneration("node-1"); got != n1 {
		t.Fatalf("node-1's token moved (%d -> %d) for pod churn on node-2, whose pods node-1's "+
			"targets cannot contain", n1, got)
	}
	if got := s.NodeGeneration("node-2"); got == n2 {
		t.Fatal("node-2's token did not move for changes to its own pods")
	}

	n1, n2 = s.NodeGeneration("node-1"), s.NodeGeneration("node-2")
	s.UpsertPod(makePod("b", "b", "node-1", "3", nil))
	if s.NodeGeneration("node-1") == n1 || s.NodeGeneration("node-2") == n2 {
		t.Fatal("a pod moving from node-2 to node-1 must advance both nodes' tokens")
	}
}

// A tombstone has already left byNode, so a sweep changes no node's pod set. Moving
// the token would lapse every node memo on the sweeper's ticker.
func TestSweepLeavesNodeGenerationAlone(t *testing.T) {
	s, clk := newTestStore(time.Minute)
	s.UpsertPod(makePod("a", "a", "node-1", "1", nil))
	s.UpsertPod(makePod("gone", "gone", "node-1", "1", nil))
	s.DeletePod(types.UID("gone"))
	before := s.NodeGeneration("node-1")
	clk.Advance(2 * time.Minute)
	s.sweep()
	if got := s.NodeGeneration("node-1"); got != before {
		t.Fatalf("a sweep moved node-1's token (%d -> %d) without changing its pod set", before, got)
	}
}

// The memo samples the token before reading the pods, so an empty-node token can
// tag a non-empty list. If emptying the node again repeated that token, the stale
// list would be served.
func TestNodeGenerationNeverRepeatsAcrossEmptyAndRefill(t *testing.T) {
	s, _ := newTestStore(0)
	seen := map[uint64]string{}
	record := func(state string) {
		t.Helper()
		g := s.NodeGeneration("node-1")
		if prev, dup := seen[g]; dup {
			t.Fatalf("token %d for %q repeats the one read for %q: a memo tagged then would be "+
				"served now", g, state, prev)
		}
		seen[g] = state
	}
	record("empty before any pod")
	s.UpsertPod(makePod("a", "a", "node-1", "1", nil))
	record("one pod")
	s.DeletePod(types.UID("a"))
	record("empty again")
	s.UpsertPod(makePod("b", "b", "node-1", "1", nil))
	record("refilled")
	s.DeletePod(types.UID("b"))
	record("empty a third time")

	// An emptied node must keep no entry, or node churn grows the token map.
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.nodeGen["node-1"]; ok {
		t.Fatal("an empty node kept its nodeGen entry; the map would grow with every node ever seen")
	}
}
