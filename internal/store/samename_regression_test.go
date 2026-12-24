// SPDX-License-Identifier: MIT

package store

import (
	"testing"
	"time"
)

// A pod name reused by a new UID means the old pod is gone, routinely so for
// StatefulSets. Most indexes are keyed by UID, so if its Delete is missed the old
// record would stay in byNode as a live scrape target.
func TestSameNameReplacementRetiresOldRecord(t *testing.T) {
	s, _ := newTestStore(5 * time.Minute)

	old := makePod("uid-old", "web-0", "node-a", "1", map[string]string{"app": "aaa"})
	s.UpsertPod(old)
	if got := len(s.PodsOnNode("node-a")); got != 1 {
		t.Fatalf("setup: PodsOnNode = %d, want 1", got)
	}

	// Same name, new UID, and no delete for the old one.
	repl := makePod("uid-new", "web-0", "node-a", "1", map[string]string{"app": "bbb"})
	s.UpsertPod(repl)

	pods := s.PodsOnNode("node-a")
	if len(pods) != 1 {
		t.Fatalf("PodsOnNode = %d, want 1 — the replaced pod is still a live scrape target", len(pods))
	}
	if pods[0].Pod.UID != "uid-new" {
		t.Errorf("PodsOnNode returned UID %q, want uid-new", pods[0].Pod.UID)
	}

	// The retired pod is tombstoned, not erased, so that a draining pod's last
	// logs stay attributable for the TTL.
	if res := mustGet(t, s, "aaa"); res.Pod.UID != "uid-old" {
		t.Errorf("old container resolved to UID %q, want uid-old", res.Pod.UID)
	}
	if res := mustGet(t, s, "bbb"); res.Pod.UID != "uid-new" {
		t.Errorf("new container resolved to UID %q, want uid-new", res.Pod.UID)
	}
}
