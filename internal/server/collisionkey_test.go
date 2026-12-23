// SPDX-License-Identifier: MIT

package server

import (
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// The warning's key names the colliding configuration, not its members:
// identical hostNetwork replicas must not mint a new key, and a new warning,
// whenever a node's replica count changes.
func TestHostNetworkReplicaCountDoesNotMintANewCollisionKey(t *testing.T) {
	h := &recordingHandler{}
	build := func(replicas int) (*Server, []scrape.InstanceCollision) {
		st := store.New(time.Minute)
		for i := range replicas {
			st.UpsertPod(replicaPod("web-abc-"+strconv.Itoa(i), "10.0.0.5", "9100", true))
		}
		s := New(Config{
			Store: st, Services: services.NewIndex(), Log: slog.New(h),
			Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
		})
		targets, _ := s.nodeTargets("node1")
		if len(targets) != replicas {
			t.Fatalf("%d replicas served %d targets", replicas, len(targets))
		}
		var scan scrape.InstanceScan
		return s, scan.Collisions(targets)
	}

	two, c2 := build(2)
	three, c3 := build(3)
	if len(c2) != 1 || len(c3) != 1 {
		t.Fatalf("fixture: %d and %d collision groups, want one each", len(c2), len(c3))
	}
	if k2, k3 := collisionWarnKey(c2[0]), collisionWarnKey(c3[0]); k2 != k3 {
		t.Errorf("two and three identical replicas key differently (%d vs %d bytes): the key must name the SET "+
			"of colliding declarations, not one entry per replica", len(k2), len(k3))
	}

	// One table, two replica counts: one line.
	h.mu.Lock()
	h.lines = nil
	h.mu.Unlock()
	three.warnCollide = two.warnCollide
	two.nodeTargets("node1")
	three.nodeTargets("node1")
	if n := two.warnCollide.Len(); n != 1 {
		t.Errorf("throttle table holds %d keys for one misconfigured workload, want 1", n)
	}
	if n := len(h.matching("export the same series identity")); n != 0 {
		t.Errorf("the replica count changing re-warned %d times inside the throttle window", n)
	}
}
