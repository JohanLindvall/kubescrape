// SPDX-License-Identifier: MIT

package store

// What deletion must leave behind in the pod-IP index: no entry, no leak, and the
// live owner promoted.

import (
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func ipPod(uid, name, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "ns", UID: types.UID(uid), ResourceVersion: "1",
		},
		Spec:   corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, HostIP: "192.168.1.1"},
	}
}

// A deleted pod must not re-claim the IP entry its own deletion just removed.
func TestDeletePodDoesNotReclaimOwnIP(t *testing.T) {
	s, _ := newTestStore(time.Minute)
	s.UpsertPod(ipPod("a", "a", "10.0.0.5"))
	s.DeletePod("a")

	s.mu.RLock()
	rec, present := s.byPodIP["10.0.0.5"]
	s.mu.RUnlock()
	if present {
		t.Fatalf("byPodIP still maps 10.0.0.5 after its only claimant was deleted: rec=%q deletedAt=%v",
			rec.pod.Name, rec.pod.DeletedAt)
	}
}

// With the tombstone cache disabled DeletedAt is never stamped, so a re-claimed
// entry would serve the deleted pod forever and mis-attribute another workload's
// telemetry once the IP recycles.
func TestZeroTTLDeletedPodDoesNotResolveByIP(t *testing.T) {
	s := New(0)
	s.UpsertPod(ipPod("a", "a", "10.0.0.5"))
	s.DeletePod("a")

	if np, ok := s.GetPodByIP("10.0.0.5"); ok {
		t.Fatalf("GetPodByIP returned deleted pod %q (deletedAt=%v); the IP index must drop deleted pods immediately",
			np.Pod.Name, np.Pod.DeletedAt)
	}
}

// sweep never revisits byPodIP, so a re-claimed entry pins its record for good.
func TestPodIPIndexDoesNotLeakAcrossDeletes(t *testing.T) {
	s, clk := newTestStore(time.Minute)
	const n = 500
	for i := range n {
		uid := "uid" + strconv.Itoa(i)
		ip := "10.1." + strconv.Itoa(i/256) + "." + strconv.Itoa(i%256)
		s.UpsertPod(ipPod(uid, "p"+strconv.Itoa(i), ip))
		s.DeletePod(types.UID(uid))
	}
	clk.Advance(2 * time.Minute)
	s.sweep()

	s.mu.RLock()
	pods, ips := len(s.pods), len(s.byPodIP)
	s.mu.RUnlock()
	if ips != 0 {
		t.Fatalf("after %d create+delete cycles and a full sweep: pods=%d byPodIP=%d (want byPodIP=0)", n, pods, ips)
	}
}

// promoteIPClaimantLocked's `skip` exclusion, called directly because
// releaseIPLocked already drops the releaser from ipClaimants. The leaver has the
// highest ipSeq and no expireAt stamp, so no other filter would exclude it.
func TestPromotionNeverReturnsTheAddressToTheRecordThatReleasedIt(t *testing.T) {
	s, _ := newTestStore(time.Minute)
	s.UpsertPod(ipPod("survivor", "p-survivor", "10.0.0.5")) // acquires first
	s.UpsertPod(ipPod("leaver", "p-leaver", "10.0.0.5"))     // later acquisition: holds it

	s.mu.Lock()
	leaver, survivor := s.pods["leaver"], s.pods["survivor"]
	// The state a release promotes from, but with the leaver still a claimant.
	delete(s.byPodIP, "10.0.0.5")
	s.promoteIPClaimantLocked("10.0.0.5", leaver)
	got := s.byPodIP["10.0.0.5"]
	s.mu.Unlock()

	if got == leaver {
		t.Fatal("the record that released the address was promoted back onto it: it is not tombstoned " +
			"yet (and with -cache-ttl 0 never will be), so it would serve a deleted pod from " +
			"GET /v1/pod-ips for the process lifetime — sweep never revisits byPodIP")
	}
	if got != survivor {
		t.Fatalf("promoted %v, want the surviving claimant p-survivor", got)
	}
}

// The live pod must be promoted every time. The deleted record has the higher ipSeq,
// so left as a candidate it would win and orphan the live owner.
func TestPromotionAfterDeleteIsDeterministic(t *testing.T) {
	const runs = 200
	orphaned := 0
	for range runs {
		s, _ := newTestStore(time.Minute)
		s.UpsertPod(ipPod("live", "live", "10.0.0.5"))
		s.UpsertPod(ipPod("stale", "stale", "10.0.0.5")) // shadows the live claim
		s.DeletePod("stale")
		np, ok := s.GetPodByIP("10.0.0.5")
		if !ok || np.Pod.Name != "live" {
			orphaned++
		}
	}
	if orphaned != 0 {
		t.Fatalf("live IP owner orphaned in %d/%d runs after the stale claimant was deleted", orphaned, runs)
	}
}
