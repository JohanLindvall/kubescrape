// SPDX-License-Identifier: MIT

package store

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Promotion runs on the informer goroutine under the exclusive write lock, once per
// pod lifecycle end, so it must not walk every pod in the cluster.
func BenchmarkDeletePodWithManyPods(b *testing.B) {
	for _, n := range []int{1000, 10000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s := New(time.Minute)
			for i := range n {
				s.UpsertPod(ipPod(strconv.Itoa(i), "p-"+strconv.Itoa(i), fmt.Sprintf("10.%d.%d.%d", i/65536, (i/256)%256, i%256)))
			}
			i := 0
			for b.Loop() {
				uid := strconv.Itoa(i % n)
				s.DeletePod(types.UID(uid))
				s.UpsertPod(ipPod(uid, "p-"+uid, fmt.Sprintf("10.%d.%d.%d", (i%n)/65536, ((i%n)/256)%256, (i%n)%256)))
				i++
			}
		})
	}
}

// The claimant index must not grow by one entry per recycled address, and a
// shadowed claimant must not outlive its pod.
func TestIPClaimantsDoNotLeak(t *testing.T) {
	s := New(time.Minute)
	for i := range 200 {
		uid := strconv.Itoa(i)
		s.UpsertPod(ipPod(uid, "p-"+uid, "10.0.0.5")) // all claim ONE address
	}
	if got := len(s.ipClaimants["10.0.0.5"]); got != 200 {
		t.Fatalf("claimants = %d, want 200", got)
	}
	for i := range 200 {
		s.DeletePod(types.UID(strconv.Itoa(i)))
	}
	if got := len(s.ipClaimants); got != 0 {
		t.Fatalf("ipClaimants retained %d addresses after every claimant was deleted: %v", got, s.ipClaimants)
	}
}

// Among live claimants the later acquisition wins, as on the claim path.
func TestPromotionPrefersTheLaterAcquirer(t *testing.T) {
	s := New(time.Minute)
	s.UpsertPod(ipPod("holder", "p-holder", "10.0.0.9"))
	s.UpsertPod(ipPod("older", "p-older", "10.0.0.9"))
	s.UpsertPod(ipPod("newest", "p-newest", "10.0.0.9"))

	s.DeletePod(types.UID("newest"))
	np, ok := s.GetPodByIP("10.0.0.9")
	if !ok {
		t.Fatal("address unresolvable after its claimant was deleted")
	}
	if np.Pod.Name != "p-older" {
		t.Fatalf("promoted %s; want the later of the remaining acquirers (p-older)", np.Pod.Name)
	}
}

// A connection can arrive from the family status.podIP does not carry; missing it
// breaks agent self-attribution and the ingest peer-IP fallback.
func TestDualStackAddressesResolve(t *testing.T) {
	s := New(time.Minute)
	p := ipPod("ds", "p-ds", "10.0.0.7")
	p.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.7"}, {IP: "fd00::7"}}
	s.UpsertPod(p)

	for _, ip := range []string{"10.0.0.7", "fd00::7"} {
		np, ok := s.GetPodByIP(ip)
		if !ok || np.Pod.Name != "p-ds" {
			t.Errorf("GetPodByIP(%s) = %+v, ok=%v; both families must resolve", ip, np.Pod.Name, ok)
		}
	}

	// GetPodByIP cannot prove the index is empty, since its tombstone guard also
	// rejects the record. A leftover byPodIP entry would pin the pod and block the
	// address from being promoted to a live one.
	s.DeletePod(types.UID("ds"))
	for _, ip := range []string{"10.0.0.7", "fd00::7"} {
		if _, ok := s.GetPodByIP(ip); ok {
			t.Errorf("%s still resolves after the pod was deleted", ip)
		}
		if rec, present := s.byPodIP[ip]; present {
			t.Errorf("byPodIP still maps %s to %q after its only claimant was deleted; the tombstone guard hides it from GetPodByIP but the entry never expires",
				ip, rec.pod.Name)
		}
	}
	if len(s.ipClaimants) != 0 {
		t.Errorf("claimants left behind: %v", s.ipClaimants)
	}
}

// With -cache-ttl 0 the record is removed without a DeletedAt stamp, so a leftover
// byPodIP entry would keep serving the deleted pod.
func TestDeleteReleasesEveryAddressWithoutTTL(t *testing.T) {
	s := New(0) // no tombstones: the record is removed outright
	p := ipPod("ds", "p-ds", "10.0.0.7")
	p.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.7"}, {IP: "fd00::7"}}
	s.UpsertPod(p)
	s.DeletePod(types.UID("ds"))

	for _, ip := range []string{"10.0.0.7", "fd00::7"} {
		if np, ok := s.GetPodByIP(ip); ok {
			t.Errorf("%s still resolves to %q after deletion", ip, np.Pod.Name)
		}
	}
	if len(s.byPodIP) != 0 {
		t.Errorf("byPodIP retained %d entries: %v", len(s.byPodIP), s.byPodIP)
	}
}

func TestPromotionCoversEveryAddress(t *testing.T) {
	s := New(time.Minute)
	old := ipPod("old", "p-old", "10.0.0.8")
	old.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.8"}, {IP: "fd00::8"}}
	s.UpsertPod(old)
	newer := ipPod("new", "p-new", "10.0.0.8")
	newer.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.8"}, {IP: "fd00::8"}}
	s.UpsertPod(newer)

	s.DeletePod(types.UID("new"))
	for _, ip := range []string{"10.0.0.8", "fd00::8"} {
		np, ok := s.GetPodByIP(ip)
		if !ok || np.Pod.Name != "p-old" {
			t.Errorf("GetPodByIP(%s) = %q ok=%v; the surviving claimant must be promoted on every address",
				ip, np.Pod.Name, ok)
		}
	}
}
