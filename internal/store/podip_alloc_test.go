// SPDX-License-Identifier: MIT

package store

// Address enumeration runs under the store's exclusive write lock, several times
// per upsert, so it must not allocate when no address needs canonicalising or
// filtering.

import (
	"slices"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func TestAddressEnumerationIsAllocationFreeForOrdinaryPods(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race changes escape analysis and adds bookkeeping allocations")
	}
	for _, tc := range []struct {
		name string
		pod  kubemeta.Pod
	}{
		{"single address", kubemeta.Pod{PodIP: "10.0.0.5", PodIPs: []string{"10.0.0.5"}, HostIP: "192.168.1.1", Phase: "Running"}},
		{"dual stack", kubemeta.Pod{PodIP: "10.0.0.5", PodIPs: []string{"10.0.0.5", "fd00::7"}, HostIP: "192.168.1.1", Phase: "Running"}},
		{"no addresses", kubemeta.Pod{HostIP: "192.168.1.1", Phase: "Pending"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sink []string
			if got := testing.AllocsPerRun(200, func() { sink = podAddresses(tc.pod) }); got != 0 {
				t.Errorf("podAddresses allocates %.1f times per call under the store's write lock; "+
					"an address that needs neither canonicalising nor filtering must be returned as it "+
					"is (sink=%v)", got, sink)
			}
		})
	}
}

// The fast path must not change the answer: a claim on an address one enumeration
// sees and another does not is never released.
func TestAddressEnumerationStillNormalisesAndFilters(t *testing.T) {
	for _, tc := range []struct {
		name string
		pod  kubemeta.Pod
		want []string
	}{
		{"mapped v4 is canonicalised", kubemeta.Pod{PodIPs: []string{"::ffff:10.1.2.3"}, Phase: "Running"}, []string{"10.1.2.3"}},
		{"the second address is canonicalised", kubemeta.Pod{PodIPs: []string{"10.0.0.5", "FD00::0:7"}, Phase: "Running"}, []string{"10.0.0.5", "fd00::7"}},
		{"a zone is stripped", kubemeta.Pod{PodIPs: []string{"fd00::7%eth0"}, Phase: "Running"}, []string{"fd00::7"}},
		{"the host address is dropped", kubemeta.Pod{PodIPs: []string{"192.168.1.1", "10.0.0.5"}, HostIP: "192.168.1.1", Phase: "Running"}, []string{"10.0.0.5"}},
		{"the host address is dropped however it is spelled", kubemeta.Pod{PodIPs: []string{"::ffff:192.168.1.1"}, HostIP: "192.168.1.1", Phase: "Running"}, []string{}},
		{"an empty address is dropped", kubemeta.Pod{PodIPs: []string{"", "10.0.0.5"}, Phase: "Running"}, []string{"10.0.0.5"}},
		{"podIP backstop when podIPs is empty", kubemeta.Pod{PodIP: "::ffff:10.1.2.3", Phase: "Running"}, []string{"10.1.2.3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The fast path returns the pod's own slice by alias, and the store
			// serves it, so the walk must not modify it.
			before := append([]string(nil), tc.pod.PodIPs...)
			got := podAddresses(tc.pod)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("podAddresses = %v, want %v", got, tc.want)
			}
			if !slices.Equal(tc.pod.PodIPs, before) {
				t.Errorf("podAddresses rewrote the pod's own PodIPs: %v, was %v", tc.pod.PodIPs, before)
			}
		})
	}
}
