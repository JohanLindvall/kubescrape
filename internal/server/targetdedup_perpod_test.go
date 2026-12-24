// SPDX-License-Identifier: MIT

package server

// Two pods on one node can have the same scrape URL: hostNetwork pods share the
// node address, and two Running pods may briefly report one recycled IP.

import (
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// sharedAddressServer puts n annotated hostNetwork pods on node1, which all
// resolve to one URL.
func sharedAddressServer(t *testing.T, n int) *Server {
	t.Helper()
	st := store.New(time.Minute)
	for i := range n {
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("hostnet-%d", i),
				Namespace:       "default",
				UID:             types.UID(fmt.Sprintf("pod-uid-%d", i)),
				ResourceVersion: "1",
				Annotations: map[string]string{
					"prometheus.io/scrape": "true",
					"prometheus.io/port":   "9090",
				},
			},
			Spec: corev1.PodSpec{NodeName: "node1", HostNetwork: true},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning, PodIP: "192.168.1.1", HostIP: "192.168.1.1",
			},
		})
	}
	return New(Config{
		Store: st, Services: services.NewIndex(), Resolver: stubResolver{},
		MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})
}

// The dedup is per pod: carrying urlOwner over would drop the second pod's
// target, and nothing would report it.
func TestTargetsOfTwoPodsSharingOneURLAreBothServed(t *testing.T) {
	s := sharedAddressServer(t, 2)
	targets, _ := s.nodeTargets("node1")
	if len(targets) != 2 {
		t.Fatalf("targets = %d, want 2: both annotated pods on the shared address must be scraped", len(targets))
	}
	uids := map[string]bool{}
	for _, tg := range targets {
		if tg.URL != "http://192.168.1.1:9090/metrics" {
			t.Errorf("URL = %q, want the shared address", tg.URL)
		}
		uids[tg.Pod.UID] = true
	}
	if len(uids) != 2 {
		t.Fatalf("the two targets name %d distinct pods, want 2: %v", len(uids), uids)
	}
}

// URL, Monitor and Source tie here, so only the Pod.UID tiebreak makes the
// order total. Without it the body follows map iteration order, the ETag
// changes on every request, and agents never get a 304.
func TestNodeTargetsOrderIsStableAcrossRebuilds(t *testing.T) {
	s := sharedAddressServer(t, 4)
	seq := func() string {
		targets, _ := s.nodeTargets("node1")
		out := ""
		for _, tg := range targets {
			out += fmt.Sprintf("%s|%s|%s|%s\n", tg.URL, tg.Source, tg.Monitor, tg.Pod.UID)
		}
		return out
	}
	first := seq()
	for i := range 200 {
		if got := seq(); got != first {
			t.Fatalf("rebuild %d served a different order for an unchanged node:\n%s\nwant\n%s\n"+
				"the body is the ETag, so a per-request order defeats 304 revalidation entirely",
				i, got, first)
		}
	}
}
