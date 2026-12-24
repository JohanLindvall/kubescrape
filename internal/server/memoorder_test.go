// SPDX-License-Identifier: MIT

package server

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Callers sample the change tokens before taking the memo's lock, so one can
// arrive with a sample older than the stamp. Tokens only advance, so the memo
// already covers it; rebuilding would stamp the older sample and force the next
// current caller to rebuild again.
func TestMonitorMemosAreNotRebuiltForACallerOlderThanTheStamp(t *testing.T) {
	s := repeatFixture(t, 1, 1, stubResolver{})
	if err := s.monitors.UpsertPodMonitor(podMonitorObj("a")); err != nil {
		t.Fatal(err)
	}

	// The late caller's sample, taken before the change.
	oldMon, oldSvc := s.monitors.Generation(), s.services.Generation()
	s.monitoredServices()
	s.allPodMonitors()

	s.services.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "svc2", Namespace: "prod", UID: "svc2-uid"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(9090)}},
		},
	})
	if err := s.monitors.UpsertPodMonitor(podMonitorObj("b")); err != nil {
		t.Fatal(err)
	}
	s.monitoredServices()
	s.allPodMonitors()
	mon, pm := s.monBuilds.Load(), s.pmBuilds.Load()
	stampMon, stampSvc, stampPM := s.monGen, s.svcGen, s.pmGen

	s.monitoredServicesAt(oldMon, oldSvc)
	s.allPodMonitorsAt(oldMon)
	if got := s.monBuilds.Load(); got != mon {
		t.Errorf("a caller older than the stamp rebuilt the monitor→Service memo (%d builds, want %d)", got, mon)
	}
	if got := s.pmBuilds.Load(); got != pm {
		t.Errorf("a caller older than the stamp re-rendered the PodMonitor snapshot (%d, want %d)", got, pm)
	}
	if s.monGen != stampMon || s.svcGen != stampSvc || s.pmGen != stampPM {
		t.Errorf("the stamps moved backwards: (%d, %d, %d), want (%d, %d, %d)",
			s.monGen, s.svcGen, s.pmGen, stampMon, stampSvc, stampPM)
	}

	// The next current caller is served from the memo too.
	s.monitoredServices()
	s.allPodMonitors()
	if got := s.monBuilds.Load(); got != mon {
		t.Errorf("the next current caller rebuilt the monitor→Service memo (%d builds, want %d)", got, mon)
	}
	if got := s.pmBuilds.Load(); got != pm {
		t.Errorf("the next current caller re-rendered the PodMonitor snapshot (%d, want %d)", got, pm)
	}

	// A change past the stamp is still picked up at once.
	if err := s.monitors.UpsertPodMonitor(podMonitorObj("c")); err != nil {
		t.Fatal(err)
	}
	if got := len(s.allPodMonitors()); got != 3 {
		t.Errorf("PodMonitors = %d after a third was added, want 3", got)
	}
	s.monitoredServices()
	if got := s.monBuilds.Load(); got != mon+1 {
		t.Errorf("a monitor change did not rebuild the monitor→Service memo (%d builds, want %d)", got, mon+1)
	}
}
