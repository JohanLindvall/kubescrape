// SPDX-License-Identifier: MIT

package scrape

import (
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// An endpoint naming neither port nor targetPort must resolve to nothing, not
// match a Service's unnamed port by "" == "".
func TestAuditMonitorPhantomTargetGuard(t *testing.T) {
	pod := basePod()
	svc := monitorService()
	svc.Ports = append(svc.Ports, services.Port{Name: "", Port: 7000, TargetPortNum: 7000})

	if ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{}); ts != nil {
		t.Fatalf("endpoint with no port/targetPort produced a phantom target: %+v", ts)
	}
	if ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{Port: "metrics"}); len(ts) != 1 {
		t.Fatalf("named endpoint should still resolve: %+v", ts)
	}
}

// Empty scheme and a bogus one become http, an empty path /metrics, and a
// missing leading slash is added.
func TestAuditMonitorSchemePathDefaults(t *testing.T) {
	pod := basePod()
	svc := monitorService()
	tp := intstr.FromInt32(9090)

	ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{TargetPort: &tp})
	if len(ts) != 1 || ts[0].Scheme != "http" || ts[0].Path != "/metrics" {
		t.Fatalf("defaults not applied: %+v", ts)
	}
	ts = MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{TargetPort: &tp, Scheme: "gopher", Path: "stats"})
	if len(ts) != 1 || ts[0].Scheme != "http" || ts[0].URL != "http://10.0.0.5:9090/stats" {
		t.Fatalf("scheme/path handling: %+v", ts)
	}
}

// Two service ports resolving to one pod port produce a single target.
func TestAuditServiceTargetsDedupByPodPort(t *testing.T) {
	pod := basePod()
	svc := baseService()
	svc.Ports = []services.Port{
		{Name: "a", Port: 80, TargetPortName: "metrics"},   // -> 9090
		{Name: "b", Port: 8081, TargetPortName: "metrics"}, // -> 9090 as well
	}
	ts := ServiceTargets(pod, svc)
	if len(ts) != 1 || ts[0].Port != 9090 {
		t.Fatalf("two service ports -> same pod port should dedup to one: %+v", ts)
	}
}

func TestAuditDeletedPodNeverTarget(t *testing.T) {
	now := time.Now()
	pod := basePod()
	pod.DeletedAt = &now
	pod.Annotations[AnnotationPort] = "9090"
	if ts := PodTargets(pod); ts != nil {
		t.Errorf("deleted pod produced pod targets: %+v", ts)
	}
	if ts := ServiceTargets(pod, baseService()); ts != nil {
		t.Errorf("deleted pod produced service targets: %+v", ts)
	}
	if ts := MonitorTargets(pod, monitorService(), "m", servicemonitors.Endpoint{Port: "metrics"}); ts != nil {
		t.Errorf("deleted pod produced monitor targets: %+v", ts)
	}
}
