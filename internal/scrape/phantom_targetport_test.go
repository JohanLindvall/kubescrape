// SPDX-License-Identifier: MIT

package scrape

import (
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A degenerate targetPort must resolve to nothing, not match an unnamed
// container port by "" == "".
func TestMonitorDegenerateTargetPortNoPhantom(t *testing.T) {
	pod := basePod()
	pod.Containers[0].Ports = append(pod.Containers[0].Ports,
		kubemeta.ContainerPort{Name: "", Port: 6666})
	svc := monitorService()

	for name, tp := range map[string]intstr.IntOrString{
		"int-zero":     intstr.FromInt32(0),
		"int-negative": intstr.FromInt32(-1),
		"int-overflow": {Type: intstr.Int, IntVal: 70000},
		"string-empty": intstr.FromString(""),
	} {
		if ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{TargetPort: &tp}); ts != nil {
			t.Fatalf("%s targetPort fabricated a target: %+v", name, ts)
		}
	}

	named := intstr.FromString("web")
	ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{TargetPort: &named})
	if len(ts) != 1 || ts[0].URL != "http://10.0.0.5:8080/metrics" {
		t.Fatalf("named targetPort broke: %+v", ts)
	}
}

// `port` wins over targetPort, as in prometheus-operator.
func TestMonitorPortWinsOverTargetPort(t *testing.T) {
	pod := basePod()
	svc := monitorService()
	tp := intstr.FromString("web") // container port 8080
	ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{
		Port: "metrics", TargetPort: &tp, // service port "metrics" -> pod 9090
	})
	if len(ts) != 1 || ts[0].Port != 9090 {
		t.Fatalf("port precedence broken: %+v (want the `port`-resolved 9090, not targetPort's 8080)", ts)
	}
	// An unresolvable `port` does not fall back to targetPort.
	if ts := MonitorTargets(pod, svc, "m", servicemonitors.Endpoint{
		Port: "nope", TargetPort: &tp,
	}); ts != nil {
		t.Fatalf("unresolvable port fell back to targetPort: %+v", ts)
	}
}

// The same values through the PodMonitor path.
func TestPodMonitorDegenerateTargetPortNoPhantom(t *testing.T) {
	pod := basePod()
	pod.Containers[0].Ports = append(pod.Containers[0].Ports,
		kubemeta.ContainerPort{Name: "", Port: 6666})

	for name, tp := range map[string]intstr.IntOrString{
		"int-zero":     intstr.FromInt32(0),
		"int-negative": intstr.FromInt32(-1),
		"int-overflow": {Type: intstr.Int, IntVal: 70000},
		"string-empty": intstr.FromString(""),
	} {
		if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: &tp}); ts != nil {
			t.Fatalf("%s targetPort fabricated a target: %+v", name, ts)
		}
	}
	// Caught by PodMonitorTargets' own guard, before containerPortByName.
	if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{}); ts != nil {
		t.Fatalf("empty endpoint fabricated a target: %+v", ts)
	}

	named := intstr.FromString("web")
	if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: &named}); len(ts) != 1 {
		t.Fatalf("named targetPort broke: %+v", ts)
	}
	num := intstr.FromInt32(9090)
	if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: &num}); len(ts) != 1 || ts[0].Port != 9090 {
		t.Fatalf("numeric targetPort broke: %+v", ts)
	}
}

// Both kinds must resolve a targetPort identically, including an Int-typed
// value carrying a StrVal, which only a hand-built Endpoint can hold.
func TestBothMonitorKindsResolveATargetPortIdentically(t *testing.T) {
	pod := basePod()
	pod.Containers[0].Ports = append(pod.Containers[0].Ports,
		kubemeta.ContainerPort{Name: "", Port: 6666})
	svc := monitorService()
	for name, tp := range map[string]intstr.IntOrString{
		"int":               intstr.FromInt32(9090),
		"int-zero":          intstr.FromInt32(0),
		"int-overflow":      {Type: intstr.Int, IntVal: 70000},
		"numeric-string":    intstr.FromString("9090"),
		"overflow-string":   intstr.FromString("4294967297"),
		"name":              intstr.FromString("web"),
		"undeclared-name":   intstr.FromString("nope"),
		"empty-string":      intstr.FromString(""),
		"int-with-a-strval": {Type: intstr.Int, IntVal: 0, StrVal: "web"},
	} {
		ep := servicemonitors.Endpoint{TargetPort: &tp}
		sp, sok := monitorPodPort(pod, svc, ep)
		pp, pok := podMonitorPodPort(pod, ep)
		if sp != pp || sok != pok {
			t.Errorf("%s: ServiceMonitor resolves (%d, %v), PodMonitor (%d, %v)", name, sp, sok, pp, pok)
		}
	}
}
