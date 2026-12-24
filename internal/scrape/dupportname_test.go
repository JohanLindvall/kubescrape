// SPDX-License-Identifier: MIT

package scrape

// Kubernetes only warns about one port name on two containers, so such pods
// reach the store. Every path must resolve the name to the first declaration: a
// monitor endpoint resolves one URL, so a second port on another path would be
// a target without the monitor's credentials or drop rules.

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func dupPortNamePod() kubemeta.Pod {
	pod := basePod()
	pod.Containers = []kubemeta.Container{
		{Name: "app", Ports: []kubemeta.ContainerPort{{Name: "dup", Port: 9100}}},
		{Name: "sidecar", Ports: []kubemeta.ContainerPort{{Name: "dup", Port: 9200}}},
	}
	pod.Annotations[AnnotationPort] = "dup"
	return pod
}

func dupPortNameService() *services.Service {
	svc := baseService()
	svc.Ports = []services.Port{{Name: "metrics", Port: 80, TargetPortName: "dup"}}
	return svc
}

func targetPorts(ts []kubemeta.ScrapeTarget) []int32 {
	out := make([]int32, len(ts))
	for i, t := range ts {
		out[i] = t.Port
	}
	return out
}

func TestEveryPortPathAgreesOnADuplicateName(t *testing.T) {
	pod := dupPortNamePod()
	svc := dupPortNameService()
	want := []int32{9100}

	for _, tc := range []struct {
		path  string
		ports []int32
	}{
		{"pod annotation", targetPorts(PodTargets(pod))},
		{"service annotation targetPort", targetPorts(ServiceTargets(pod, svc))},
		{"servicemonitor endpoint port", targetPorts(MonitorTargets(pod, svc, "ns/sm", servicemonitors.Endpoint{Port: "metrics"}))},
		{"servicemonitor endpoint targetPort", targetPorts(MonitorTargets(pod, svc, "ns/sm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("dup"))}))},
		{"podmonitor endpoint port", targetPorts(PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{Port: "dup"}))},
		{"podmonitor endpoint targetPort", targetPorts(PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("dup"))}))},
	} {
		if !slices.Equal(tc.ports, want) {
			t.Errorf("%s resolved %v, want %v: one name on one pod must resolve the same however the target was discovered", tc.path, tc.ports, want)
		}
	}
}

// The other declarations stay reachable by number, or without a port
// annotation.
func TestDuplicateNameOtherDeclarationsAreReachableByNumber(t *testing.T) {
	pod := dupPortNamePod()
	pod.Annotations[AnnotationPort] = "9100,9200"
	if got, want := targetPorts(PodTargets(pod)), []int32{9100, 9200}; !slices.Equal(got, want) {
		t.Errorf("numeric entries = %v, want %v", got, want)
	}

	delete(pod.Annotations, AnnotationPort)
	if got, want := targetPorts(PodTargets(pod)), []int32{9100, 9200}; !slices.Equal(got, want) {
		t.Errorf("no annotation = %v, want every declared container port %v", got, want)
	}
}

// Explain must resolve the same port and say the name is declared twice, which
// the target list cannot show.
func TestExplainSaysWhichDuplicateDeclarationResolved(t *testing.T) {
	pod := dupPortNamePod()
	svc := dupPortNameService()

	podVerdicts, annotated := ExplainPodPorts(pod)
	if !annotated {
		t.Errorf("explain reports annotated=false for a present port annotation")
	}
	if len(podVerdicts) != 1 || !slices.Equal(podVerdicts[0].Ports, []int32{9100}) {
		t.Fatalf("pod verdicts = %+v, want one resolving 9100", podVerdicts)
	}
	svcVerdicts, _ := ExplainServicePorts(pod, svc)
	if len(svcVerdicts) != 1 || !slices.Equal(svcVerdicts[0].Ports, []int32{9100}) {
		t.Fatalf("service verdicts = %+v, want one resolving 9100", svcVerdicts)
	}
	for _, v := range []PortVerdict{podVerdicts[0], svcVerdicts[0]} {
		if !strings.Contains(v.Note, `2 containers declare a port named "dup"`) {
			t.Errorf("verdict %+v does not say the name is declared twice", v)
		}
	}
	if got, want := resolvedPorts(podVerdicts), len(PodTargets(pod)); got != want {
		t.Errorf("explain resolves %d pod-annotation ports, the derivation serves %d targets", got, want)
	}
	if got, want := resolvedPorts(svcVerdicts), len(ServiceTargets(pod, svc)); got != want {
		t.Errorf("explain resolves %d service ports, the derivation serves %d targets", got, want)
	}
}

func TestSingleDeclarationHasNoDuplicateNote(t *testing.T) {
	pod := basePod()
	pod.Annotations[AnnotationPort] = "metrics"
	verdicts, _ := ExplainPodPorts(pod)
	if len(verdicts) != 1 || verdicts[0].Note != "" {
		t.Errorf("verdicts = %+v, want one with no note", verdicts)
	}
	svcVerdicts, _ := ExplainServicePorts(pod, baseService())
	for _, v := range svcVerdicts {
		if strings.Contains(v.Note, "containers declare a port named") {
			t.Errorf("verdict %+v carries a duplicate-name note for a name declared once", v)
		}
	}
}

// Dedup spans service ports: a second one targeting the same name adds no
// target, and says so.
func TestDuplicateNameDedupsAcrossServicePorts(t *testing.T) {
	pod := dupPortNamePod()
	svc := dupPortNameService()
	svc.Ports = append(svc.Ports, services.Port{Name: "second", Port: 81, TargetPortName: "dup"})

	if got, want := targetPorts(ServiceTargets(pod, svc)), []int32{9100}; !slices.Equal(got, want) {
		t.Errorf("targets = %v, want %v (the second service port adds nothing)", got, want)
	}
	verdicts, _ := ExplainServicePorts(pod, svc)
	if len(verdicts) != 2 || resolvedPorts(verdicts) != 1 {
		t.Fatalf("want 2 verdicts resolving 1 port, got %+v", verdicts)
	}
	if !strings.Contains(verdicts[1].Note, "pod port 9100, already claimed by service port 80") {
		t.Errorf("second service port note = %q, want the already-claimed note", verdicts[1].Note)
	}
}
