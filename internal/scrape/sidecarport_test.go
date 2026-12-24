// SPDX-License-Identifier: MIT

package scrape

// A native sidecar (an initContainer with restartPolicy: Always) may declare
// the same port name as the app, and kubemeta.Pod lists it first. Regular
// containers must win, with init and ephemeral ones only a fallback:
// Kubernetes' FindPort, and so every EndpointSlice, searches spec.containers
// first and, since v1.32, native sidecars after them.

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// sidecarPod declares "metrics" on the sidecar (15020), listed first, and on
// the app (9090).
func sidecarPod() kubemeta.Pod {
	pod := basePod()
	pod.Containers = []kubemeta.Container{
		{Name: "mesh-proxy", Type: "init", Ports: []kubemeta.ContainerPort{{Name: "metrics", Port: 15020}}},
		{Name: "app", Type: "container", Ports: []kubemeta.ContainerPort{{Name: "metrics", Port: 9090}}},
	}
	pod.Annotations[AnnotationPort] = "metrics"
	return pod
}

func sidecarService() *services.Service {
	svc := baseService()
	svc.Ports = []services.Port{{Name: "http", Port: 80, TargetPortName: "metrics"}}
	svc.Annotations[AnnotationPort] = "http"
	return svc
}

func TestNativeSidecarDoesNotWinAPortNameFromTheAppContainer(t *testing.T) {
	pod := sidecarPod()
	svc := sidecarService()
	const want = int32(9090)

	for _, tc := range []struct {
		path  string
		ports []int32
	}{
		{"pod annotation", targetPorts(PodTargets(pod))},
		{"service annotation targetPort", targetPorts(ServiceTargets(pod, svc))},
		{"servicemonitor endpoint port", targetPorts(MonitorTargets(pod, svc, "ns/sm", servicemonitors.Endpoint{Port: "http"}))},
		{"servicemonitor endpoint targetPort", targetPorts(MonitorTargets(pod, svc, "ns/sm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("metrics"))}))},
		{"podmonitor endpoint port", targetPorts(PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{Port: "metrics"}))},
		{"podmonitor endpoint targetPort", targetPorts(PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("metrics"))}))},
	} {
		if !slices.Equal(tc.ports, []int32{want}) {
			t.Errorf("%s resolved %v, want the app container's %d: podutil.FindPort searches spec.containers first, so the sidecar's declaration is not what the rest of the stack scrapes", tc.path, tc.ports, want)
		}
	}
}

func TestRegularContainerWinsWhicheverOrderTheDocumentHasThem(t *testing.T) {
	pod := sidecarPod()
	slices.Reverse(pod.Containers) // app first, sidecar second
	if got := targetPorts(PodTargets(pod)); !slices.Equal(got, []int32{9090}) {
		t.Errorf("app-first document resolved %v, want [9090]", got)
	}
}

// FindPort resolves a name only a native sidecar declares since v1.32, and has no
// answer for an ordinary init or ephemeral container's, so resolving both
// contradicts nothing.
func TestSidecarOnlyPortNameStillResolves(t *testing.T) {
	pod := basePod()
	pod.Containers = []kubemeta.Container{
		{Name: "mesh-proxy", Type: "init", Ports: []kubemeta.ContainerPort{{Name: "mesh", Port: 15020}}},
		{Name: "app", Type: "container", Ports: []kubemeta.ContainerPort{{Name: "http", Port: 8080}}},
	}
	pod.Annotations[AnnotationPort] = "mesh"
	if got := targetPorts(PodTargets(pod)); !slices.Equal(got, []int32{15020}) {
		t.Errorf("sidecar-only name resolved %v, want [15020]", got)
	}
	svc := baseService()
	svc.Ports = []services.Port{{Name: "http", Port: 80, TargetPortName: "mesh"}}
	svc.Annotations[AnnotationPort] = "http"
	if got := targetPorts(ServiceTargets(pod, svc)); !slices.Equal(got, []int32{15020}) {
		t.Errorf("sidecar-only name through a Service resolved %v, want [15020]", got)
	}
	// An ephemeral container is the same fallback: attaching a debug container
	// must not change what is scraped.
	pod.Containers = []kubemeta.Container{
		{Name: "debug", Type: "ephemeral", Ports: []kubemeta.ContainerPort{{Name: "dbg", Port: 7777}}},
		{Name: "app", Type: "container", Ports: []kubemeta.ContainerPort{{Name: "http", Port: 8080}}},
	}
	pod.Annotations[AnnotationPort] = "dbg"
	if got := targetPorts(PodTargets(pod)); !slices.Equal(got, []int32{7777}) {
		t.Errorf("ephemeral-only name resolved %v, want [7777]", got)
	}
}

// Containers with no Type keep document order: treating them as fallbacks would
// silently change the port.
func TestUntypedContainersKeepDocumentOrder(t *testing.T) {
	pod := basePod()
	pod.Containers = []kubemeta.Container{
		{Name: "first", Ports: []kubemeta.ContainerPort{{Name: "dup", Port: 1111}}},
		{Name: "second", Ports: []kubemeta.ContainerPort{{Name: "dup", Port: 2222}}},
	}
	pod.Annotations[AnnotationPort] = "dup"
	if got := targetPorts(PodTargets(pod)); !slices.Equal(got, []int32{1111}) {
		t.Errorf("untyped containers resolved %v, want the first declaration [1111]", got)
	}
}

// Explain must resolve the same port and say why the sidecar's declaration
// lost.
func TestExplainNamesTheRegularContainersPortForASidecarCollision(t *testing.T) {
	pod := sidecarPod()
	verdicts, annotated := ExplainPodPorts(pod)
	if !annotated || len(verdicts) != 1 {
		t.Fatalf("verdicts = %+v (annotated=%v), want one", verdicts, annotated)
	}
	if !slices.Equal(verdicts[0].Ports, []int32{9090}) {
		t.Errorf("explain resolves %v, the derivation serves %v", verdicts[0].Ports, targetPorts(PodTargets(pod)))
	}
	for _, want := range []string{`2 containers declare a port named "metrics"`, "port 9090 resolves", "a REGULAR container's declaration over an init/sidecar"} {
		if !containsNote(verdicts[0].Note, want) {
			t.Errorf("note = %q, want it to mention %q", verdicts[0].Note, want)
		}
	}
}
