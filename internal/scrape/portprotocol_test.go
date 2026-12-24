// SPDX-License-Identifier: MIT

package scrape

// A scrape is HTTP over TCP. Port names are unique within a container but not
// across the pod, so a UDP port may share its name with the TCP one to scrape.

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// protocolPod declares each port as "metrics" on a container of its own.
func protocolPod(containers ...kubemeta.Container) kubemeta.Pod {
	pod := basePod()
	pod.Containers = containers
	pod.Annotations[AnnotationPort] = "metrics"
	return pod
}

func metricsPort(typ, protocol string, port int32) kubemeta.Container {
	return kubemeta.Container{
		Name: typ + protocol, Type: typ,
		Ports: []kubemeta.ContainerPort{{Name: "metrics", Port: port, Protocol: protocol}},
	}
}

func TestEveryPortPathPrefersTheTCPDeclaration(t *testing.T) {
	svc := baseService()
	svc.Ports = []services.Port{{Name: "http", Port: 80, TargetPortName: "metrics", Protocol: "TCP"}}

	for _, tc := range []struct {
		name string
		pod  kubemeta.Pod
		want int32
	}{
		{"UDP first", protocolPod(metricsPort("container", "UDP", 8125), metricsPort("container", "TCP", 9090)), 9090},
		{"SCTP first", protocolPod(metricsPort("container", "SCTP", 8125), metricsPort("container", "TCP", 9090)), 9090},
		{"an empty protocol is TCP", protocolPod(metricsPort("container", "UDP", 8125), metricsPort("container", "", 9090)), 9090},
		{"TCP on a sidecar beats UDP on the app", protocolPod(metricsPort("init", "TCP", 15020), metricsPort("container", "UDP", 8125)), 15020},
		{"UDP only, named explicitly", protocolPod(metricsPort("container", "UDP", 8125)), 8125},
	} {
		for path, targets := range map[string][]kubemeta.ScrapeTarget{
			"pod annotation":            PodTargets(tc.pod),
			"service annotation":        ServiceTargets(tc.pod, withPortAnnotation(svc, "http")),
			"servicemonitor port":       MonitorTargets(tc.pod, svc, "ns/sm", servicemonitors.Endpoint{Port: "http"}),
			"servicemonitor targetPort": MonitorTargets(tc.pod, svc, "ns/sm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("metrics"))}),
			"podmonitor port":           PodMonitorTargets(tc.pod, "ns/pm", servicemonitors.Endpoint{Port: "metrics"}),
			"podmonitor targetPort":     PodMonitorTargets(tc.pod, "ns/pm", servicemonitors.Endpoint{TargetPort: new(intstr.FromString("metrics"))}),
		} {
			if got := targetPorts(targets); !slices.Equal(got, []int32{tc.want}) {
				t.Errorf("%s: %s resolved %v, want [%d]", tc.name, path, got, tc.want)
			}
		}
	}
}

func withPortAnnotation(svc *services.Service, ports string) *services.Service {
	out := *svc
	out.Annotations = map[string]string{AnnotationScrape: "true", AnnotationPort: ports}
	return &out
}

// Without a port annotation nobody asked for the port, and a scrape of a UDP or
// SCTP one can only fail.
func TestDefaultPodPortsAreTheTCPOnes(t *testing.T) {
	pod := basePod()
	pod.Containers = []kubemeta.Container{{Name: "app", Ports: []kubemeta.ContainerPort{
		{Name: "statsd", Port: 8125, Protocol: "UDP"},
		{Name: "diameter", Port: 3868, Protocol: "SCTP"},
		{Name: "metrics", Port: 9090, Protocol: "TCP"},
		{Name: "web", Port: 8080},
	}}}
	if got, want := targetPorts(PodTargets(pod)), []int32{9090, 8080}; !slices.Equal(got, want) {
		t.Errorf("targets = %v, want %v", got, want)
	}
	verdicts, _ := ExplainPodPorts(pod)
	if len(verdicts) != 4 || resolvedPorts(verdicts) != 2 {
		t.Fatalf("verdicts = %+v, want four of which two resolve", verdicts)
	}
	for i, protocol := range []string{"UDP", "SCTP"} {
		if note := verdicts[i].Note; !containsNote(note, "is declared as "+protocol) || !containsNote(note, AnnotationPort) {
			t.Errorf("note = %q, want the protocol %s and the annotation that overrides it", note, protocol)
		}
	}

	pod.Annotations[AnnotationPort] = "statsd,3868"
	if got, want := targetPorts(PodTargets(pod)), []int32{8125, 3868}; !slices.Equal(got, want) {
		t.Errorf("explicitly named ports = %v, want %v", got, want)
	}
	verdicts, _ = ExplainPodPorts(pod)
	for _, v := range verdicts {
		if !containsNote(v.Note, "no container declares it as TCP") {
			t.Errorf("verdict %+v does not warn that the port is not TCP", v)
		}
	}
}

func TestDefaultServicePortsAreTheTCPOnes(t *testing.T) {
	pod := basePod()
	pod.Containers = []kubemeta.Container{metricsPort("container", "UDP", 8125)}
	svc := baseService()
	svc.Ports = []services.Port{
		{Name: "dns", Port: 53, TargetPortNum: 5353, Protocol: "UDP"},
		{Name: "dns-tcp", Port: 53, TargetPortNum: 5354, Protocol: "TCP"},
		{Name: "web", Port: 80, TargetPortNum: 8080},
		{Name: "statsd", Port: 81, TargetPortName: "metrics", Protocol: "TCP"}, // a UDP container port
	}
	if got, want := targetPorts(ServiceTargets(pod, svc)), []int32{5354, 8080}; !slices.Equal(got, want) {
		t.Errorf("targets = %v, want %v", got, want)
	}
	verdicts, _ := ExplainServicePorts(pod, svc)
	if len(verdicts) != 4 || resolvedPorts(verdicts) != 2 {
		t.Fatalf("verdicts = %+v, want four of which two resolve", verdicts)
	}
	for i, want := range map[int]string{
		0: "service port 53 is declared as UDP",
		3: `container port name "metrics", which no container of this pod declares as TCP`,
	} {
		if note := verdicts[i].Note; !containsNote(note, want) || !containsNote(note, AnnotationPort) {
			t.Errorf("note %d = %q, want %q and the annotation that overrides it", i, note, want)
		}
	}

	explicit := withPortAnnotation(svc, "dns,statsd")
	if got, want := targetPorts(ServiceTargets(pod, explicit)), []int32{5353, 8125}; !slices.Equal(got, want) {
		t.Errorf("explicitly named ports = %v, want %v", got, want)
	}
}

// The remedy for a duplicated name must not send anyone to a port that cannot be
// scraped, and the comparison with Kubernetes must hold.
func TestDuplicateNameNoteFollowsTheProtocol(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pod          kubemeta.Pod
		want, absent string
	}{
		{"one TCP declaration", protocolPod(metricsPort("container", "UDP", 8125), metricsPort("container", "TCP", 9090)),
			"the other declarations are not TCP", "to scrape the others"},
		{"TCP on a sidecar", protocolPod(metricsPort("init", "TCP", 15020), metricsPort("container", "UDP", 8125)),
			"since v1.32", "EndpointSlice controller all resolve to"},
		{"no TCP declaration", protocolPod(metricsPort("container", "UDP", 8125), metricsPort("container", "UDP", 8126)),
			"no container declares it as TCP", "EndpointSlice controller all resolve to"},
	} {
		verdicts, _ := ExplainPodPorts(tc.pod)
		if len(verdicts) != 1 {
			t.Fatalf("%s: verdicts = %+v, want one", tc.name, verdicts)
		}
		if note := verdicts[0].Note; !containsNote(note, tc.want) || containsNote(note, tc.absent) {
			t.Errorf("%s: note = %q, want %q and not %q", tc.name, note, tc.want, tc.absent)
		}
	}
}
