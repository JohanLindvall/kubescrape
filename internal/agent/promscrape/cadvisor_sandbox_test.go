// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/pkg/cgroupid"
)

// Cgroup layouts as a live kubelet's /metrics/cadvisor emits them: the systemd driver's
// kubepods.slice tree, the same tree under kubelet.slice (--cgroup-root, as kind does), and
// the cgroupfs driver's plain directories.
func systemdPodSlice(uid string) string {
	return "/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod" +
		strings.ReplaceAll(uid, "-", "_") + ".slice"
}

func kubeletSlicePodSlice(uid string) string {
	return "/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-besteffort.slice/kubelet-kubepods-besteffort-pod" +
		strings.ReplaceAll(uid, "-", "_") + ".slice"
}

func cgroupfsPodSlice(uid string) string { return "/kubepods/besteffort/pod" + uid }

// containerdScope is the containerd container scope beneath a pod slice; the
// pause container gets one exactly like a workload container's.
func containerdScope(podSlice, cid string) string {
	if strings.HasSuffix(podSlice, ".slice") {
		return podSlice + "/cri-containerd-" + cid + ".scope"
	}
	return podSlice + "/" + cid
}

const pauseImage = "registry.k8s.io/pause:3.10"

// containerdCadvisorBody renders the THREE row shapes one pod produces on a containerd
// node, in cadvisor's own label order:
//
//	the workload container   container="app", its own scope, the workload image
//	the pause container      container="",    its own scope, the pause image
//	the pod cgroup           container="",    the pod slice,  no image, no name
//
// Only the cgroup path tells the last two apart.
func containerdCadvisorBody(podSlice string) string {
	appScope := containerdScope(podSlice, appCID)
	pauseScope := containerdScope(podSlice, pauseCID)
	return fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="app",id=%q,image="img:1",name=%q,namespace="ns1",pod="pod1"} 12.5
container_cpu_usage_seconds_total{container="",id=%q,image=%q,name=%q,namespace="ns1",pod="pod1"} 0.03
container_cpu_usage_seconds_total{container="",id=%q,image="",name="",namespace="ns1",pod="pod1"} 12.9
# TYPE container_network_receive_bytes_total counter
container_network_receive_bytes_total{container="",id=%q,image="",interface="eth0",name="",namespace="ns1",pod="pod1"} 5000
`, appScope, appCID, pauseScope, pauseImage, pauseCID, podSlice, podSlice)
}

// legacyCadvisorBody is the same pod with the infra container labelled container="POD":
// dockershim's convention, which CRI-O still uses.
func legacyCadvisorBody() string {
	podSlice := cgroupfsPodSlice(uid1)
	return fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="app",id=%q,image="img:1",name="k8s_app_pod1_ns1_%s_0",namespace="ns1",pod="pod1"} 12.5
container_cpu_usage_seconds_total{container="POD",id=%q,image="k8s.gcr.io/pause:3.2",name="k8s_POD_pod1_ns1_%s_0",namespace="ns1",pod="pod1"} 0.03
container_cpu_usage_seconds_total{container="",id=%q,image="",name="",namespace="ns1",pod="pod1"} 12.9
# TYPE container_network_receive_bytes_total counter
container_network_receive_bytes_total{container="",id=%q,image="",interface="eth0",name="",namespace="ns1",pod="pod1"} 5000
`, podSlice+"/"+appCID, uid1, podSlice+"/"+pauseCID, uid1, podSlice, podSlice)
}

// cadvisorPoints scrapes body and flattens every exported point into "<metric>|<data point
// attrs>|<value>" strings, grouped by resourcesByIdentity's key. It also returns each
// resource's container.image.name, which reveals a phantom pause resource, and its whole
// attribute set, which a wrongly folded row strips.
func cadvisorPoints(t *testing.T, body string, disableRollups bool) (map[string][]string, map[string]string, map[string]map[string]any) {
	t.Helper()
	srv := serveBody(t, body)
	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, disableRollups)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	points := map[string][]string{}
	images := map[string]string{}
	resAttrs := map[string]map[string]any{}
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			rm := rms.At(i)
			res := rm.Resource()
			key := attrStr(res, "k8s.pod.uid") + "/" + attrStr(res, "container.id") + "/" + attrStr(res, "k8s.container.name")
			images[key] = attrStr(res, "container.image.name")
			resAttrs[key] = res.Attributes().AsRaw()
			sms := rm.ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					dps := m.Sum().DataPoints()
					for d := 0; d < dps.Len(); d++ {
						points[key] = append(points[key],
							fmt.Sprintf("%s|%v|%v", m.Name(), dps.At(d).Attributes().AsRaw(), dps.At(d).DoubleValue()))
					}
				}
			}
		}
	}
	return points, images, resAttrs
}

// Containerd reports the sandbox as container="" under its own scope, not as
// container="POD". A fold that misses it gives every pod an extra, unresolved resource
// carrying the pause image.
func TestCadvisorSandboxFoldsIntoThePodResourceOnEveryRuntime(t *testing.T) {
	cases := []struct{ name, body string }{
		{"containerd/systemd", containerdCadvisorBody(systemdPodSlice(uid1))},
		{"containerd/systemd-kubelet-root", containerdCadvisorBody(kubeletSlicePodSlice(uid1))},
		{"containerd/cgroupfs", containerdCadvisorBody(cgroupfsPodSlice(uid1))},
		{"dockershim-crio/container=POD", legacyCadvisorBody()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			points, images, _ := cadvisorPoints(t, c.body, false)

			container := uid1 + "/" + appCID + "/app"
			pod := uid1 + "//"
			for key := range points {
				if key != container && key != pod {
					t.Errorf("phantom resource %q (image %q): the sandbox row must fold onto the pod resource %q, not mint its own",
						key, images[key], pod)
				}
			}
			if strings.Contains(images[pod], "pause") || strings.Contains(images[container], "pause") {
				t.Errorf("pause image leaked onto a resource: %v", images)
			}
			if len(points[container]) != 1 {
				t.Errorf("workload container points = %v, want just its own cpu row", points[container])
			}
			// Three rows land on the pod: the pod cgroup's cpu, the pause
			// container's cpu, and the pod-level network counter.
			if len(points[pod]) != 3 {
				t.Fatalf("pod resource points = %v, want the pod-cgroup cpu row, the pause cpu row and the network row", points[pod])
			}
			// The pause and pod-cgroup points are different cgroups of one family on one
			// resource, so they must stay two series; identical attribute sets would
			// collide.
			var cpu []string
			for _, p := range points[pod] {
				if strings.HasPrefix(p, "container_cpu_usage_seconds_total|") {
					cpu = append(cpu, p)
				}
			}
			if len(cpu) != 2 || cpu[0] == cpu[1] {
				t.Fatalf("pod-cgroup and pause cpu points = %v, want two distinguishable points", cpu)
			}
			// The sandbox row's `id` distinguishes it: the pod-cgroup row's is elided as
			// resource-redundant.
			if !strings.Contains(strings.Join(cpu, " "), pauseCID) {
				t.Errorf("the sandbox point must keep its cgroup id, its only distinguisher: %v", cpu)
			}
		})
	}
}

// Which cgroup cadvisor hangs the pod's network counters off differs by runtime and version
// (pod slice or pause scope). BOTH must reach the pod resource and survive
// -cadvisor-rollups=false, which keeps pod-scoped families.
func TestCadvisorNetworkOnTheSandboxScopeReachesThePod(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	body := fmt.Sprintf(`# TYPE container_network_receive_bytes_total counter
container_network_receive_bytes_total{container="",id=%q,image=%q,interface="eth0",name=%q,namespace="ns1",pod="pod1"} 5000
`, containerdScope(podSlice, pauseCID), pauseImage, pauseCID)

	for _, disableRollups := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollups=%v", !disableRollups), func(t *testing.T) {
			points, images, _ := cadvisorPoints(t, body, disableRollups)
			pod := uid1 + "//"
			if len(points) != 1 || len(points[pod]) != 1 {
				t.Fatalf("network points = %v (images %v), want one point on the pod resource %q", points, images, pod)
			}
			if !strings.Contains(points[pod][0], "eth0") {
				t.Errorf("network point lost its interface label: %v", points[pod])
			}
		})
	}
}

// Deliberate: -cadvisor-rollups=false drops the folded sandbox row with the pod-cgroup row,
// so the pause container's cpu/memory/fs is not reported at all in that mode. The row is a
// component of the pod's sum and not a duplicate, but the flag's contract is
// per-WORKLOAD-container series, and keeping it would give back most of what the flag saves.
func TestCadvisorSandboxCPURowObeysTheRollupFilter(t *testing.T) {
	points, images, _ := cadvisorPoints(t, containerdCadvisorBody(systemdPodSlice(uid1)), true)
	container := uid1 + "/" + appCID + "/app"
	pod := uid1 + "//"
	if len(points) != 2 {
		t.Fatalf("resources = %v (images %v), want only the workload container %q and the pod %q",
			keys(points), images, container, pod)
	}
	if len(points[container]) != 1 {
		t.Errorf("container points = %v, want the workload cpu row", points[container])
	}
	for _, p := range points[pod] {
		if strings.HasPrefix(p, "container_cpu_usage_seconds_total|") {
			t.Errorf("pod-level cpu row survived -cadvisor-rollups=false: %v", points[pod])
		}
	}
	if len(points[pod]) != 1 || !strings.HasPrefix(points[pod][0], "container_network_receive_bytes_total|") {
		t.Fatalf("pod points = %v, want only the pod-scoped network family", points[pod])
	}
}

// containerd's sandbox_image is configurable, so detection may never REQUIRE the pause
// image.
func TestCadvisorSandboxWithACustomSandboxImageStillFolds(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	body := fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="",id=%q,image="registry.internal:5000/infra/sandbox:1.2",name=%q,namespace="ns1",pod="pod1"} 0.03
`, containerdScope(podSlice, pauseCID), pauseCID)

	points, images, _ := cadvisorPoints(t, body, false)
	pod := uid1 + "//"
	if len(points) != 1 || len(points[pod]) != 1 {
		t.Fatalf("points = %v (images %v), want the sandbox row folded onto the pod resource %q", points, images, pod)
	}
}

// The image is the FALLBACK when a custom --cgroup-root leaves no pod<uid> in the path:
// then only the image and the pod label identify the sandbox.
func TestCadvisorSandboxUnderAnUnparseableCgroupRootFoldsByImage(t *testing.T) {
	body := fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="app",id=%q,image="img:1",name=%q,namespace="ns1",pod="pod1"} 12.5
container_cpu_usage_seconds_total{container="",id=%q,image=%q,name=%q,namespace="ns1",pod="pod1"} 0.03
`, "/customroot/workload/cri-containerd-"+appCID+".scope", appCID,
		"/customroot/workload/cri-containerd-"+pauseCID+".scope", pauseImage, pauseCID)

	points, images, _ := cadvisorPoints(t, body, false)
	// The pause row folds onto the pod, which podMeta resolves by namespace/name.
	container := uid1 + "/" + appCID + "/app"
	pod := uid1 + "//"
	if len(points) != 2 || len(points[container]) != 1 || len(points[pod]) != 1 {
		t.Fatalf("points = %v (images %v), want the pause row on the pod resource %q", points, images, pod)
	}
	if strings.Contains(images[pod], "pause") {
		t.Errorf("pause image leaked onto the pod resource: %q", images[pod])
	}
}

// A workload container is never the sandbox: cadvisor always carries a container name for a
// real CRI container. Folding one would merge every container of the pod onto one resource.
func TestCadvisorWorkloadContainersAreNotSandboxes(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	// An unknown second container whose image name starts with "pause-": the image must
	// never override a present container name.
	body := fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="app",id=%q,image="img:1",name=%q,namespace="ns1",pod="pod1"} 12.5
container_cpu_usage_seconds_total{container="sidecar",id=%q,image="registry.example.com/pause-service:1",name=%q,namespace="ns1",pod="pod1"} 3
`, containerdScope(podSlice, appCID), appCID, containerdScope(podSlice, ghostCID), ghostCID)

	points, _, _ := cadvisorPoints(t, body, false)
	if len(points) != 2 {
		t.Fatalf("two workload containers must keep two resources, got %v", points)
	}
	if len(points[uid1+"/"+appCID+"/app"]) != 1 || len(points[uid1+"/"+ghostCID+"/sidecar"]) != 1 {
		t.Fatalf("containers merged or mislabelled: %v", points)
	}
}

// impostorRow is a cgroup that an absence-based sandbox rule ("no container name under a
// pod slice") would wrongly fold onto the pod's resource. Every shape here is one a kubelet
// really reports.
type impostorRow struct {
	name   string
	labels []Label
	why    string
	// podCgroupShape marks a row whose path yields no container id, so it is
	// indistinguishable from the pod's OWN cgroup and is excluded from the strip test. It
	// is a known gap documented on isSandbox.
	podCgroupShape bool
}

// impostors are the rows that must keep their own resource, never the pod's. Most carry NO
// pod attribution, which is what makes folding them destructive; see
// TestCadvisorImpostorRowsCannotStripThePodResource.
func impostors(podSlice string) []impostorRow {
	return []impostorRow{
		{
			name: "raw-handler-scope",
			// cadvisor's raw handler reports every cgroup it cannot resolve to a CRI
			// container, a failed CRI lookup included: the sandbox's shape with no pod
			// attribution.
			labels: []Label{
				{Name: "id", Value: containerdScope(podSlice, ghostCID)},
				{Name: "name", Value: ghostCID},
			},
			why: "cadvisor could not attribute it to a pod, so nothing says it is that pod's sandbox",
		},
		{
			name: "crio-conmon-scope",
			labels: []Label{
				{Name: "id", Value: podSlice + "/crio-conmon-" + ghostCID + ".scope"},
				{Name: "name", Value: "crio-conmon-" + ghostCID + ".scope"},
			},
			why: "conmon is an immediate child of the pod slice and parses to a container id, so only the missing pod attribution tells it apart",
		},
		{
			name: "crio-conmon-scope/supervising-a-known-container",
			// The same shape with the id of a container the service DOES know, which is the
			// ordinary case on CRI-O: conmon carries the id of the container it supervises.
			// Only a lookup that would SUCCEED can turn the impostor into a twin of the
			// real container.
			labels: []Label{
				{Name: "id", Value: podSlice + "/crio-conmon-" + appCID + ".scope"},
				{Name: "name", Value: "crio-conmon-" + appCID + ".scope"},
			},
			why: "conmon is an immediate child of the pod slice and parses to a container id, so only the missing pod attribution tells it apart",
		},
		{
			name: "kata-vmm-cgroup",
			labels: []Label{
				{Name: "id", Value: podSlice + "/kata_" + pauseCID},
				{Name: "name", Value: "kata_" + pauseCID},
			},
			why:            "a sandboxing runtime's VMM cgroup parked in the pod slice",
			podCgroupShape: true,
		},
		{
			name: "nested-helper-scope",
			// Pod-attributed, but below a helper slice; the sandbox is always an immediate
			// child of the pod's.
			labels: []Label{
				{Name: "container", Value: ""},
				{Name: "id", Value: podSlice + "/helper.slice/cri-containerd-" + ghostCID + ".scope"},
				{Name: "namespace", Value: "ns1"},
				{Name: "pod", Value: "pod1"},
			},
			why: "nested below the pod's own children, where no runtime puts the sandbox",
		},
	}
}

// cadvisorRow renders one exposition line from a label set, so the impostor shapes can
// drive both the predicate test and the end-to-end one.
func cadvisorRow(family string, labels []Label, value float64) string {
	var sb strings.Builder
	sb.WriteString(family)
	sb.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%s=%q", l.Name, l.Value)
	}
	fmt.Fprintf(&sb, "} %v\n", value)
	return sb.String()
}

// The predicate must key on evidence a sandbox HAS, never on what a workload container
// lacks: every cgroup cadvisor cannot attribute also lacks a container label, and folding
// one rewrites the identity of the pod's whole resource.
func TestIsSandboxIdentifiesTheSandboxPositively(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	pauseScope := containerdScope(podSlice, pauseCID)

	sandboxes := []struct {
		name   string
		labels []Label
	}{
		{"containerd/systemd", []Label{
			{Name: "container", Value: ""}, {Name: "id", Value: pauseScope},
			{Name: "image", Value: pauseImage}, {Name: "name", Value: pauseCID},
			{Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}},
		{"containerd/cgroupfs", []Label{
			{Name: "container", Value: ""}, {Name: "id", Value: containerdScope(cgroupfsPodSlice(uid1), pauseCID)},
			{Name: "image", Value: pauseImage}, {Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}},
		{"containerd/custom-sandbox-image", []Label{
			{Name: "container", Value: ""}, {Name: "id", Value: pauseScope},
			{Name: "image", Value: "registry.internal:5000/infra/sandbox:1.2"},
			{Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}},
		{"dockershim-crio/container=POD", []Label{
			{Name: "container", Value: "POD"}, {Name: "id", Value: pauseScope},
			{Name: "image", Value: "k8s.gcr.io/pause:3.2"}, {Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}},
		{"unparseable-cgroup-root/by-image", []Label{
			{Name: "container", Value: ""}, {Name: "id", Value: "/customroot/workload/cri-containerd-" + pauseCID + ".scope"},
			{Name: "image", Value: pauseImage}, {Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}},
	}
	for _, c := range sandboxes {
		cb := &cadvisorBatcher{cgroupMemo: map[string]cgroupPair{}}
		ident := cb.identityOf(c.labels)
		if !ident.sandbox {
			t.Errorf("%s: not detected as the sandbox — it mints a phantom third resource per pod", c.name)
			continue
		}
		if ident.containerID != "" || ident.image != "" {
			t.Errorf("%s: the pause container id/image must be cleared so the row shares the pod resource, got %q/%q",
				c.name, ident.containerID, ident.image)
		}
	}

	notSandboxes := []struct {
		name   string
		labels []Label
		why    string
	}{
		{"workload-container", []Label{
			{Name: "container", Value: "app"}, {Name: "id", Value: containerdScope(podSlice, appCID)},
			{Name: "image", Value: "img:1"}, {Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}, "it names its container"},
		{"workload-container/pause-ish-image", []Label{
			{Name: "container", Value: "sidecar"}, {Name: "id", Value: containerdScope(podSlice, ghostCID)},
			{Name: "image", Value: "registry.example.com/pause-service:1"},
			{Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}, "the image is corroboration only and can never override a container name"},
		{"pod-cgroup-row", []Label{
			{Name: "container", Value: ""}, {Name: "id", Value: podSlice},
			{Name: "namespace", Value: "ns1"}, {Name: "pod", Value: "pod1"},
		}, "the pod's own cgroup is not a container cgroup"},
		{"standalone-container", []Label{
			{Name: "id", Value: "/system.slice/docker-" + ghostCID + ".scope"},
		}, "no pod slice above it at all"},
		{"container=POD/unattributed", []Label{
			{Name: "container", Value: "POD"}, {Name: "id", Value: containerdScope(podSlice, pauseCID)},
			{Name: "image", Value: pauseImage},
		}, "even the explicit convention must name the pod whose resource it would join"},
	}
	for _, imp := range impostors(podSlice) {
		notSandboxes = append(notSandboxes, struct {
			name   string
			labels []Label
			why    string
		}{imp.name, imp.labels, imp.why})
	}
	for _, c := range notSandboxes {
		cb := &cadvisorBatcher{cgroupMemo: map[string]cgroupPair{}}
		ident := cb.identityOf(c.labels)
		if ident.sandbox {
			t.Errorf("%s: folded onto the pod resource, but %s", c.name, c.why)
		}
		// An unfolded row must keep its own container id and image, which keep it on its
		// own resource.
		var wantCID, wantImage string
		for _, l := range c.labels {
			switch l.Name {
			case "id":
				_, wantCID = cgroupid.Identity(l.Value)
			case "image":
				wantImage = l.Value
			}
		}
		if ident.containerID != wantCID || ident.image != wantImage {
			t.Errorf("%s: identity was rewritten (container id %q want %q, image %q want %q)",
				c.name, ident.containerID, wantCID, ident.image, wantImage)
		}
	}
}

// scope() fills a resource from the FIRST identity that reaches its key, and a folded row
// shares the pod cgroup's key. A folded impostor with no pod attribution would therefore
// strip k8s.pod.name, the owner chain and service.name from every series of the pod. The
// impostor is placed FIRST to exercise that.
func TestCadvisorImpostorRowsCannotStripThePodResource(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	const impostorValue = 99
	for _, imp := range impostors(podSlice) {
		if imp.podCgroupShape {
			continue // see impostorRow.podCgroupShape
		}
		t.Run(imp.name, func(t *testing.T) {
			const head = "# TYPE container_cpu_usage_seconds_total counter\n"
			body := head + cadvisorRow("container_cpu_usage_seconds_total", imp.labels, impostorValue) +
				strings.TrimPrefix(containerdCadvisorBody(podSlice), head)

			points, _, attrs := cadvisorPoints(t, body, false)
			pod := uid1 + "//"
			for _, want := range []struct{ key, value string }{
				{"k8s.pod.name", "pod1"},
				{"k8s.namespace.name", "ns1"},
				{"k8s.deployment.name", "dep1"},
				{"service.name", "dep1"},
			} {
				if got := attrs[pod][want.key]; got != want.value {
					t.Errorf("the pod's cadvisor resource lost %s (= %v, want %q): a row that names no pod folded onto it and named it instead\nresource = %v",
						want.key, got, want.value, attrs[pod])
				}
			}
			// The impostor's point is on its own resource and not on the pod's.
			onPod, elsewhere := false, false
			for key, ps := range points {
				for _, p := range ps {
					if !strings.HasSuffix(p, fmt.Sprintf("|%v", float64(impostorValue))) {
						continue
					}
					if key == pod {
						onPod = true
					} else {
						elsewhere = true
					}
				}
			}
			if onPod {
				t.Errorf("the impostor row folded onto the pod resource: %v", points[pod])
			}
			if !elsewhere {
				t.Errorf("the impostor row vanished; it must keep its own resource: %v", points)
			}
			// The real sandbox still folds with an impostor in the scrape.
			if len(points[pod]) != 3 {
				t.Errorf("pod resource points = %v, want the pod-cgroup cpu row, the pause cpu row and the network row", points[pod])
			}
		})
	}
}

func TestIsPauseImage(t *testing.T) {
	cases := []struct {
		image string
		want  bool
	}{
		{"registry.k8s.io/pause:3.10", true},
		{"k8s.gcr.io/pause:3.2", true},
		{"gcr.io/google_containers/pause-amd64:3.1", true},
		{"rancher/mirrored-pause:3.6", true},
		{"mcr.microsoft.com/oss/kubernetes/pause:3.9", true},
		{"registry.internal:5000/pause@sha256:0123456789abcdef", true},
		{"pause", true},
		{"", false},
		{"img:1", false},
		{"registry.k8s.io/kube-proxy:v1.33.1", false},
		// The match is on the repository's LAST path segment, so "pause" in a registry host
		// or namespace does not make a workload a sandbox.
		{"pause.example.com/myapp:1", false},
		{"registry.example.com/pause-images/myapp:1", false},
		{"registry.example.com/pauseless:1", false},
	}
	for _, c := range cases {
		if got := isPauseImage(c.image); got != c.want {
			t.Errorf("isPauseImage(%q) = %v, want %v", c.image, got, c.want)
		}
	}
}

// crioCadvisorBody is one pod as CRI-O reports it with conmon_cgroup = "pod". Beside each
// container's scope sits its SUPERVISOR's, crio-conmon-<containerID>.scope, which carries
// no pod labels but whose name yields the supervised container's id.
func crioCadvisorBody(podSlice string) string {
	return fmt.Sprintf(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="app",id=%q,image="img:1",name="k8s_app_pod1_ns1",namespace="ns1",pod="pod1"} 12.5
container_cpu_usage_seconds_total{container="",id=%q,image="",name=%q,namespace="",pod=""} 0.02
container_cpu_usage_seconds_total{container="POD",id=%q,image=%q,name="k8s_POD_pod1_ns1",namespace="ns1",pod="pod1"} 0.03
container_cpu_usage_seconds_total{container="",id=%q,image="",name=%q,namespace="",pod=""} 0.01
container_cpu_usage_seconds_total{container="",id=%q,image="",name="",namespace="ns1",pod="pod1"} 12.9
`,
		podSlice+"/crio-"+appCID+".scope",
		podSlice+"/crio-conmon-"+appCID+".scope", "crio-conmon-"+appCID+".scope",
		podSlice+"/crio-"+pauseCID+".scope", pauseImage,
		podSlice+"/crio-conmon-"+pauseCID+".scope", "crio-conmon-"+pauseCID+".scope",
		podSlice)
}

// resourceShape is one emitted ResourceMetrics reduced to IDENTITY: its rendered
// attributes, and those of every data point by metric name. Values are left out because two
// resources rendering one attribute set are ONE Prometheus series whatever their values.
type resourceShape struct {
	attrs  string
	points map[string][]string
}

// cadvisorShapes scrapes body and returns the shapes per EXPORTED BATCH: a resource may
// legitimately reappear in a later chunk, so duplicates only count within one payload.
func cadvisorShapes(t *testing.T, body string, disableRollups bool) [][]resourceShape {
	t.Helper()
	srv := serveBody(t, body)
	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, disableRollups)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	var out [][]resourceShape
	for _, md := range exp.batches {
		var batch []resourceShape
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			rm := rms.At(i)
			sh := resourceShape{attrs: fmt.Sprint(rm.Resource().Attributes().AsRaw()), points: map[string][]string{}}
			sms := rm.ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					if m.Type() != pmetric.MetricTypeSum {
						continue
					}
					dps := m.Sum().DataPoints()
					for d := 0; d < dps.Len(); d++ {
						sh.points[m.Name()] = append(sh.points[m.Name()], fmt.Sprint(dps.At(d).Attributes().AsRaw()))
					}
				}
			}
			batch = append(batch, sh)
		}
		out = append(out, batch)
	}
	return out
}

// assertDistinctCadvisorIdentities requires that, inside one payload, no two
// ResourceMetrics render the same attribute set and no two points of one metric on one
// resource do. Either gives one Prometheus series two conflicting samples per scrape, which
// fabricates counter resets.
func assertDistinctCadvisorIdentities(t *testing.T, body string, disableRollups bool) {
	t.Helper()
	for b, batch := range cadvisorShapes(t, body, disableRollups) {
		seen := map[string]int{}
		for _, sh := range batch {
			seen[sh.attrs]++
		}
		if len(seen) != len(batch) {
			for a, n := range seen {
				if n > 1 {
					t.Errorf("batch %d: %d ResourceMetrics share one attribute set — one series, two samples per scrape:\n%s", b, n, a)
				}
			}
		}
		for _, sh := range batch {
			for name, dps := range sh.points {
				pseen := map[string]int{}
				for _, dp := range dps {
					pseen[dp]++
				}
				for a, n := range pseen {
					if n > 1 {
						t.Errorf("batch %d: metric %s on resource %s has %d data points with identical attributes %s",
							b, name, sh.attrs, n, a)
					}
				}
			}
		}
	}
}

// A conmon row's cgroup path carries the SUPERVISED container's id. lookupContainerID must
// refuse to look it up, and keepsCgroupID must keep the `id` label; otherwise the
// supervisor's row renders the same identity as the workload's and both values land on one
// series.
func TestConmonScopeDoesNotDuplicateTheContainerResource(t *testing.T) {
	for _, podSlice := range []string{systemdPodSlice(uid1), cgroupfsPodSlice(uid1)} {
		for _, disableRollups := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rollups=%v", podSlice[:9], !disableRollups), func(t *testing.T) {
				body := crioCadvisorBody(podSlice)
				assertDistinctCadvisorIdentities(t, body, disableRollups)

				// Refusing the impostor's lookup must not cost the real row its identity.
				points, _, attrs := cadvisorPoints(t, body, disableRollups)
				container := uid1 + "/" + appCID + "/app"
				if attrs[container]["service.name"] != "dep1" || attrs[container]["k8s.pod.name"] != "pod1" {
					t.Fatalf("the real container resource lost its identity: %v", attrs[container])
				}
				if len(points[container]) != 1 || !strings.HasSuffix(points[container][0], "|12.5") {
					t.Errorf("the workload container's points = %v, want only its own 12.5 cpu row", points[container])
				}
			})
		}
	}
}

// The general form of the conmon case: an unattributable cgroup must never render the
// identity of a real container or of the pod cgroup, whether it gets there by a metadata
// lookup (conmon) or by sharing the pod's resource key (kata's kata_<id>, whose path yields
// no container id).
func TestCadvisorImpostorRowsCannotDuplicateARealResource(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	for _, imp := range impostors(podSlice) {
		for _, disableRollups := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rollups=%v", imp.name, !disableRollups), func(t *testing.T) {
				const head = "# TYPE container_cpu_usage_seconds_total counter\n"
				body := head + cadvisorRow("container_cpu_usage_seconds_total", imp.labels, 99) +
					strings.TrimPrefix(containerdCadvisorBody(podSlice), head)
				assertDistinctCadvisorIdentities(t, body, disableRollups)
			})
		}
	}
}

// The pod-LEVEL resource must be named by a row that CARRIES the pod's identity, whatever
// cadvisor's row order. kata's kata_<sandbox-id> parses to (uid, "") like the pod's own
// cgroup; sharing its key would let a helper row arriving first strip the namespace, pod
// name and service.name.
func TestUnattributableCgroupCannotNameThePodResource(t *testing.T) {
	podSlice := systemdPodSlice(uid1)
	helper := cadvisorRow("container_cpu_usage_seconds_total", []Label{
		{Name: "id", Value: podSlice + "/kata_" + pauseCID},
		{Name: "name", Value: "kata_" + pauseCID},
	}, 7)

	const head = "# TYPE container_cpu_usage_seconds_total counter\n"
	rest := strings.TrimPrefix(containerdCadvisorBody(podSlice), head)
	for _, tc := range []struct {
		name string
		body string
	}{
		{"helper first", head + helper + rest},
		{"helper last", head + rest + helper},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var podRes []string
			for _, batch := range cadvisorShapes(t, tc.body, false) {
				for _, sh := range batch {
					if strings.Contains(sh.attrs, "k8s.pod.uid:"+uid1) && !strings.Contains(sh.attrs, "k8s.container.name:") {
						podRes = append(podRes, sh.attrs)
					}
				}
			}
			var named int
			for _, a := range podRes {
				if strings.Contains(a, "k8s.pod.name:pod1") && strings.Contains(a, "k8s.namespace.name:ns1") {
					named++
				}
			}
			if named != 1 {
				t.Fatalf("%d of %d pod-level resources carry the pod's identity, want exactly 1 — the unattributable row must not name (or share) the pod's resource:\n%v",
					named, len(podRes), podRes)
			}
		})
	}
}
