// SPDX-License-Identifier: MIT

package scrape

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// fatPod carries a large but legal annotation (the API server permits 256 KiB
// per object), which is embedded in every target of the pod.
func fatPod(annotationBytes int) kubemeta.Pod {
	p := basePod()
	p.Annotations["team.example.com/inventory"] = strings.Repeat("x", annotationBytes)
	return p
}

// sizedPods covers empty and ordinary pods and every shape whose size a tenant
// controls.
func sizedPods(t *testing.T) map[string]kubemeta.Pod {
	t.Helper()
	now := time.Now().UTC()
	full := basePod()
	full.NodeName = "node-1"
	full.PodIPs = []string{"10.1.2.3", "fd00::7"}
	full.HostIP = "192.168.0.9"
	full.Phase = "Running"
	full.Ready = true
	full.CreatedAt = now
	full.StartedAt = &now
	full.DeletionTimestamp = &now
	full.DeletedAt = &now
	full.NamespaceMetadata = &kubemeta.ObjectMeta{
		UID:         "ns-uid",
		Labels:      map[string]string{"kubernetes.io/metadata.name": "default"},
		Annotations: map[string]string{"openshift.io/sa.scc.uid-range": "1000/10000"},
	}
	for i := range 8 {
		full.Owners = append(full.Owners, kubemeta.Owner{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-" + strconv.Itoa(i),
			UID: "owner-uid-" + strconv.Itoa(i), Controller: true,
			Labels:      map[string]string{"app": "web", "pod-template-hash": "7d9f8c"},
			Annotations: map[string]string{"deployment.kubernetes.io/revision": "3"},
		})
	}
	for i := range 6 {
		full.Containers = append(full.Containers, kubemeta.Container{
			Name: "side-" + strconv.Itoa(i), Type: "container",
			ID: strings.Repeat("a", 64), RuntimeID: "containerd://" + strings.Repeat("a", 64),
			Image: "registry.example.com/team/app:v1.2.3", ImageID: "sha256:" + strings.Repeat("b", 64),
			State: "running", WaitingReason: "", StartedAt: &now,
			Ports: []kubemeta.ContainerPort{{Name: "metrics", Port: 9090, Protocol: "TCP"}},
		})
	}

	manyLabels := basePod()
	manyLabels.Labels = map[string]string{}
	for i := range 64 {
		manyLabels.Labels["label.example.com/"+strconv.Itoa(i)] = strconv.Itoa(i)
		manyLabels.Annotations["annotation.example.com/"+strconv.Itoa(i)] = strings.Repeat("v", 40)
	}

	return map[string]kubemeta.Pod{
		"empty":       {},
		"base":        basePod(),
		"full":        full,
		"manyLabels":  manyLabels,
		"fat200KiB":   fatPod(200 << 10),
		"emptyValues": {Name: "n", Annotations: map[string]string{"a": ""}, Labels: map[string]string{}},
	}
}

// The estimate must never undercount a document whose strings need no JSON
// escaping: the byte ceiling is only a bound while that holds.
func TestDocBytesIsNeverUnderTheMarshalledSize(t *testing.T) {
	for name, pod := range sizedPods(t) {
		want, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		if got := PodDocBytes(&pod); got < len(want) {
			t.Errorf("%s: PodDocBytes estimates %d bytes, encoder produces %d — the ceiling is computed "+
				"from this number, so it must never be under", name, got, len(want))
		}
		tgt := kubemeta.ScrapeTarget{
			URL: "http://10.1.2.3:9090/metrics", Scheme: "http", Address: "10.1.2.3:9090",
			Port: 9090, Path: "/metrics", Source: "servicemonitor",
			Monitor: "default/web", Monitors: []string{"default/web", "default/platform"},
			ScrapeAuth: kubemeta.ScrapeAuth{
				InsecureSkipVerify: true, AuthSecret: "default/tok/key",
				BasicAuthUser: "default/ba/user", BasicAuthPass: "default/ba/pass",
				AuthType: "Bearer", AuthCredentials: "default/auth/creds",
				TLSCA: "default/tls/ca", TLSCert: "default/tls/crt", TLSKey: "default/tls/key",
				TLSServerName: "web.default.svc",
			},
			Interval: "30s", ScrapeTimeout: "10s",
			MetricRelabelings: []kubemeta.RelabelRule{
				{Action: "keep", SourceLabels: []string{"__name__", "job"}, Regex: strings.Repeat("a|", 200) + "z"},
			},
			Service: &kubemeta.Service{
				Name: "web", Namespace: "default", UID: "svc-uid",
				Labels:      map[string]string{"team": "obs"},
				Annotations: map[string]string{"prometheus.io/scrape": "true"},
			},
			Pod: pod,
		}
		wantT, err := json.Marshal(tgt)
		if err != nil {
			t.Fatal(err)
		}
		if got := TargetDocBytes(&tgt, PodDocBytes(&pod)); got < len(wantT) {
			t.Errorf("%s: TargetDocBytes estimates %d bytes, encoder produces %d", name, got, len(wantT))
		}
	}
}

// Overcharging by much would refuse the second target of an ordinary pod.
func TestDocBytesIsNotWildlyOverTheMarshalledSize(t *testing.T) {
	for name, pod := range sizedPods(t) {
		want, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		got := PodDocBytes(&pod)
		// Fixed floors dominate a tiny document, so its ratio means nothing.
		if len(want) > 1024 && got > 2*len(want) {
			t.Errorf("%s: PodDocBytes estimates %d bytes for a %d-byte document; the charge must track the "+
				"real cost, not double it", name, got, len(want))
		}
	}
}

// An uncharged string field on the model would escape MaxTargetBytesPerPod. If
// this fails, charge the new field in internal/scrape/docsize.go and then list
// it here.
func TestDocSizeChargesEveryField(t *testing.T) {
	charged := map[reflect.Type][]string{
		reflect.TypeFor[kubemeta.Pod](): {
			"Name", "Namespace", "UID", "NodeName", "PodIP", "PodIPs", "HostIP", "HostNetwork",
			"Phase", "Ready", "Labels", "Annotations", "CreatedAt", "StartedAt",
			"DeletionTimestamp", "DeletedAt", "NamespaceMetadata", "Owners", "OwnersOmitted", "Containers",
		},
		reflect.TypeFor[kubemeta.Container](): {
			"Name", "Type", "ID", "RuntimeID", "Image", "ImageID", "Ports", "RestartCount",
			"Ready", "State", "WaitingReason", "StartedAt", "FinishedAt", "ExitCode",
		},
		reflect.TypeFor[kubemeta.ContainerPort](): {"Name", "Port", "Protocol"},
		reflect.TypeFor[kubemeta.Owner](): {
			"APIVersion", "Kind", "Name", "UID", "Controller", "Labels", "Annotations",
		},
		reflect.TypeFor[kubemeta.ObjectMeta]():  {"UID", "Labels", "Annotations"},
		reflect.TypeFor[kubemeta.Service]():     {"Name", "Namespace", "UID", "Labels", "Annotations"},
		reflect.TypeFor[kubemeta.RelabelRule](): {"Action", "SourceLabels", "Regex"},
		reflect.TypeFor[kubemeta.ScrapeTarget](): {
			"URL", "Scheme", "Address", "Port", "Path", "Source", "Service", "Monitor", "Monitors",
			"ScrapeAuth", "Interval", "ScrapeTimeout", "MetricRelabelings", "Pod",
		},
		reflect.TypeFor[kubemeta.ScrapeAuth](): {
			"InsecureSkipVerify", "AuthSecret", "BasicAuthUser", "BasicAuthPass", "AuthType",
			"AuthCredentials", "TLSCA", "TLSCert", "TLSKey", "TLSServerName",
		},
	}
	for typ, want := range charged {
		var got []string
		for field := range typ.Fields() {
			got = append(got, field.Name)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s has fields %v, but the size estimate accounts for %v — charge the new field in "+
				"internal/scrape/docsize.go (an uncharged string reopens the per-target multiplier) and then "+
				"list it here", typ, got, want)
		}
	}
}

// Runs once per pod on every agent poll: it must walk map entries without
// allocating.
func TestPodDocBytesIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations")
	}
	pod := fatPod(200 << 10)
	if n := testing.AllocsPerRun(100, func() { _ = PodDocBytes(&pod) }); n != 0 {
		t.Errorf("PodDocBytes allocates %v per call; it runs once per pod per agent poll", n)
	}
}
