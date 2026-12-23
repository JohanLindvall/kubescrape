// SPDX-License-Identifier: MIT

package promscrape

// The two kubelet endpoints must agree on whether a pod the metadata service answers for BY
// NAME is the pod the kubelet was describing.

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// staticPodSlice is the fixture static pod's POD cgroup — the path a pod-level
// row (container_network_*, and every container family's pod-cgroup rollup)
// carries. Its container sibling is staticPodCgroup (summary_test.go).
const staticPodSlice = "/kubepods/besteffort/pod" + staticPodUID

// staticPodImpostor is an ordinary API pod that shares the static pod's namespace and name
// but runs on ANOTHER NODE, as after a name reuse when the static pod has no mirror object.
func staticPodImpostor() kubemeta.Pod {
	p := apiserverMirrorPod
	p.UID = "77777777-8888-9999-aaaa-bbbbccccdddd"
	p.NodeName = "node2"
	p.PodIP = "10.244.2.247"
	// No config.hash or config.mirror, so nothing ties it to the static pod.
	p.Annotations = map[string]string{"kubernetes.io/config.source": "api"}
	p.Labels = map[string]string{"impostor": "yes"}
	p.Owners = []kubemeta.Owner{{Kind: "Deployment", Name: "successor"}}
	p.Containers = []kubemeta.Container{{Name: "kube-apiserver", ID: successorCID, Image: apiserverImage}}
	return p
}

// Cadvisor and summary series JOIN only on identical resource attributes, so both must
// accept or refuse a by-name answer under one rule. The kubelet reports a STATIC pod under
// a UID the API server never assigned; a mismatch is accepted only from a pod that says it
// mirrors that UID.
//
// The impostor subtest fails if the cross-check is missing: another pod's identity and node
// would be stamped on the statistics. The mirror subtest fails if it is merely strict,
// which would lose the control plane.
func TestCadvisorAndSummaryAgreeOnAStaticPodsIdentity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pod     kubemeta.Pod
		wantUID string
		wantIn  map[string]any
		wantOut []string
	}{
		{
			name:    "mirror pod",
			pod:     apiserverMirrorPod,
			wantUID: mirrorPodUID, // the API server's, since the pod proved it is the mirror
			wantIn: map[string]any{
				"k8s.pod.label.component": "kube-apiserver",
				"k8s.node.name":           "node1",
			},
		},
		{
			name:    "impostor sharing the name",
			pod:     staticPodImpostor(),
			wantUID: staticPodUID, // the kubelet's own, i.e. the label fallback
			wantIn: map[string]any{
				// The statistics were measured on node1; attrs.Pod would stamp the
				// impostor's node2.
				"k8s.node.name": "node1",
			},
			wantOut: []string{"k8s.pod.label.impostor", "k8s.deployment.name", "k8s.pod.ip"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cadvisorRes := cadvisorPodResource(t, tc.pod)
			summaryRes := summaryPodResource(t, tc.pod)

			if !reflect.DeepEqual(cadvisorRes, summaryRes) {
				t.Fatalf("the two kubelet endpoints resolved one pod differently, so their series will not join:\ncadvisor: %v\nsummary:  %v",
					cadvisorRes, summaryRes)
			}
			if got := cadvisorRes["k8s.pod.uid"]; got != tc.wantUID {
				t.Errorf("k8s.pod.uid = %v, want %v", got, tc.wantUID)
			}
			for k, want := range tc.wantIn {
				if got := cadvisorRes[k]; got != want {
					t.Errorf("%s = %v, want %v (resource %v)", k, got, want, cadvisorRes)
				}
			}
			for _, k := range tc.wantOut {
				if v, ok := cadvisorRes[k]; ok {
					t.Errorf("%s = %v: another pod's identity was stamped on these statistics (resource %v)", k, v, cadvisorRes)
				}
			}
		})
	}
}

// cadvisorPodResource scrapes one pod-level cadvisor row for the fixture's
// static pod and returns the resource it landed on.
func cadvisorPodResource(t *testing.T, pod kubemeta.Pod) map[string]any {
	t.Helper()
	exp := &captureExporter{}
	s := newSummaryScraper(t, "http://unused", &mirrorMetaSource{pod: pod}, exp)
	cb := newCadvisorBatcher(context.Background(), s, summaryScrape)
	row := "# TYPE container_memory_working_set_bytes gauge\n" +
		`container_memory_working_set_bytes{namespace="kube-system",pod="kube-apiserver-node1",id="` + staticPodSlice + `"} 1073741824` + "\n"
	if _, err := s.parseAndExport(context.Background(), strings.NewReader(row), false, false, cb, pipelineCadvisor, "u"); err != nil {
		t.Fatal(err)
	}
	pts := flattenSummary(exp.batches)
	if len(pts) != 1 {
		t.Fatalf("the cadvisor row produced %d points, want 1", len(pts))
	}
	return pts[0].res
}

// summaryPodResource converts the static-pod summary fixture and returns the resource its
// POD-LEVEL statistics landed on. Container level would not compare: a summary element
// carries no container id, so an unresolved container legitimately differs from cadvisor's.
func summaryPodResource(t *testing.T, pod kubemeta.Pod) map[string]any {
	t.Helper()
	exp := &captureExporter{}
	s := newSummaryScraper(t, "http://unused", &mirrorMetaSource{pod: pod}, exp)
	for _, p := range flattenSummary(convertFixture(t, s, exp, loadSummary(t, "summary-static-pod.json"))) {
		if p.metric == metPodFilesystemUsage.name {
			return p.res
		}
	}
	t.Fatalf("the fixture exported no pod-level statistic")
	return nil
}
