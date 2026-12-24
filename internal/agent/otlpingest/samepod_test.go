// SPDX-License-Identifier: MIT

package otlpingest

// Two containers of one pod: container A's ID on the resource, container B's
// on the data points.

import (
	"context"
	"testing"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// twoContainerMeta resolves cid-a (app-a) and cid-b (app-b) into one pod.
func twoContainerMeta() *fakeMeta {
	pod := kubemeta.Pod{Name: "web-1", Namespace: "default", UID: "pod-uid-1", NodeName: "node1"}
	return &fakeMeta{
		containers: map[string]*kubemeta.ContainerMetadata{
			"cid-a": {Container: kubemeta.Container{Name: "app-a", ID: "containerd://cid-a"}, Pod: pod},
			"cid-b": {Container: kubemeta.Container{Name: "app-b", ID: "containerd://cid-b"}, Pod: pod},
		},
	}
}

// samePodDifferentContainer is the resource, naming container A, of a
// pod-internal exporter that describes its co-container B.
func samePodDifferentContainer() map[string]string {
	return map[string]string{"container.id": "cid-a", "service.name": "sender-chosen"}
}

// Two containers of one pod are two objects in both modes: a point naming
// container B under container A's resource must be attributed to B.
func TestAutoModeMatchesDatapointModeForSamePodDifferentContainer(t *testing.T) {
	for _, mode := range []MetricsMode{MetricsAuto, MetricsDatapoint} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnricher(twoContainerMeta(), mode)
			md := gaugeWith(samePodDifferentContainer(), map[string]string{"container.id": "cid-b"})
			out := e.EnrichMetrics(context.Background(), md)

			if n := out.ResourceMetrics().Len(); n != 1 {
				t.Fatalf("resources = %d, want 1 (all points name container B)", n)
			}
			a := out.ResourceMetrics().At(0).Resource().Attributes()
			if v, _ := a.Get("k8s.container.name"); v.Str() != "app-b" {
				t.Errorf("k8s.container.name = %q, want app-b: container B's points carry container %q's identity",
					v.Str(), "app-a")
			}
		})
	}
}
