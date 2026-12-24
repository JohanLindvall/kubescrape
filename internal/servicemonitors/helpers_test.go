// SPDX-License-Identifier: MIT

package servicemonitors

// Fixture helpers shared by this package's tests. The two kinds name their
// endpoint list differently, and a fixture under the wrong key parses with zero
// endpoints, so builders must take it from endpointsKey.

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// endpointsKey is the spec key kind keeps its endpoint list under, read from the
// parser's own spec types so a fixture cannot drift from what is decoded.
func endpointsKey(kind string) string {
	switch kind {
	case "ServiceMonitor":
		return (&smSpec{}).endpointsField()
	case "PodMonitor":
		return (&pmSpec{}).endpointsField()
	}
	panic(fmt.Sprintf("endpointsKey: %q is not a monitor kind (want ServiceMonitor or PodMonitor)", kind))
}

// crObject builds a monitor CR's unstructured envelope around spec. An empty
// rv leaves resourceVersion unset, as a hand-built object without one has it.
func crObject(kind, ns, name, rv string, spec map[string]any) *unstructured.Unstructured {
	meta := map[string]any{"namespace": ns, "name": name}
	if rv != "" {
		meta["resourceVersion"] = rv
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "monitoring.coreos.com/v1",
		"kind":       kind,
		"metadata":   meta,
		"spec":       spec,
	}}
}
