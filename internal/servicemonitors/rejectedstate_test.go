// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// brokenMonitorOf is an object Parse refuses: selector.matchLabels must be a map.
func brokenMonitorOf(kind, ns, name, rv string) *unstructured.Unstructured {
	return crObject(kind, ns, name, rv, map[string]any{
		"selector": map[string]any{"matchLabels": "not-a-map"},
	})
}

// validMonitorOf is a parseable monitor of the given kind with one endpoint.
func validMonitorOf(kind, ns, name, rv string) *unstructured.Unstructured {
	return crObject(kind, ns, name, rv, map[string]any{
		"selector":         map[string]any{"matchLabels": map[string]any{"app": "x"}},
		endpointsKey(kind): []any{map[string]any{"port": "metrics"}},
	})
}

// Rejected is the state the gauge publishes, unlike the event counter, which only
// goes up.
func TestRejectedTracksCurrentlyBrokenMonitors(t *testing.T) {
	ix := NewIndex()
	assertRejected := func(step string, wantSM, wantPM int) {
		t.Helper()
		sm, pm := ix.Rejected()
		if sm != wantSM || pm != wantPM {
			t.Fatalf("%s: Rejected() = (%d, %d), want (%d, %d)", step, sm, pm, wantSM, wantPM)
		}
	}

	assertRejected("empty index", 0, 0)

	if _, _, err := ix.UpsertChanged(brokenMonitorOf("ServiceMonitor", "team-a", "web", "1")); err == nil {
		t.Fatal("the broken ServiceMonitor parsed; the fixture no longer exercises the rejected path")
	}
	assertRejected("one broken ServiceMonitor", 1, 0)

	if _, _, err := ix.UpsertChanged(brokenMonitorOf("ServiceMonitor", "team-a", "web", "1")); err == nil {
		t.Fatal("re-delivery parsed")
	}
	assertRejected("resync of the same broken object", 1, 0)

	if _, _, err := ix.UpsertPodMonitorChanged(brokenMonitorOf("PodMonitor", "team-b", "api", "7")); err == nil {
		t.Fatal("the broken PodMonitor parsed")
	}
	assertRejected("kinds are independent", 1, 1)

	// Fixing the ServiceMonitor clears only that kind's state.
	if _, _, err := ix.UpsertChanged(validMonitorOf("ServiceMonitor", "team-a", "web", "2")); err != nil {
		t.Fatalf("the fixed ServiceMonitor did not parse: %v", err)
	}
	assertRejected("a parse success clears the state", 0, 1)

	// A deleted configuration is not "still broken".
	ix.DeletePodMonitor("team-b", "api")
	assertRejected("a delete clears the state", 0, 0)
}
