// SPDX-License-Identifier: MIT

package main

import (
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
)

// The namespace is half of the Prometheus job, so it must be present from the
// first export. Waiting for the store lookup would rename running series, and the
// lookup can fail for good (hostNetwork, an overridden hostname).
func TestServiceSelfResourceDerivesTheJobAtStartup(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "monitoring")
	a := serviceSelfResource().Attributes()
	get := func(key string) string {
		t.Helper()
		v, ok := a.Get(key)
		if !ok {
			t.Fatalf("%s is absent from the service's own resource", key)
		}
		return v.AsString()
	}
	if got := get("k8s.namespace.name"); got != "monitoring" {
		t.Fatalf("k8s.namespace.name = %q at startup", got)
	}
	if got := get("service.namespace"); got != "monitoring" {
		t.Fatalf("service.namespace = %q at startup; the job must not change when the store lookup lands", got)
	}
	if got := get("service.name"); got != "kubescrape" {
		t.Fatalf("service.name = %q; the identity derivation must not rename the service", got)
	}
	// attrs.Identity keeps a key that is already set.
	if got := get("service.instance.id"); got == "" {
		t.Fatal("service.instance.id is empty: Identity's fallback displaced the hostname")
	}
}

// As when running locally against a kubeconfig.
func TestServiceSelfResourceWithoutANamespace(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	prev := selfmeta.SetNamespaceProjectionForTest(t.TempDir() + "/absent")
	t.Cleanup(func() { selfmeta.SetNamespaceProjectionForTest(prev) })

	a := serviceSelfResource().Attributes()
	if _, ok := a.Get("k8s.namespace.name"); ok {
		t.Fatal("a namespace was invented with neither source available")
	}
	if v, ok := a.Get("service.namespace"); ok {
		t.Fatalf("service.namespace = %q with no namespace to derive it from", v.AsString())
	}
}

// The Deployment sets no terminationGracePeriodSeconds, so the whole shutdown,
// including the deferred listener stoppers, must fit in the 30s default or the
// kubelet kills the process before the final export.
func TestShutdownBudgetFitsTheDefaultTerminationGrace(t *testing.T) {
	// The two stoppers run after the sequence, each with its own timeout.
	const listenerStoppers = 2 * obs.ListenerShutdownTimeout
	const defaultGrace = 30 * time.Second
	if shutdownTotal+listenerStoppers >= defaultGrace {
		t.Fatalf("shutdownTotal %v + %v of listener stoppers leaves nothing of the kubelet's default %v grace",
			shutdownTotal, listenerStoppers, defaultGrace)
	}
	if shutdownStep > shutdownTotal {
		t.Fatalf("a single step (%v) may spend more than the whole sequence's budget (%v)", shutdownStep, shutdownTotal)
	}
}
