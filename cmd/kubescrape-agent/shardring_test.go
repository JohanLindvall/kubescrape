// SPDX-License-Identifier: MIT

package main

import (
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
)

// The ring dials this pod on the protocol and port it dials every sibling on, so
// a listener that does not match refuses every hop. Readiness only watches
// binding, so the rollout looks green; -check-config has to refuse it.
func TestShardRingMustReachThisShardsOwnListener(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	tierOn(t)
	*serviceGraphEndpoint = "kubescrape-servicegraph.monitoring.svc:4319"
	*serviceGraphShards = 2

	// The chart's own shape.
	*serviceGraphListen, *serviceGraphHTTPListen = ":4319", ""
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("the chart's own flag-only shard config was rejected: %v", err)
	}

	httpRing := func() agentConfig {
		return agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{Protocol: "http"}}
	}
	err := validateConfig(httpRing(), "")
	if err == nil {
		t.Fatal("serviceGraphShards.protocol: http was accepted with no -service-graph-http-listen: every sibling would forward at a gRPC-only listener")
	}
	if !strings.Contains(err.Error(), "-service-graph-http-listen") {
		t.Fatalf("error %q does not name the missing listener flag", err)
	}

	*serviceGraphListen, *serviceGraphHTTPListen = "", ":4320"
	err = validateConfig(httpRing(), "")
	if err == nil {
		t.Fatal("an HTTP receiver on a port the ring never dials was accepted")
	}
	if !strings.Contains(err.Error(), "4319") || !strings.Contains(err.Error(), ":4320") {
		t.Fatalf("error %q names neither the port the ring dials nor the one bound", err)
	}

	*serviceGraphHTTPListen = ":4319"
	if err := validateConfig(httpRing(), ""); err != nil {
		t.Fatalf("an HTTP receiver on the ring's own port was rejected: %v", err)
	}

	// The same check on the default transport.
	*serviceGraphListen, *serviceGraphHTTPListen = ":4321", ""
	if err := validateConfig(agentConfig{}, ""); err == nil {
		t.Fatal("a gRPC receiver on a port the ring never dials was accepted")
	}
}

// Neither shape needs this pod in the ring it dials: explicit endpoints name the
// shard set, and a single-shard template has no internal hop.
func TestShardListenerCrossCheckExemptions(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	tierOn(t)
	*serviceGraphListen, *serviceGraphHTTPListen = ":4319", ""

	*serviceGraphEndpoint, *serviceGraphShards = "", 0
	explicit := agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{
		Protocol:  "http",
		Endpoints: []string{"http://sg-0:4319", "http://sg-1:4319"},
	}}
	if err := validateConfig(explicit, ""); err != nil {
		t.Fatalf("explicit endpoints over http were refused for this pod's own listener: %v", err)
	}

	*serviceGraphEndpoint, *serviceGraphShards = "kubescrape-servicegraph.monitoring.svc:4319", 1
	single := agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{Protocol: "http"}}
	if err := validateConfig(single, ""); err != nil {
		t.Fatalf("a single-shard tier — no internal hop at all — was refused: %v", err)
	}
}

// Service decides the per-pod DNS names the ring dials. Overwriting an explicit
// one with the endpoint's first label would dial names nobody publishes.
func TestShardSectionServiceSurvivesTheFlagTemplate(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphEndpoint = "kubescrape-servicegraph.monitoring.svc:4319"
	*serviceGraphShards = 2

	cfg, err := serviceGraphShardConfig(&servicegraph.ReshardConfig{Service: "kubescrape-sg-headless"})
	if err != nil {
		t.Fatalf("merging a section that names only the Service: %v", err)
	}
	if cfg.Service != "kubescrape-sg-headless" {
		t.Fatalf("service = %q, want the section's kubescrape-sg-headless", cfg.Service)
	}
	if cfg.StatefulSet != "kubescrape-servicegraph" || cfg.Namespace != "monitoring" || cfg.Port != 4319 {
		t.Fatalf("statefulSet/namespace/port = %q/%q/%d, want the flag's", cfg.StatefulSet, cfg.Namespace, cfg.Port)
	}
	// With the section silent, the endpoint's label is the default.
	if cfg, err = serviceGraphShardConfig(nil); err != nil || cfg.Service != "kubescrape-servicegraph" {
		t.Fatalf("service = %q, err = %v; want the endpoint's label as the DEFAULT", cfg.Service, err)
	}
}
