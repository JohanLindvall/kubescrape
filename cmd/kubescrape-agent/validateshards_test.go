// SPDX-License-Identifier: MIT

package main

import (
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
)

// Some rules exist only once the per-shard destination is derived, and breaking
// one aborts every tier pod at startup, so -check-config must derive it too.
// servicegraph.TestValidateAgainstMatchesNewResharder pins the equivalence.
func TestValidateConfigChecksTheShardClients(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphOn = true
	*serviceGraphToken = "/etc/kubescrape/service-graph/token" // shape only
	*serviceGraphEndpoint = ""
	*serviceGraphShards = 0

	yes := true
	shards := servicegraph.ReshardConfig{
		StatefulSet: "kubescrape-servicegraph", Replicas: 2, Namespace: "monitoring",
		// TLS material on a plaintext hop would silently do nothing.
		Insecure: &yes, CAFile: "/etc/kubescrape/ca.pem",
	}
	err := validateConfig(agentConfig{ServiceGraphShards: &shards}, "")
	if err == nil {
		t.Fatal("-check-config accepted a shard set that aborts every trace-tier pod at startup")
	}
	if !strings.Contains(err.Error(), "service-graph shard ") || !strings.Contains(err.Error(), "plaintext") {
		t.Fatalf("error %q does not name the shard and the mistake", err)
	}

	// The dry run must not be stricter than a start.
	shards.Insecure = nil
	if err := validateConfig(agentConfig{ServiceGraphShards: &shards}, ""); err != nil {
		t.Fatalf("rejected a shard set a real start accepts: %v", err)
	}
}
