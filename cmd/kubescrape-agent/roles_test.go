// SPDX-License-Identifier: MIT

package main

import "testing"

// An agent mistaken for a cluster role takes its identity from the pod name,
// resetting the node's cumulative history on every restart.
func TestAnySinglePerNodePipelineRulesOutTheClusterRoles(t *testing.T) {
	pipelines := map[string]*bool{
		"logs": logsOn, "metrics": metricsOn, "cadvisor": cadvisorOn, "node": nodeOn,
		"kubelet-summary": summaryOn, "journald": journaldOn, "ingest": ingestOn, "cgroup-stats": cgroupStatsOn,
	}
	set := func(p *bool, v bool) {
		old := *p
		*p = v
		t.Cleanup(func() { *p = old })
	}
	for _, p := range pipelines {
		set(p, false)
	}
	set(eventsOn, true)
	set(serviceGraphOn, true)
	if !singletonRole() || !shardRole() {
		t.Fatal("with every per-node pipeline off, the cluster roles must be recognised")
	}
	for name, p := range pipelines {
		*p = true
		if singletonRole() || shardRole() {
			t.Errorf("an agent running %s was taken for a cluster role", name)
		}
		*p = false
	}
}
