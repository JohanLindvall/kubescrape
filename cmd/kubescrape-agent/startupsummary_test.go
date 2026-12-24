// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/logfmt"

	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// summaryLines renders the configuration summary through the production handler
// and returns each line's pairs, keyed by its msg.
func summaryLines(t *testing.T, cfg agentConfig) map[string]map[string]string {
	t.Helper()
	var buf bytes.Buffer
	printConfigSummary(cfg, slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)))
	out := map[string]map[string]string{}
	for line := range bytes.SplitSeq(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n")) {
		if err := logfmt.Validate(line); err != nil {
			t.Fatalf("summary line is not logfmt: %v\n%s", err, line)
		}
		pairs := map[string]string{}
		var msg string
		_ = logfmt.Iterate(line, func(k, v []byte) bool {
			if string(k) == "msg" {
				msg = string(v)
				return true
			}
			pairs[string(k)] = string(v)
			return true
		})
		if msg == "" {
			t.Fatalf("summary line has no msg: %s", line)
		}
		out[msg] = pairs
	}
	return out
}

func restoreSummaryFlags(t *testing.T) {
	t.Helper()
	logs, metrics, ingest, sg, events, azure, journald, node, summary, cgroup :=
		*logsOn, *metricsOn, *ingestOn, *serviceGraphOn, *eventsOn, *azureOn, *journaldOn, *nodeOn, *summaryOn, *cgroupStatsOn
	cadvisor := *cadvisorOn
	nn, ep, kubelet, meta := *nodeName, *otlpEndpoint, *kubeletEndpoint, *metadataURL
	t.Cleanup(func() {
		*logsOn, *metricsOn, *ingestOn, *serviceGraphOn, *eventsOn = logs, metrics, ingest, sg, events
		*azureOn, *journaldOn, *nodeOn, *summaryOn, *cgroupStatsOn = azure, journald, node, summary, cgroup
		*cadvisorOn = cadvisor
		*nodeName, *otlpEndpoint, *kubeletEndpoint, *metadataURL = nn, ep, kubelet, meta
	})
}

// On a first live run this summary is all an operator has, and a missing line
// reads as "not configured".
func TestEffectiveConfigDumpNamesDestinationsListenersIdentityAndLimits(t *testing.T) {
	restoreSummaryFlags(t)
	*nodeName = "node-1"
	*otlpEndpoint = "otel-collector.monitoring:4317"
	*metadataURL = "http://kubescrape.monitoring"
	*kubeletEndpoint = "https://10.0.0.1:10250"
	*ingestOn = true

	lines := summaryLines(t, agentConfig{})
	want := map[string][]string{
		"effective configuration": {"role", "sections", "optionalPipelines", "pipelines", "positionsFile", "transformsFile", "enrich", "selfAttributes", "logLevel"},
		"effective destinations":  {"metadataEndpoint", "otlpEndpoint", "otlpProtocol", "kubeletEndpoint", "bufferDir", "bufferMaxBytes", "otlpBearerTokenFile"},
		"effective listeners":     {"listen", "metricsListen", "pprofListen", "ingestGRPC", "ingestHTTP"},
		"effective identity":      {"node", "namespace", "serviceName", "instance", "selfMetricsInterval"},
		"effective limits":        {"scrapeInterval", "scrapeTimeout", "metadataWait", "logsExcludeNamespaces", "logsUnknownFiles", "ingestMaxInFlight"},
	}
	for msg, keys := range want {
		pairs, ok := lines[msg]
		if !ok {
			t.Errorf("the summary has no %q line", msg)
			continue
		}
		for _, k := range keys {
			if _, ok := pairs[k]; !ok {
				t.Errorf("%q does not report %q: %v", msg, k, pairs)
			}
		}
	}
	if got := lines["effective destinations"]["metadataEndpoint"]; got != *metadataURL {
		t.Errorf("metadataEndpoint = %q, want the flag's effective value", got)
	}
	if got := lines["effective identity"]["node"]; got != "node-1" {
		t.Errorf("node = %q, want node-1", got)
	}
}

// A cluster-scoped role must use its pod as the instance: two workloads on one
// (job, instance) interleave their counters.
func TestEffectiveIdentityFollowsTheDeploymentRole(t *testing.T) {
	restoreSummaryFlags(t)
	*nodeName = "node-1"

	// A node agent.
	*logsOn, *metricsOn = true, true
	*serviceGraphOn, *eventsOn = false, false
	lines := summaryLines(t, agentConfig{})
	if role, inst := lines["effective configuration"]["role"], lines["effective identity"]["instance"]; role != "node-agent" || inst != "node-1" {
		t.Errorf("node agent: role/instance = %q/%q, want node-agent/node-1", role, inst)
	}

	// The trace tier.
	*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *summaryOn = false, false, false, false, false
	*journaldOn, *ingestOn, *cgroupStatsOn = false, false, false
	*serviceGraphOn = true
	old := selfInstanceName
	selfInstanceName = func() string { return "kubescrape-traces-0" }
	t.Cleanup(func() { selfInstanceName = old })
	lines = summaryLines(t, agentConfig{})
	if got := lines["effective configuration"]["role"]; got != "trace-tier-shard" {
		t.Errorf("role = %q, want trace-tier-shard", got)
	}
	if got := lines["effective identity"]["instance"]; got != "kubescrape-traces-0" {
		t.Errorf("instance = %q, want the pod name — a shard sharing a node with the DaemonSet would otherwise collide with it", got)
	}
}

// The identity line must be read back from agentSelfResource, not derived a
// second time. Includes the hostNetwork singleton with no $POD_NAME, whose
// instance falls back to the node.
func TestEffectiveIdentityIsTheStampedResource(t *testing.T) {
	restoreSummaryFlags(t)
	old := selfInstanceName
	t.Cleanup(func() { selfInstanceName = old })
	*nodeName = "node-1"
	perNodeOff := func() {
		*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *summaryOn = false, false, false, false, false
		*journaldOn, *ingestOn, *cgroupStatsOn = false, false, false
	}
	for _, tc := range []struct {
		name     string
		set      func()
		pod      string
		wantInst string
	}{
		{"node agent", func() { *logsOn = true; *eventsOn, *azureOn, *serviceGraphOn = false, false, false }, "kubescrape-agent-x7k2p", "node-1"},
		{"events singleton", func() { perNodeOff(); *eventsOn, *azureOn, *serviceGraphOn = true, false, false }, "kubescrape-events-5d9f", "kubescrape-events-5d9f"},
		{"trace tier shard", func() { perNodeOff(); *eventsOn, *azureOn, *serviceGraphOn = false, false, true }, "kubescrape-traces-0", "kubescrape-traces-0"},
		{"singleton with no pod name", func() { perNodeOff(); *eventsOn, *azureOn, *serviceGraphOn = true, false, false }, "", "node-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.set()
			selfInstanceName = func() string { return tc.pod }
			res := agentSelfResource(*nodeName).Attributes()
			got := summaryLines(t, agentConfig{})["effective identity"]
			for key, attr := range map[string]string{
				"serviceName": "service.name",
				"instance":    "service.instance.id",
				"namespace":   "k8s.namespace.name",
			} {
				want := ""
				if v, ok := res.Get(attr); ok {
					want = v.AsString()
				}
				if got[key] != want {
					t.Errorf("summary %s = %q, but the stamped resource's %s is %q", key, got[key], attr, want)
				}
			}
			if got["instance"] != tc.wantInst || got["serviceName"] != agentServiceName {
				t.Errorf("serviceName/instance = %q/%q, want %s/%s", got["serviceName"], got["instance"], agentServiceName, tc.wantInst)
			}
		})
	}
}

// The summary is logged on every start, so it must never hold a credential.
func TestEffectiveConfigDumpCarriesPathsNotCredentials(t *testing.T) {
	restoreSummaryFlags(t)
	tokenFile, ca := *otlpBearer, *otlpCAFile
	t.Cleanup(func() { *otlpBearer, *otlpCAFile = tokenFile, ca })
	*otlpBearer = "/var/run/secrets/otlp/token"
	*otlpCAFile = "/etc/ssl/collector-ca.pem"

	dest := summaryLines(t, agentConfig{})["effective destinations"]
	if dest["otlpBearerTokenFile"] != "/var/run/secrets/otlp/token" {
		t.Errorf("otlpBearerTokenFile = %q, want the path", dest["otlpBearerTokenFile"])
	}
	for k, v := range dest {
		if strings.Contains(strings.ToLower(k), "token") && !strings.HasSuffix(k, "File") {
			t.Errorf("destination key %q=%q looks like a credential rather than a path to one", k, v)
		}
	}
}

// The bounds are printed as in force, not as typed: 0 means "the default" and
// would read as unbounded. They also govern the tier's application ports.
func TestEffectiveLimitsReportTheIngestBoundsInForce(t *testing.T) {
	restoreSummaryFlags(t)
	inflight, recv := *ingestMaxInFlight, *ingestGRPCMaxRecv
	sgIngest, sgGRPC, sgHTTP := *serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP
	t.Cleanup(func() {
		*ingestMaxInFlight, *ingestGRPCMaxRecv = inflight, recv
		*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = sgIngest, sgGRPC, sgHTTP
	})
	check := func(what, wantInFlight, wantRecv string) {
		t.Helper()
		limits := summaryLines(t, agentConfig{})["effective limits"]
		if got := limits["ingestMaxInFlight"]; got != wantInFlight {
			t.Errorf("%s: ingestMaxInFlight = %q, want %q (the bound in force)", what, got, wantInFlight)
		}
		if got := limits["ingestGRPCMaxRecvBytes"]; got != wantRecv {
			t.Errorf("%s: ingestGRPCMaxRecvBytes = %q, want %q (the cap in force)", what, got, wantRecv)
		}
	}

	*ingestOn, *serviceGraphOn = true, false
	*ingestMaxInFlight, *ingestGRPCMaxRecv = 0, 0
	check("default -ingest", "32", "4194304")

	*ingestMaxInFlight, *ingestGRPCMaxRecv = 8, 16<<20
	check("explicit -ingest", "8", "16777216")

	// The trace tier: -ingest is off, but the same bounds apply.
	*ingestOn, *serviceGraphOn = false, true
	*ingestMaxInFlight, *ingestGRPCMaxRecv = 0, 0
	*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = true, ":4317", ":4318"
	check("trace tier", "32", "4194304")

	// No listener these bounds govern.
	*serviceGraphIngest = false
	if limits := summaryLines(t, agentConfig{})["effective limits"]; limits["ingestMaxInFlight"] != "" || limits["ingestGRPCMaxRecvBytes"] != "" {
		t.Errorf("no ingest listener runs, yet the ingest bounds were reported: %v", limits)
	}
}

// Only the tier re-shards. Elsewhere the section is inert, and reporting a ring
// would contradict the tier-only-sections line.
func TestServiceGraphForwardingIsReportedOnlyOnTheTier(t *testing.T) {
	restoreSummaryFlags(t)
	cfg := agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{
		StatefulSet: "kubescrape-traces", Namespace: "monitoring", Replicas: 3,
	}}

	*serviceGraphOn = false
	lines := summaryLines(t, cfg)
	if fwd, ok := lines["service-graph forwarding"]; ok {
		t.Errorf("a node agent reported forwarding traces it never receives: %v", fwd)
	}
	var inert string
	for msg, pairs := range lines {
		if strings.HasPrefix(msg, "tier-only config sections present") {
			inert = pairs["sections"]
		}
	}
	if !strings.Contains(inert, "serviceGraphShards") {
		t.Errorf("off the tier the section must be reported inert, got sections=%q", inert)
	}

	*serviceGraphOn = true
	if got := summaryLines(t, cfg)["service-graph forwarding"]["shards"]; got != "3" {
		t.Errorf("on the tier the forwarding line must name the ring: shards=%q, want 3", got)
	}
}

// Explicit endpoints are the ring; a shard count left in the flags is not.
func TestServiceGraphForwardingCountsExplicitEndpoints(t *testing.T) {
	restoreSummaryFlags(t)
	defer restoreServiceGraphFlags(t)()
	*serviceGraphOn = true
	cfg := agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{Endpoints: []string{"sg-a:4319", "sg-b:4319"}}}

	for _, flag := range []int{0, 5} {
		*serviceGraphShards = flag
		if got := summaryLines(t, cfg)["service-graph forwarding"]["shards"]; got != "2" {
			t.Errorf("-service-graph-shards=%d beside two explicit endpoints: shards=%q, want 2", flag, got)
		}
	}
}

// A gate that never clears stops the rollout silently, so the watchdog must name
// it.
func TestReadinessWatchWarnsAboutAGateThatWillNotClear(t *testing.T) {
	grace, rewarn := readinessGrace, readinessReWarn
	readinessGrace, readinessReWarn = 10*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { readinessGrace, readinessReWarn = grace, rewarn })

	r := newReadiness()
	r.require(gateMetadata)
	var buf testsupport.LogBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx, slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)))
	}()
	deadline := time.After(2 * time.Second)
	for !strings.Contains(buf.String(), gateMetadata) {
		select {
		case <-deadline:
			t.Fatalf("no warning naming the pending gate after the grace:\n%s", buf.String())
		case <-time.After(time.Millisecond):
		}
	}
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Errorf("the pending gate was reported below WARN:\n%s", buf.String())
	}
	cancel()
	<-done
	if !strings.Contains(buf.String(), "shutting down before becoming ready") {
		t.Errorf("a pod killed before it ever became ready did not say so:\n%s", buf.String())
	}
}

// Info stays quiet in steady state.
func TestReadinessWatchReportsReadyOnceAndReturns(t *testing.T) {
	grace, rewarn := readinessGrace, readinessReWarn
	readinessGrace, readinessReWarn = 10*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { readinessGrace, readinessReWarn = grace, rewarn })

	r := newReadiness()
	done := r.gate(gateMetadata)
	done()
	var buf testsupport.LogBuffer
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		r.watch(context.Background(), slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)))
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("watch did not return once every gate was satisfied")
	}
	if n := strings.Count(buf.String(), "msg=ready"); n != 1 {
		t.Errorf("logged %d ready lines, want exactly 1:\n%s", n, buf.String())
	}
	if strings.Contains(buf.String(), "level=WARN") {
		t.Errorf("an agent that became ready immediately warned about it:\n%s", buf.String())
	}
}

// states() is what obs.RegisterReadiness publishes for alerting.
func TestReadinessStatesReportEveryGate(t *testing.T) {
	r := newReadiness()
	r.require("a")
	satisfy := r.gate("b")
	if got := r.states(); len(got) != 2 || got["a"] || got["b"] {
		t.Fatalf("states = %v, want both gates present and pending", got)
	}
	satisfy()
	if got := r.states(); !got["b"] || got["a"] {
		t.Errorf("states = %v, want b satisfied and a pending", got)
	}
}

// An empty -listen also removes /readyz, so nothing gates a rolling update. It is
// legal, but both a start and -check-config must warn.
func TestEmptyListenIsWarnedAboutRatherThanSilent(t *testing.T) {
	addr := *listen
	t.Cleanup(func() { *listen = addr })
	*listen = ""

	if got := warnText(agentConfig{}); !strings.Contains(got, "-listen is empty") || !strings.Contains(got, "/readyz") {
		t.Errorf("configWarnings did not say that readiness is unprobeable with no -listen:\n%s", got)
	}
	*listen = ":8080"
	if got := warnText(agentConfig{}); strings.Contains(got, "-listen is empty") {
		t.Errorf("a set -listen was reported empty:\n%s", got)
	}
}

func TestTierWithoutApplicationPortsIsWarnedByTheDryRun(t *testing.T) {
	withServiceGraph(t)
	on, g, h := *serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP
	t.Cleanup(func() { *serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = on, g, h })

	const want = "the trace tier accepts no application pushes"
	*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = true, ":4317", ""
	if got := warnText(agentConfig{}); strings.Contains(got, want) {
		t.Fatalf("a tier serving gRPC was reported as accepting nothing:\n%s", got)
	}
	*serviceGraphIngestGRPC = ""
	if got := warnText(agentConfig{}); !strings.Contains(got, want) {
		t.Errorf("both application listeners empty, and -check-config said nothing:\n%s", got)
	}
	*serviceGraphIngest, *serviceGraphIngestGRPC = false, ":4317"
	if got := warnText(agentConfig{}); !strings.Contains(got, want) {
		t.Errorf("-service-graph-ingest=false, and -check-config said nothing:\n%s", got)
	}
}
