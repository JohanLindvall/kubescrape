// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

func selfPodFixture() *kubemeta.Pod {
	return &kubemeta.Pod{
		Name:      "kubescrape-agent-xyz",
		Namespace: "monitoring",
		UID:       "agent-uid",
		NodeName:  "node1",
		PodIP:     "10.1.2.3",
		Labels:    map[string]string{"app.kubernetes.io/name": "kubescrape-agent"},
		Owners:    []kubemeta.Owner{{Kind: "DaemonSet", Name: "kubescrape-agent"}},
	}
}

func built(t *testing.T, b *attrs.Builder, node func() *attrs.NodeInfo) pcommon.Map {
	t.Helper()
	res := pcommon.NewResource()
	selfBuild(b, node)(res, selfPodFixture())
	return res.Attributes()
}

func attrOf(t *testing.T, m pcommon.Map, key string) string {
	t.Helper()
	v, ok := m.Get(key)
	if !ok {
		return ""
	}
	return v.AsString()
}

func TestSelfBuildDefaults(t *testing.T) {
	a := built(t, nil, nil) // nil builder: defaults
	for _, tc := range []struct{ key, want string }{
		{"k8s.namespace.name", "monitoring"},
		{"k8s.pod.name", "kubescrape-agent-xyz"},
		{"k8s.pod.uid", "agent-uid"},
		{"k8s.pod.ip", "10.1.2.3"},
		{"k8s.node.name", "node1"},
		{"k8s.daemonset.name", "kubescrape-agent"},
		{"k8s.pod.label.app.kubernetes.io/name", "kubescrape-agent"},
		{"service.namespace", "monitoring"},
	} {
		if got := attrOf(t, a, tc.key); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.key, got, tc.want)
		}
	}
	// The process cannot know which container it is, and a guess would mislabel
	// every self-metric.
	if got := attrOf(t, a, "k8s.container.name"); got != "" {
		t.Errorf("k8s.container.name = %q; want none", got)
	}
}

// The `self` pipeline's static attributes and templates reach the agent's own
// metrics.
func TestSelfBuildAppliesConfiguredPipeline(t *testing.T) {
	b, err := attrs.NewBuilders(&attrs.Config{
		Static: map[string]string{"k8s.cluster.name": "prod-eu"},
		Pipelines: map[string]*attrs.Config{"self": {
			Attributes: map[string]string{"zone": `{{ with .Node }}{{ index .Labels "zone" }}{{ end }}`},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	node := func() *attrs.NodeInfo {
		return &attrs.NodeInfo{Name: "node1", Labels: map[string]string{"zone": "eu-1a"}}
	}
	a := built(t, b.Self, node)
	if got := attrOf(t, a, "k8s.cluster.name"); got != "prod-eu" {
		t.Errorf("k8s.cluster.name = %q, want prod-eu", got)
	}
	if got := attrOf(t, a, "zone"); got != "eu-1a" {
		t.Errorf("zone = %q, want eu-1a", got)
	}
}

type metricsCapture struct{ md pmetric.Metrics }

func (c *metricsCapture) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.md = md
	return nil
}

// -self-attributes-refresh=0 disables the lookup, not the stamp. selfmeta.Wrap
// does not wrap for a nil pod source, so returning nil would lose the `self`
// pipeline's static attributes.
func TestSelfAttributesRefreshZeroKeepsTheStaticAttributes(t *testing.T) {
	defer func(on bool, refresh, intv time.Duration) {
		*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv = on, refresh, intv
	}(*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv)
	*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv = true, 0, time.Minute

	pod := startSelfPod(context.Background(), nil, slog.New(slog.DiscardHandler))
	if pod == nil {
		t.Fatal("-self-attributes-refresh=0 returned no pod source: the self pipeline is then skipped outright")
	}
	if p := pod(); p != nil {
		t.Fatalf("with the lookup off the pod must stay unresolved, got %+v", p)
	}

	b, err := attrs.NewBuilders(&attrs.Config{Static: map[string]string{"k8s.cluster.name": "prod-eu"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sink := &metricsCapture{}
	out := selfmeta.Wrap(sink, pod, selfBuild(b.Self, nil))
	md := pmetric.NewMetrics()
	m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	m.SetName("kubescrape_up")
	m.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	if err := out.ExportMetrics(context.Background(), md); err != nil {
		t.Fatal(err)
	}
	if got := attrOf(t, sink.md.ResourceMetrics().At(0).Resource().Attributes(), "k8s.cluster.name"); got != "prod-eu" {
		t.Fatalf("k8s.cluster.name = %q with -self-attributes-refresh=0, want prod-eu: the static attributes must not depend on the lookup", got)
	}

	// -self-attributes=false disables the stamp.
	*selfAttrsOn = false
	if startSelfPod(context.Background(), nil, slog.New(slog.DiscardHandler)) != nil {
		t.Fatal("-self-attributes=false must stamp nothing")
	}
}

// selfDescribing gates the own-pod lookup and a published gauge.
func TestSelfDescribing(t *testing.T) {
	set := func(selfMetrics time.Duration, tier, ingest bool) {
		*selfMetricsIntv, *serviceGraphOn, *ingestOn = selfMetrics, tier, ingest
	}
	defer set(*selfMetricsIntv, *serviceGraphOn, *ingestOn)

	for _, tc := range []struct {
		name               string
		selfMetrics        time.Duration
		tier, ingest, want bool
	}{
		{"self-metrics on", time.Minute, false, false, true},
		// The tier emits span and edge metrics under its own identity, whether or not
		// self-metrics are pushed.
		{"the trace tier", 0, true, false, true},
		{"a plain agent with logs/metrics ingest", 0, false, true, false},
		{"nothing self-describing", 0, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set(tc.selfMetrics, tc.tier, tc.ingest)
			if got := selfDescribing(); got != tc.want {
				t.Fatalf("selfDescribing() = %v, want %v", got, tc.want)
			}
		})
	}
}

// A singleton shares the DaemonSet's service.name, so taking the node as its
// instance would put two processes on one (job, instance).
func TestAgentSelfResourceSingletonInstance(t *testing.T) {
	defer func(e, a, l, m, c, n, j, i bool) {
		*eventsOn, *azureOn = e, a
		*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn = l, m, c, n, j, i
	}(*eventsOn, *azureOn, *logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn)

	*eventsOn, *azureOn = false, false
	res := agentSelfResource("node1")
	if v, _ := res.Attributes().Get("service.instance.id"); v.AsString() != "node1" {
		t.Errorf("per-node agent instance = %q; want the node", v.AsString())
	}

	// -events on the DaemonSet (agent.extraArgs) is not the singleton. Keying on the
	// flag alone would make the instance a pod name that changes per restart.
	*eventsOn = true
	*logsOn = true
	res = agentSelfResource("node1")
	if v, _ := res.Attributes().Get("service.instance.id"); v.AsString() != "node1" {
		t.Errorf("node agent with -events instance = %q; want the node", v.AsString())
	}

	// The singleton shape: a cluster-scoped pipeline with every per-node one off.
	*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn = false, false, false, false, false, false
	res = agentSelfResource("node1")
	v, _ := res.Attributes().Get("service.instance.id")
	if v.AsString() == "node1" || v.AsString() == "" {
		t.Errorf("singleton instance = %q; want its own pod, not the node it sits on", v.AsString())
	}
	if n, _ := res.Attributes().Get("k8s.node.name"); n.AsString() != "node1" {
		t.Errorf("k8s.node.name = %q; the node it runs on is still worth reporting", n.AsString())
	}
}

// Without a pod name, service.instance.id must stay absent, not empty:
// attrs.Identity treats a present key as set, so an empty value would merge every
// such process onto (job, instance="").
func TestAgentSelfResourceSingletonEmptyPodName(t *testing.T) {
	defer func(e, a, l, m, c, n, j, i bool) {
		*eventsOn, *azureOn = e, a
		*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn = l, m, c, n, j, i
	}(*eventsOn, *azureOn, *logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn)
	defer func(f func() string) { selfInstanceName = f }(selfInstanceName)

	// The singleton shape with no resolvable pod name.
	*eventsOn, *azureOn = true, false
	*logsOn, *metricsOn, *cadvisorOn, *nodeOn, *journaldOn, *ingestOn = false, false, false, false, false, false
	selfInstanceName = func() string { return "" }

	res := agentSelfResource("node1")
	v, ok := res.Attributes().Get("service.instance.id")
	if !ok {
		t.Fatalf("service.instance.id absent; want the derived node fallback")
	}
	if got := v.AsString(); got != "node1" {
		t.Fatalf("service.instance.id = %q; want the node fallback %q, never an empty string", got, "node1")
	}
}

// The namespace is half of the Prometheus job, so it must be present from the
// first export: adding it later renames the job of running cumulative series.
func TestAgentSelfResourceNamespaceAtStartup(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "monitoring")
	res := agentSelfResource("node1")
	a := res.Attributes()
	if v, _ := a.Get("k8s.namespace.name"); v.AsString() != "monitoring" {
		t.Fatalf("k8s.namespace.name = %q at startup", v.AsString())
	}
	if v, _ := a.Get("service.namespace"); v.AsString() != "monitoring" {
		t.Fatalf("service.namespace = %q at startup; the job must not change when the lookup lands", v.AsString())
	}
	if v, _ := a.Get("service.instance.id"); v.AsString() != "node1" {
		t.Fatalf("service.instance.id = %q; a namespace must not displace the node", v.AsString())
	}
}

// A hostNetwork pod's hostname is the node's, which only the node name reveals.
// Rejecting other hostnames would cost ordinary pods the by-name fallback, and a
// singleton would then share the node's instance with its DaemonSet agent.
func TestPodHostnameRejectsOnlyTheNodesOwnName(t *testing.T) {
	for _, tc := range []struct{ name, hostname, node, want string }{
		{"an ordinary pod", "kubescrape-agent-xyz", "node1", "kubescrape-agent-xyz"},
		{"hostNetwork: the hostname IS the node", "node1", "node1", ""},
		{"case differences are still the node", "Node1", "node1", ""},
		// With a kubelet --hostname-override the lookup 404s and is reported; reading it
		// as hostNetwork would skip the lookup silently.
		{"a hostname the node name does not match", "node1.internal", "node1", "node1.internal"},
		{"no node name to compare against", "node1", "", "node1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := podHostname(tc.hostname, tc.node); got != tc.want {
				t.Fatalf("podHostname(%q, %q) = %q, want %q", tc.hostname, tc.node, got, tc.want)
			}
		})
	}
}

func TestSelfPodNameUsesTheHostnameUnlessItIsTheNode(t *testing.T) {
	t.Setenv("POD_NAME", "")
	host, err := os.Hostname()
	if err != nil {
		t.Skip("no hostname")
	}
	defer func(n string) { *nodeName = n }(*nodeName)

	*nodeName = "some-other-node"
	if got := selfPodName(); got != host {
		t.Fatalf("selfPodName() = %q; want the hostname %q — an ordinary pod's name", got, host)
	}
	*nodeName = host
	if got := selfPodName(); got != "" {
		t.Fatalf("selfPodName() = %q; a hostNetwork pod's hostname is the NODE's and must not be looked up as a pod", got)
	}
	t.Setenv("POD_NAME", "kubescrape-agent-xyz")
	if got := selfPodName(); got != "kubescrape-agent-xyz" {
		t.Fatalf("selfPodName() = %q; $POD_NAME is authoritative wherever it is wired", got)
	}
}

// The peer-address lookup fails for hostNetwork, behind NAT or a proxy, and for a
// dual-stack pod's other family, so a 404 falls back to a lookup by name.
func TestSelfResolveFallsBackToPodByName(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "monitoring")
	t.Setenv("POD_NAME", "kubescrape-agent-xyz")
	var selfHits, nameHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/self":
			selfHits++
			http.Error(w, "no live pod with peer IP", http.StatusNotFound)
		case "/v1/pods/monitoring/kubescrape-agent-xyz":
			nameHits++
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(kubemeta.Pod{Name: "kubescrape-agent-xyz", Namespace: "monitoring", UID: "u1"})
		default:
			http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	pod, err := selfResolve(metaclient.New(metaclient.Config{Base: srv.URL, Timeout: time.Second}))(context.Background())
	if err != nil {
		t.Fatalf("resolve failed despite a resolvable name: %v", err)
	}
	if pod.Name != "kubescrape-agent-xyz" || pod.UID != "u1" {
		t.Fatalf("pod = %+v", pod)
	}
	if selfHits != 1 || nameHits != 1 {
		t.Fatalf("self=%d byName=%d; want the peer-address lookup tried first, then the fallback", selfHits, nameHits)
	}
}

// Without a name to fall back to, the peer-address error stands.
func TestSelfResolveWithoutIdentity(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no live pod with peer IP", http.StatusNotFound)
	}))
	defer srv.Close()
	defer func(p string) { selfmeta.SetNamespaceProjectionForTest(p) }(selfmeta.SetNamespaceProjectionForTest(filepath.Join(t.TempDir(), "nope")))

	if pod, err := selfResolve(metaclient.New(metaclient.Config{Base: srv.URL, Timeout: time.Second}))(context.Background()); err == nil {
		t.Fatalf("resolved %+v with no peer match and no name", pod)
	}
}

type recordingExporter struct{ metrics int }

func (r *recordingExporter) ExportLogs(context.Context, plog.Logs) error { return nil }
func (r *recordingExporter) ExportMetrics(context.Context, pmetric.Metrics) error {
	r.metrics++
	return nil
}

// Self-metrics skip the router and the debug tap. The router matches on
// k8s.namespace.name, so a route covering the agent's namespace would move them
// to an unbuffered tenant destination.
func TestSelfSinkBypassesTheRouterAndTheTap(t *testing.T) {
	routedChain, defaultChain := &recordingExporter{}, &recordingExporter{}
	md := pmetric.NewMetrics()
	// A gauge with a data point: transforms prune an empty metric.
	up := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	up.SetName("kubescrape_up")
	up.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)

	if got := selfSink(defaultChain, nil); got != selfmeta.Exporter(defaultChain) {
		t.Fatal("selfSink must hand the self chain the pre-routing exporter")
	}

	// Still the pre-routing chain, now transformed; not the wrapper's routed inner.
	prog, err := transform.Compile([]byte("metrics: |\n  def transform(batch):\n      for m in batch:\n          m.name = \"renamed\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	w := transform.Wrap(routedChain, nil, prog)
	sink := selfSink(defaultChain, w)
	if err := sink.ExportMetrics(context.Background(), md); err != nil {
		t.Fatal(err)
	}
	if defaultChain.metrics != 1 || routedChain.metrics != 0 {
		t.Fatalf("default=%d routed=%d with transforms; self-metrics must skip the routed chain",
			defaultChain.metrics, routedChain.metrics)
	}
	if fork, ok := sink.(*transform.Wrapper); !ok || fork.Active() != w.Active() {
		t.Fatal("the self chain must share the reloaded transform program")
	}
}

type countingTransport struct {
	next http.RoundTripper
	n    atomic.Int64
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return c.next.RoundTrip(r)
}

// The self-pod lookup has its own client but must use the transport it is given.
// Its own would hold one more idle connection per agent on the metadata service.
func TestSelfPodLookupRidesTheSharedMetadataTransport(t *testing.T) {
	defer func(on bool, refresh, intv time.Duration, url string) {
		*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv, *metadataURL = on, refresh, intv, url
	}(*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv, *metadataURL)

	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	*selfAttrsOn, *selfAttrsRefresh, *selfMetricsIntv, *metadataURL = true, time.Minute, time.Minute, srv.URL

	rt := &countingTransport{next: metaclient.NewTransport()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop the lookup before the server Close and flag restore; t.Context() ends after them
	if startSelfPod(ctx, rt, slog.New(slog.DiscardHandler)) == nil {
		t.Fatal("the lookup was not started")
	}
	for deadline := time.Now().Add(5 * time.Second); rt.n.Load() == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the self-pod lookup never went through the transport it was handed: it opened a connection pool of its own")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
