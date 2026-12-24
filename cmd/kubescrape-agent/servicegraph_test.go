// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	mathrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// The tier must not start by default, and the chart and docs quote these
// defaults.
func TestServiceGraphIsOffByDefault(t *testing.T) {
	if *serviceGraphOn {
		t.Error("-service-graph defaults to on")
	}
	if *serviceGraphShards != 0 {
		t.Errorf("-service-graph-shards defaults to %d, want 0", *serviceGraphShards)
	}
	if *serviceGraphEndpoint != "" || *serviceGraphToken != "" || *serviceGraphHTTPListen != "" {
		t.Errorf("a service-graph address/credential defaults to non-empty: endpoint=%q token=%q http=%q",
			*serviceGraphEndpoint, *serviceGraphToken, *serviceGraphHTTPListen)
	}
	if *serviceGraphListen != ":4319" {
		t.Errorf("-service-graph-listen defaults to %q, want :4319", *serviceGraphListen)
	}
	if *serviceGraphIv != time.Minute {
		t.Errorf("-service-graph-interval defaults to %v, want 1m", *serviceGraphIv)
	}
	// The receiver and the sending shard take the port from different settings, so
	// their defaults must match.
	if _, port, err := net.SplitHostPort(*serviceGraphListen); err != nil {
		t.Errorf("-service-graph-listen %q is not host:port: %v", *serviceGraphListen, err)
	} else if port != strconv.Itoa(servicegraph.DefaultShardPort) {
		t.Errorf("the internal receiver listens on %s by default but a hop dials %d: a config naming neither port talks to the wrong one",
			port, servicegraph.DefaultShardPort)
	}
	// An internal hop sent to an application port would be enriched and sharded
	// again. The forwarded marker refuses that; distinct defaults avoid it.
	for _, app := range []string{*serviceGraphIngestGRPC, *serviceGraphIngestHTTP} {
		if app == *serviceGraphListen {
			t.Errorf("the internal receiver and an application listener share %q: an internal hop would re-enter the entry path", app)
		}
	}

	p := testPipelines(t)
	if err := p.startServiceGraph(t.Context()); err != nil {
		t.Fatalf("startServiceGraph with the feature off: %v", err)
	}
	if pending := p.ready.pending(); len(pending) != 0 {
		t.Errorf("registered readiness gates with the feature off: %v", pending)
	}
	r, err := serviceGraphResharder(nil, p.log)
	if err != nil {
		t.Fatalf("building a resharder with nothing configured: %v", err)
	}
	if r != nil {
		t.Error("built a resharder with no shards configured")
	}
}

// A single-shard tier has nothing to re-shard, so it needs no ring.
func TestSingleShardTierNeedsNoRing(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphShards = 1
	*serviceGraphEndpoint = ""
	cfg, err := serviceGraphShardConfig(nil)
	if err != nil {
		t.Fatalf("a single-shard tier was rejected: %v", err)
	}
	if cfg.Enabled() {
		t.Error("a single-shard tier claims a shard set to address")
	}
	r, err := serviceGraphResharder(nil, slog.New(slog.DiscardHandler))
	if err != nil || r != nil {
		t.Errorf("serviceGraphResharder = %v, %v; want nil, nil", r, err)
	}
}

func TestValidateConfigAcceptsServiceGraphSections(t *testing.T) {
	cfg := agentConfig{
		ServiceGraph: &servicegraph.Config{
			Wait: "5s", MaxItems: 1000, MaxCardinality: 5000,
			StaleAfter:       "10m",
			HistogramBuckets: []float64{0.1, 0.25, 1, 5},
			Dimensions:       []string{"http.route"},
		},
		ServiceGraphShards: &servicegraph.ReshardConfig{
			StatefulSet: "kubescrape-servicegraph", Replicas: 3,
			Namespace: "monitoring", Port: 4319, Self: "kubescrape-servicegraph-1",
		},
	}
	if err := validateConfig(cfg, ""); err != nil {
		t.Fatalf("rejected a config a real start accepts: %v", err)
	}
}

// The documented YAML must decode through loadAgentConfig. Decoding is strict and
// goes through encoding/json, so one undecodable field (such as a time.Duration)
// rejects the whole file on every workload.
func TestServiceGraphDocumentedYAMLDecodes(t *testing.T) {
	// Copied from docs/CONFIGURATION-TRACES.md and charts/kubescrape/values.yaml.
	const doc = `
serviceGraph:
  wait: 10s
  maxItems: 10000
  maxCardinality: 20000
  staleAfter: 15m
  histogramBuckets: [0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 12.8]
  exemplars: true
  dimensions: [http.route]
  virtualNodePeerAttributes: [peer.service, db.name, db.system]
serviceGraphShards:
  statefulSet: kubescrape-servicegraph
  replicas: 2
  namespace: monitoring
  port: 4319
`
	path := filepath.Join(t.TempDir(), "agent.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadAgentConfig(path)
	if err != nil {
		t.Fatalf("the documented service-graph YAML does not load: %v", err)
	}
	if cfg.ServiceGraph == nil || cfg.ServiceGraph.Wait != "10s" || cfg.ServiceGraph.StaleAfter != "15m" {
		t.Fatalf("serviceGraph decoded as %+v", cfg.ServiceGraph)
	}
	if err := validateConfig(*cfg, ""); err != nil {
		t.Fatalf("validateConfig rejected the documented config: %v", err)
	}
	if got := servicegraph.NewProcessor(*cfg.ServiceGraph, nil, slog.New(slog.DiscardHandler)).Wait(); got != 10*time.Second {
		t.Errorf("pairing window = %v, want 10s", got)
	}
}

// A half-configured shard set must be refused: it forwards nothing and looks the
// same as the feature being off.
func TestValidateConfigRejectsBadServiceGraph(t *testing.T) {
	cases := []struct {
		name string
		cfg  agentConfig
		want string
	}{
		{
			"buckets out of order",
			agentConfig{ServiceGraph: &servicegraph.Config{HistogramBuckets: []float64{1, 0.5}}},
			"serviceGraph",
		},
		{
			"zero bucket bound",
			agentConfig{ServiceGraph: &servicegraph.Config{HistogramBuckets: []float64{0, 1}}},
			"serviceGraph",
		},
		{
			"negative wait",
			agentConfig{ServiceGraph: &servicegraph.Config{Wait: "-1s"}},
			"wait",
		},
		{
			"unparseable wait",
			agentConfig{ServiceGraph: &servicegraph.Config{Wait: "ten seconds"}},
			`serviceGraph.wait "ten seconds"`,
		},
		{
			"unparseable staleAfter",
			agentConfig{ServiceGraph: &servicegraph.Config{StaleAfter: "quarter of an hour"}},
			`serviceGraph.staleAfter "quarter of an hour"`,
		},
		{
			"negative cardinality cap",
			agentConfig{ServiceGraph: &servicegraph.Config{MaxCardinality: -1}},
			"serviceGraph",
		},
		{
			"a shard template naming no shards",
			agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{StatefulSet: "sg"}},
			"replicas",
		},
		{
			"a shard count addressing nothing",
			agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{Replicas: 3}},
			"statefulSet",
		},
		{
			"an empty explicit endpoint",
			agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{Endpoints: []string{"sg-0:4319", "  "}}},
			"endpoints[1]",
		},
		{
			"unknown shard protocol",
			agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{
				StatefulSet: "sg", Replicas: 1, Protocol: "quic",
			}},
			"protocol",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The shard section is only validated on the tier
			// (TestShardSectionIsIgnoredOffTheTier).
			if tc.cfg.ServiceGraphShards != nil {
				tierOn(t)
			}
			err := validateConfig(tc.cfg, "")
			if err == nil {
				t.Fatal("validateConfig accepted an invalid service-graph config")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name the offending field (%q)", err, tc.want)
			}
		})
	}
}

// cumagg.Store.Run would replace a non-positive period with a minute while the
// startup lines print the typed value.
func TestTraceTierExportIntervalsMustBePositive(t *testing.T) {
	for _, tc := range []struct {
		flag string
		v    *time.Duration
	}{
		{"ingest-span-metrics-interval", spanMetricsIv},
		{"service-graph-interval", serviceGraphIv},
	} {
		for _, v := range []time.Duration{0, -time.Second} {
			old := *tc.v
			typedFlags(t, tc.flag)
			*tc.v = v
			err := validateConfig(agentConfig{}, "")
			*tc.v = old
			if err == nil {
				t.Fatalf("accepted -%s=%s", tc.flag, v)
			}
			for _, want := range []string{"-" + tc.flag, "positive duration"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %q", err, want)
				}
			}
		}
		typedFlags(t, tc.flag)
		if err := validateConfig(agentConfig{}, ""); err != nil {
			t.Fatalf("refused the default -%s=%s: %v", tc.flag, *tc.v, err)
		}
	}
}

// The receiver takes spans from every pod and must never be unauthenticated. The
// chart omits the token flag when no Secret is configured and relies on this
// refusal.
func TestServiceGraphShardRequiresATokenFile(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphOn = true
	*serviceGraphToken = ""

	err := validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("-service-graph without -service-graph-token-file was accepted: the span receiver would be open to the whole cluster")
	}
	if !strings.Contains(err.Error(), "-service-graph-token-file") {
		t.Fatalf("error %q does not name the missing flag", err)
	}

	// Shape only: a dry run does not check that the file exists.
	*serviceGraphToken = "/etc/kubescrape/service-graph/token"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("rejected a shard config a real start accepts: %v", err)
	}

	// A shard with no listener receives nothing, so -check-config must refuse it as
	// the start does.
	*serviceGraphListen, *serviceGraphHTTPListen = "", ""
	err = validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("-service-graph with neither listen address was accepted: the shard would receive nothing")
	}
	if !strings.Contains(err.Error(), "-service-graph-listen") {
		t.Fatalf("error %q does not name the missing flag", err)
	}
	*serviceGraphHTTPListen = ":4320"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("the HTTP receiver alone was rejected: %v", err)
	}
	*serviceGraphListen, *serviceGraphHTTPListen = ":4319", ""
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("the gRPC receiver alone was rejected: %v", err)
	}

	// A start must refuse an unreadable token file, not listen with no accepted
	// token.
	*serviceGraphToken = filepath.Join(t.TempDir(), "not-there")
	p := testPipelines(t)
	if err := p.startServiceGraph(t.Context()); err == nil {
		t.Fatal("the shard started with an unreadable token file")
	}
}

// The internal receiver acks spans before the tail buffer decides them, so every
// step that can fail must run before it is served.
func TestServiceGraphReceiverIsNotServedWhenTheResharderFails(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	*serviceGraphOn, *serviceGraphToken = true, tokenFile
	*serviceGraphListen, *serviceGraphHTTPListen = testsupport.FreeAddr(t), ""
	*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = true, testsupport.FreeAddr(t), ""
	// serviceGraphShardConfig refuses a URL; this drives the start path's refusal.
	*serviceGraphShards, *serviceGraphEndpoint = 2, "http://sg.monitoring.svc:4319"

	p := testPipelines(t)
	p.out = nopExporter{}
	err := p.startServiceGraph(t.Context())
	if err == nil || !strings.Contains(err.Error(), "service-graph shards") {
		t.Fatalf("startServiceGraph = %v, want the resharder's refusal", err)
	}
	if _, wired := p.ready.states()[gateServiceGraph]; wired {
		t.Fatal("the internal receiver was wired (its readiness gate is registered) before the resharder failed: it can ack sibling pushes to a shard that never starts")
	}
	if c, err := net.DialTimeout("tcp", *serviceGraphListen, 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("the internal receiver is listening after a start that failed")
	}
}

// The chart configures the ring through flags alone, passing the headless
// Service, from which the per-pod addresses must be derived.
func TestServiceGraphEndpointFlagDerivesTheShardTemplate(t *testing.T) {
	defer restoreServiceGraphFlags(t)()

	*serviceGraphEndpoint = "kubescrape-servicegraph.monitoring.svc:4319"
	*serviceGraphShards = 2
	cfg, err := serviceGraphShardConfig(nil)
	if err != nil {
		t.Fatalf("the chart's own endpoint was rejected: %v", err)
	}
	// The StatefulSet and its governing Service share one name.
	if cfg.StatefulSet != "kubescrape-servicegraph" || cfg.Service != "kubescrape-servicegraph" {
		t.Errorf("statefulSet/service = %q/%q, want kubescrape-servicegraph", cfg.StatefulSet, cfg.Service)
	}
	if cfg.Namespace != "monitoring" || cfg.Port != 4319 || cfg.Replicas != 2 {
		t.Errorf("namespace/port/replicas = %q/%d/%d, want monitoring/4319/2", cfg.Namespace, cfg.Port, cfg.Replicas)
	}
	if !cfg.Enabled() {
		t.Error("the flag-only form is not Enabled(): the chart's deployment would forward nothing")
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("the flag-derived config does not validate: %v", err)
	}

	// Only the first two labels are kept; shardTargets adds the .svc suffix.
	*serviceGraphEndpoint = "sg.mon.svc.cluster.local:4319"
	if cfg, err = serviceGraphShardConfig(nil); err != nil {
		t.Fatalf("a fully-qualified endpoint was rejected: %v", err)
	}
	if cfg.StatefulSet != "sg" || cfg.Namespace != "mon" {
		t.Errorf("statefulSet/namespace = %q/%q, want sg/mon", cfg.StatefulSet, cfg.Namespace)
	}

	// No namespace label: the agent's own is resolved at start.
	*serviceGraphEndpoint = "sg:4319"
	if cfg, err = serviceGraphShardConfig(nil); err != nil || cfg.Namespace != "" {
		t.Fatalf("bare host: cfg.Namespace = %q, err = %v; want empty (the agent's own namespace resolves at start)", cfg.Namespace, err)
	}
}

// Half a pair addresses nothing, or a ring of unknown size.
func TestServiceGraphFlagPairsMustBeComplete(t *testing.T) {
	defer restoreServiceGraphFlags(t)()

	*serviceGraphShards = 2
	*serviceGraphEndpoint = ""
	if _, err := serviceGraphShardConfig(nil); err == nil || !strings.Contains(err.Error(), "-service-graph-endpoint") {
		t.Fatalf("a shard count with nothing to address: err = %v, want one naming -service-graph-endpoint", err)
	}

	*serviceGraphShards = 0
	*serviceGraphEndpoint = "sg.mon.svc:4319"
	if _, err := serviceGraphShardConfig(nil); err == nil || !strings.Contains(err.Error(), "-service-graph-shards") {
		t.Fatalf("an endpoint with no shard count: err = %v, want one naming -service-graph-shards", err)
	}

	// The section's explicit endpoints are the whole ring, so no count is needed.
	explicit := &servicegraph.ReshardConfig{Endpoints: []string{"sg-a:4319", "sg-b:4319"}}
	if cfg, err := serviceGraphShardConfig(explicit); err != nil || !cfg.Enabled() {
		t.Fatalf("explicit endpoints beside -service-graph-endpoint and no shard count: enabled = %v, err = %v; want accepted", cfg.Enabled(), err)
	}

	// A URL would end up inside a DNS name.
	*serviceGraphShards = 2
	*serviceGraphEndpoint = "http://sg.mon.svc:4319"
	if _, err := serviceGraphShardConfig(nil); err == nil {
		t.Fatal("a URL was accepted as the shard tier's Service address")
	}
}

// The section wins over the flags, or it could not be used in a deployment whose
// chart renders the flags.
func TestServiceGraphSectionWinsOverTheFlags(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphEndpoint = "kubescrape-servicegraph.monitoring.svc:4319"
	*serviceGraphShards = 2
	*serviceGraphToken = "/flag/token"

	sec := &servicegraph.ReshardConfig{
		Endpoints:       []string{"sg-a:4319", "sg-b:4319"},
		BearerTokenFile: "/section/token",
	}
	cfg, err := serviceGraphShardConfig(sec)
	if err != nil {
		t.Fatalf("merging the section with the flags: %v", err)
	}
	if len(cfg.Endpoints) != 2 || cfg.StatefulSet != "" {
		t.Errorf("explicit endpoints were overlaid with the flag template: %+v", cfg)
	}
	if cfg.BearerTokenFile != "/section/token" {
		t.Errorf("bearerTokenFile = %q, want the section's", cfg.BearerTokenFile)
	}
	if cfg.Replicas != 2 {
		t.Errorf("replicas = %d, want the flag's 2", cfg.Replicas)
	}

	// With no section the token flag is both the listener's credential and the
	// sender's.
	sec = nil
	if cfg, err = serviceGraphShardConfig(sec); err != nil || cfg.BearerTokenFile != "/flag/token" {
		t.Fatalf("bearerTokenFile = %q, err = %v; want the flag's on both sides", cfg.BearerTokenFile, err)
	}
}

// A shard's exporter against a sibling's receiver, on both transports. An
// unauthenticated push must reach neither the owner chain nor an ack: this port's
// input is final, so its resource attributes are never corrected.
func TestServiceGraphReceiverAuthenticatesAndPairs(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongPath := filepath.Join(dir, "wrong")
	if err := os.WriteFile(wrongPath, []byte("not-it"), 0o600); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	tok, err := bearer.NewRotating(tokenPath, log)
	if err != nil {
		t.Fatal(err)
	}

	var spans atomic.Int64
	ready := make(chan struct{})
	grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
	rcv := &sgReceiver{
		grpcAddr: grpcAddr,
		httpAddr: httpAddr,
		tokens:   tok.Tokens,
		cached:   tok.Cached,
		consume: func(_ context.Context, td ptrace.Traces) error {
			spans.Add(int64(td.SpanCount()))
			return nil
		},
		ready: sync.OnceFunc(func() { close(ready) }),
		log:   log,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(ctx) }()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver never became ready")
	}

	send := func(t *testing.T, endpoint, protocol, token string) error {
		t.Helper()
		c, err := otlpexport.New(otlpexport.Config{
			Endpoint: endpoint, Protocol: protocol, Insecure: true,
			BearerTokenFile: token, Compression: "gzip", Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		return c.ExportTraces(ctx, oneClientSpan())
	}

	unauthorized := obs.ServiceGraphUnauthorized.Value()
	if err := send(t, grpcAddr, "grpc", tokenPath); err != nil {
		t.Fatalf("an authenticated gRPC forward failed: %v", err)
	}
	if err := send(t, "http://"+httpAddr, "http", tokenPath); err != nil {
		t.Fatalf("an authenticated HTTP forward failed: %v", err)
	}
	if got := spans.Load(); got != 2 {
		t.Fatalf("pairing store saw %d spans, want 2 (one per transport)", got)
	}

	if d := obs.ServiceGraphUnauthorized.Value() - unauthorized; d != 0 {
		t.Errorf("the authenticated pushes counted %v refusals, want 0", d)
	}

	for _, tc := range []struct{ name, endpoint, protocol, token string }{
		{"gRPC, wrong token", grpcAddr, "grpc", wrongPath},
		{"HTTP, wrong token", "http://" + httpAddr, "http", wrongPath},
		{"gRPC, no token", grpcAddr, "grpc", ""},
		{"HTTP, no token", "http://" + httpAddr, "http", ""},
	} {
		before := obs.ServiceGraphUnauthorized.Value()
		if err := send(t, tc.endpoint, tc.protocol, tc.token); err == nil {
			t.Errorf("%s: the push was accepted", tc.name)
		}
		if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
			t.Errorf("%s: counted %v refusals, want 1", tc.name, d)
		}
	}
	if got := spans.Load(); got != 2 {
		t.Fatalf("a rejected push reached the pairing store (%d spans)", got)
	}

	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("Run returned %v on a cancelled shutdown, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}

type captureTraces struct {
	mu  sync.Mutex
	got []ptrace.Traces
	err error
}

func (c *captureTraces) ExportTraces(_ context.Context, td ptrace.Traces) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.got = append(c.got, td)
	return nil
}

func (c *captureTraces) spans() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, td := range c.got {
		n += td.SpanCount()
	}
	return n
}

// A forwarded marker on the application port means a misaddressed internal hop,
// which would be re-sharded on every pass. The refusal is permanent, or the
// sending shard would re-push it forever, and it is counted.
func TestApplicationPortRefusesAForwardedPayload(t *testing.T) {
	owner := &captureTraces{}
	resharder := servicegraph.NewResharderWithClients("sg-0", nil, 0, slog.New(slog.DiscardHandler))
	entry := &sgEntry{resharder: resharder, owner: owner}

	td := oneClientSpan()
	td.ResourceSpans().At(0).Resource().Attributes().PutBool(servicegraph.ForwardedMarker, true)

	err := entry.ExportTraces(context.Background(), td)
	if err == nil {
		t.Fatal("the application port accepted an already-re-sharded payload: an internal hop pointed here would amplify without bound")
	}
	if !otlpexport.IsPermanent(err) {
		t.Errorf("the refusal is retryable (%v); the sending shard would re-push it forever", err)
	}
	if !strings.Contains(err.Error(), servicegraph.ForwardedMarker) {
		t.Errorf("the error %q does not name the marker that caused it", err)
	}
	if owner.spans() != 0 {
		t.Error("a refused payload still reached the owner chain")
	}
	if st := resharder.Stats(); st.LoopsBlocked != 1 {
		t.Errorf("LoopsBlocked = %d, want 1 (the refused span)", st.LoopsBlocked)
	}
}

func TestApplicationPortRunsTheOwnerChainOnce(t *testing.T) {
	owner := &captureTraces{}
	entry := &sgEntry{resharder: nil, owner: owner} // single-shard tier

	if err := entry.ExportTraces(context.Background(), oneClientSpan()); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := owner.spans(); got != 1 {
		t.Errorf("the owner chain saw %d spans, want 1", got)
	}
}

// The internal receiver never re-shards, and it strips the marker, which would
// otherwise reach the collector as a resource attribute.
func TestInternalReceiverStripsTheMarkerAndIsTerminal(t *testing.T) {
	owner := &captureTraces{}
	consume := ownerReceive(owner)

	td := oneClientSpan()
	td.ResourceSpans().At(0).Resource().Attributes().PutBool(servicegraph.ForwardedMarker, true)
	if err := consume(context.Background(), td); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if owner.spans() != 1 {
		t.Fatalf("the owner chain saw %d spans, want 1", owner.spans())
	}
	if servicegraph.IsForwarded(owner.got[0]) {
		t.Error("the internal marker reached the owner chain, and from there the collector")
	}
}

// The receiving shard holds the only copy once it acks, so an owner chain failure
// must reach the sender.
func TestOwnerChainFailurePropagates(t *testing.T) {
	owner := &captureTraces{err: errors.New("collector unreachable")}
	if err := ownerReceive(owner)(context.Background(), oneClientSpan()); err == nil {
		t.Fatal("the internal receiver acked a payload the owner chain refused")
	}
	entry := &sgEntry{owner: owner}
	if err := entry.ExportTraces(context.Background(), oneClientSpan()); err == nil {
		t.Fatal("the application port acked a payload the owner chain refused")
	}
}

// A peer address that resolves to one of the tier's own pods was rewritten in
// flight, and would attribute an application's traces to a shard.
func TestPeerIsOurOwnWorkload(t *testing.T) {
	self := &kubemeta.Pod{
		Name: "kubescrape-servicegraph-0", Namespace: "monitoring", UID: "uid-self",
		Owners: []kubemeta.Owner{{Kind: "StatefulSet", Name: "kubescrape-servicegraph", UID: "sts-uid"}},
	}
	sibling := &kubemeta.Pod{
		Name: "kubescrape-servicegraph-3", Namespace: "monitoring", UID: "uid-sibling",
		Owners: []kubemeta.Owner{{Kind: "StatefulSet", Name: "kubescrape-servicegraph", UID: "sts-uid"}},
	}
	app := &kubemeta.Pod{
		Name: "checkout-7d9f8c6b5d-x2k9p", Namespace: "shop", UID: "uid-app",
		Owners: []kubemeta.Owner{{Kind: "ReplicaSet", Name: "checkout-7d9f", UID: "rs-uid"},
			{Kind: "Deployment", Name: "checkout", UID: "deploy-uid"}},
	}
	// In our namespace but not our workload.
	neighbour := &kubemeta.Pod{
		Name: "kubescrape-agent-abcde", Namespace: "monitoring", UID: "uid-ds",
		Owners: []kubemeta.Owner{{Kind: "DaemonSet", Name: "kubescrape-agent", UID: "ds-uid"}},
	}

	p := &pipelines{selfPod: func() *kubemeta.Pod { return self }}
	for _, tc := range []struct {
		name string
		pod  *kubemeta.Pod
		want bool
	}{
		{"ourselves (SNAT back to this pod)", self, true},
		{"a sibling shard (an internal hop, or a proxy on the tier)", sibling, true},
		{"an application", app, false},
		{"another workload in our namespace", neighbour, false},
		{"nothing resolved", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.peerIsOurOwnWorkload(tc.pod); got != tc.want {
				t.Errorf("peerIsOurOwnWorkload = %v, want %v", got, tc.want)
			}
		})
	}

	// Before the self lookup lands nothing is refused, since ownership is unknown.
	unknown := &pipelines{selfPod: func() *kubemeta.Pod { return nil }}
	if unknown.peerIsOurOwnWorkload(sibling) {
		t.Error("refused an attribution before this process knew its own pod")
	}
	if (&pipelines{}).peerIsOurOwnWorkload(sibling) {
		t.Error("refused an attribution with -self-attributes off")
	}
}

// testPipelines is the minimum a start function needs. What it starts stops with the
// test.
func testPipelines(t *testing.T) *pipelines {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	lc, _ := testLifecycle(t, log)
	return &pipelines{lc: lc, ready: newReadiness(), log: log}
}

// testLifecycle returns a lifecycle and what shuts it down, at the latest when the test
// ends.
func testLifecycle(t *testing.T, log *slog.Logger) (*lifecycle.Lifecycle, func() error) {
	ctx, stop := context.WithCancel(context.Background())
	lc := lifecycle.New(ctx, stop, log)
	end := sync.OnceValue(func() error {
		stop()
		return lc.End(nil)
	})
	t.Cleanup(func() { _ = end() })
	return lc, end
}

// restoreServiceGraphFlags snapshots the process-global flags this feature reads
// and returns the restore func.
func restoreServiceGraphFlags(t *testing.T) func() {
	t.Helper()
	on, listen, httpListen := *serviceGraphOn, *serviceGraphListen, *serviceGraphHTTPListen
	token, shards, endpoint := *serviceGraphToken, *serviceGraphShards, *serviceGraphEndpoint
	ingest, igrpc, ihttp := *serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP
	return func() {
		*serviceGraphOn, *serviceGraphListen, *serviceGraphHTTPListen = on, listen, httpListen
		*serviceGraphToken, *serviceGraphShards, *serviceGraphEndpoint = token, shards, endpoint
		*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = ingest, igrpc, ihttp
	}
}

// oneClientSpan is one CLIENT span, half of an edge.
func oneClientSpan() ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	span.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8})
	span.SetKind(ptrace.SpanKindClient)
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(time.Unix(1, 0)))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(time.Unix(1, int64(50*time.Millisecond))))
	return td
}

// A span counted on both the entry shard and its owner would inflate the metrics;
// one counted on neither would be lost.
func TestEverySpanReachesExactlyOneOwnerChain(t *testing.T) {
	// The sibling's owner chain, reached directly instead of over the wire.
	siblingOwner := &captureTraces{}
	sibling := &siblingShard{owner: siblingOwner}
	resharder := servicegraph.NewResharderWithClients("shard-0",
		map[string]servicegraph.TracesExporter{"shard-1": sibling}, 0, slog.New(slog.DiscardHandler))

	localOwner := &captureTraces{}
	entry := &sgEntry{resharder: resharder, owner: localOwner}

	// Enough traces to split across both shards. Built per push because Reshard
	// consumes its payload.
	const traces = 200
	push := func() ptrace.Traces {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		ss := rs.ScopeSpans().AppendEmpty()
		for i := range traces {
			sp := ss.Spans().AppendEmpty()
			sp.SetTraceID(pcommon.TraceID{byte(i), byte(i >> 8), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 1})
			sp.SetSpanID(pcommon.SpanID{byte(i), 2, 3, 4, 5, 6, 7, 8})
			sp.SetKind(ptrace.SpanKindClient)
		}
		return td
	}
	if err := entry.ExportTraces(context.Background(), push()); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}

	if localOwner.spans() == 0 || siblingOwner.spans() == 0 {
		t.Fatalf("the ring did not split: local=%d sibling=%d", localOwner.spans(), siblingOwner.spans())
	}
	if got := localOwner.spans() + siblingOwner.spans(); got != traces {
		t.Errorf("owner chains saw %d spans in total, want exactly %d", got, traces)
	}
	for _, batch := range siblingOwner.got {
		if servicegraph.IsForwarded(batch) {
			t.Fatal("the sibling's owner chain saw kubescrape's internal marker")
		}
	}
	// The entry shard holds the only copy, so a failed hop must fail the push.
	sibling.err = errors.New("shard down")
	if err := entry.ExportTraces(context.Background(), push()); err == nil {
		t.Fatal("the entry shard acked a push whose internal hop failed; those spans have no other copy")
	}
}

// siblingShard stands in for the network and the sibling's internal receiver.
type siblingShard struct {
	owner *captureTraces
	err   error
}

func (s *siblingShard) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if s.err != nil {
		return s.err
	}
	if !servicegraph.IsForwarded(td) {
		return errors.New("an internal hop arrived without the forwarded marker")
	}
	return ownerReceive(s.owner)(ctx, td)
}

// tierFixture is a three-shard tier seen from shard-0's application port.
type tierFixture struct {
	entry     *sgEntry
	resharder *servicegraph.Resharder
	local     *captureTraces
	sg1, sg2  *siblingShard
	logs      bytes.Buffer
}

func newTierFixture() *tierFixture {
	f := &tierFixture{
		local: &captureTraces{},
		sg1:   &siblingShard{owner: &captureTraces{}},
		sg2:   &siblingShard{owner: &captureTraces{}},
	}
	f.resharder = servicegraph.NewResharderWithClients("shard-0",
		map[string]servicegraph.TracesExporter{"shard-1": f.sg1, "shard-2": f.sg2}, 0,
		slog.New(slog.NewTextHandler(&f.logs, nil)))
	f.entry = &sgEntry{resharder: f.resharder, owner: f.local}
	return f
}

// push sends a payload whose traces reach every shard.
func (f *tierFixture) push() error {
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	for i := range 200 {
		sp := ss.Spans().AppendEmpty()
		sp.SetTraceID(pcommon.TraceID{byte(i), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 1})
		sp.SetSpanID(pcommon.SpanID{byte(i), 2, 3, 4, 5, 6, 7, 8})
	}
	return f.entry.ExportTraces(context.Background(), td)
}

var (
	errShardRefuses = &otlpexport.HTTPStatusError{Code: http.StatusBadRequest}
	errShardDown    = errors.New("connection refused")
)

func TestMixedShardFailureIsRetryable(t *testing.T) {
	f := newTierFixture()
	f.sg1.err, f.sg2.err = errShardRefuses, errShardDown

	err := f.push()
	if err == nil {
		t.Fatal("the push was acked although two shards refused their shares")
	}
	if otlpexport.IsPermanent(err) {
		t.Errorf("the push is refused as permanent (%v); the sender drops spans shard-2 would take on a retry", err)
	}
	if f.local.spans() != 0 {
		t.Error("the local spans were exported on a push the sender will repeat")
	}
}

func TestPermanentRefusalCostsOnlyItsOwnShare(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prior error
	}{
		{"shard was healthy", nil},
		{"shard was already failing", errShardDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTierFixture()
			if tc.prior != nil {
				f.sg1.err = tc.prior
				if err := f.push(); err == nil {
					t.Fatal("the push was acked although shard-1 was down")
				}
			}
			f.sg1.err = errShardRefuses
			localBefore, healthyBefore := f.local.spans(), f.sg2.owner.spans()

			err := f.push()
			if !otlpexport.IsPermanent(err) {
				t.Errorf("err = %v, want a permanent refusal: a retry would re-count the accepted shares", err)
			}
			if f.sg2.owner.spans() == healthyBefore {
				t.Error("the healthy shard was not sent its share")
			}
			if f.local.spans() == localBefore {
				t.Error("the entry shard's own spans were not exported")
			}
		})
	}
}

func TestOwnFailureBesideAPermanentRefusalIsRetryable(t *testing.T) {
	f := newTierFixture()
	f.sg1.err, f.local.err = errShardRefuses, errShardDown

	if err := f.push(); err == nil || otlpexport.IsPermanent(err) {
		t.Errorf("err = %v, want a retryable failure: the entry shard's own spans were not exported", err)
	}
}

// A shard known to be down is tried alone, before the healthy shards. One that
// answered with a refusal is not down, so the next push goes to every shard.
func TestPermanentRefusalDoesNotMarkTheShardDown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prior []error
	}{
		{"refusal", []error{errShardRefuses}},
		{"outage then refusal", []error{errShardDown, errShardRefuses}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTierFixture()
			for _, f.sg1.err = range tc.prior {
				if err := f.push(); err == nil {
					t.Fatalf("the push was acked although shard-1 answered %v", f.sg1.err)
				}
			}
			before := f.sg2.owner.spans()

			f.sg1.err = errShardDown
			if err := f.push(); err == nil {
				t.Fatal("the push was acked although shard-1 was down")
			}
			if f.sg2.owner.spans() == before {
				t.Error("the push after a permanent refusal was held back from the healthy shard")
			}
		})
	}
}

func TestRefusedSharesAreCountedAndLoggedByShard(t *testing.T) {
	f := newTierFixture()
	f.sg1.err, f.sg2.err = errShardRefuses, errShardDown
	if err := f.push(); err == nil {
		t.Fatal("the push was acked although two shards refused their shares")
	}
	if got := f.resharder.Stats().SendsFailed; got != 2 {
		t.Errorf("SendsFailed = %d, want 2", got)
	}
	var refused, down string
	for line := range strings.Lines(f.logs.String()) {
		switch {
		case strings.Contains(line, "shard=shard-1"):
			refused = line
		case strings.Contains(line, "shard=shard-2"):
			down = line
		}
	}
	if !strings.Contains(refused, "permanent") || strings.Contains(refused, "so the sender retries") {
		t.Errorf("shard-1's line = %q, want a permanent refusal that promises no retry", refused)
	}
	if !strings.Contains(down, "so the sender retries") {
		t.Errorf("shard-2's line = %q, want it to say the sender retries", down)
	}
}

// An over-cap gzip body must answer 413 and not fail decompression as a malformed
// 400. The sending shard drops the batch on either, but only a 413 makes it report
// the size limit to change (otlpexport.Diagnose).
func TestServiceGraphHTTPOversizedGzipIs413(t *testing.T) {
	rcv := &sgReceiver{
		httpAddr: testsupport.FreeAddr(t),
		tokens:   func() []string { return []string{"s3cr3t"} },
		cached:   func() []string { return []string{"s3cr3t"} },
		consume:  func(context.Context, ptrace.Traces) error { return nil },
		log:      slog.New(slog.DiscardHandler),
	}
	ready := make(chan struct{})
	rcv.ready = sync.OnceFunc(func() { close(ready) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(ctx) }()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver never became ready")
	}

	post := func(body []byte) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, "http://"+rcv.httpAddr+"/v1/traces", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set("Authorization", "Bearer s3cr3t")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}

	// Incompressible, so the compressed body itself exceeds the cap.
	raw := make([]byte, sgMaxRecvBytes()+(1<<20))
	rnd := mathrand.New(mathrand.NewSource(1))
	_, _ = rnd.Read(raw)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(raw)
	_ = zw.Close()
	if buf.Len() <= sgMaxRecvBytes() {
		t.Fatalf("test payload compressed to %d bytes, below the cap", buf.Len())
	}
	if code := post(buf.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized compressed body status = %d, want 413 (400 tells a kubescrape sender to drop the batch)", code)
	}

	// Zip bomb: small compressed, over the cap decompressed.
	var bomb bytes.Buffer
	zw = gzip.NewWriter(&bomb)
	_, _ = zw.Write(make([]byte, sgMaxRecvBytes()+2))
	_ = zw.Close()
	if code := post(bomb.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("zip-bomb status = %d, want 413", code)
	}

	// Not every read failure is a 413.
	req, _ := http.NewRequest(http.MethodPost, "http://"+rcv.httpAddr+"/v1/traces", bytes.NewReader([]byte("x")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer s3cr3t")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("wrong Content-Type status = %d, want 415", resp.StatusCode)
	}

	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// One ConfigMap serves every workload, but the shard flags are set only on the
// tier. A section completed by those flags must not be fatal elsewhere.
func TestShardSectionIsIgnoredOffTheTier(t *testing.T) {
	old := *serviceGraphOn
	*serviceGraphOn = false
	t.Cleanup(func() { *serviceGraphOn = old })

	for _, tc := range []struct {
		name  string
		shard *servicegraph.ReshardConfig
	}{
		{"template naming no shards", &servicegraph.ReshardConfig{StatefulSet: "sg"}},
		{"count addressing nothing", &servicegraph.ReshardConfig{Replicas: 3}},
		{"unknown protocol", &servicegraph.ReshardConfig{StatefulSet: "sg", Replicas: 1, Protocol: "quic"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateConfig(agentConfig{ServiceGraphShards: tc.shard}, ""); err != nil {
				t.Fatalf("a tier-only section was fatal on a workload that never reads it: %v", err)
			}
		})
	}

	tierOn(t)
	if err := validateConfig(agentConfig{ServiceGraphShards: &servicegraph.ReshardConfig{StatefulSet: "sg"}}, ""); err == nil {
		t.Error("the tier must still refuse a half-filled shard template")
	}
}

// tierOn enables the tier, with the token it refuses to start without.
func tierOn(t *testing.T) {
	t.Helper()
	on, tok := *serviceGraphOn, *serviceGraphToken
	*serviceGraphOn, *serviceGraphToken = true, "/flag/token"
	t.Cleanup(func() { *serviceGraphOn, *serviceGraphToken = on, tok })
}

// The floor must admit the sender's default split cap, or the internal hop
// rejects default-sized parts. A change of its value should be deliberate.
func TestSGMaxRecvFloorValue(t *testing.T) {
	if sgMaxRecvFloor != 4<<20 {
		t.Fatalf("sgMaxRecvFloor = %d, want %d (4 MiB): if otlpsplit.DefaultMaxBytes grew past 4 MiB this is expected — update the pin deliberately", sgMaxRecvFloor, 4<<20)
	}
	if sgMaxRecvFloor < otlpsplit.DefaultMaxBytes {
		t.Fatalf("sgMaxRecvFloor (%d) is below the sender's default split cap (%d): the internal hop would reject default-sized parts", sgMaxRecvFloor, otlpsplit.DefaultMaxBytes)
	}
}

// A negative -otlp-max-send-bytes disables splitting, so the receive cap must go
// too, or every share over the floor is rejected on each retry.
func TestSGMaxRecvBytesNegativeDisablesTheCapWithTheSplitting(t *testing.T) {
	old := *otlpMaxSendBytes
	defer func() { *otlpMaxSendBytes = old }()

	*otlpMaxSendBytes = -1
	if got := sgMaxRecvBytes(); got != math.MaxInt32 {
		t.Fatalf("sgMaxRecvBytes() with splitting disabled = %d, want unlimited (MaxInt32): a finite cap under an uncapped sender re-creates the rejection", got)
	}
	// The flag decides the cap only once it exceeds what the application ports admit.
	*otlpMaxSendBytes = 32 << 20
	if got := sgMaxRecvBytes(); got != 32<<20 {
		t.Fatalf("sgMaxRecvBytes() = %d, want the raised flag value 32 MiB", got)
	}
}

// otlpsplit sends a single span over the split cap alone, so the internal hop
// must accept anything an application port admits. Otherwise delivery depends on
// which shard owns the trace.
func TestSGMaxRecvBytesAdmitsEverythingTheApplicationPortsAdmit(t *testing.T) {
	oldSend, oldRecv := *otlpMaxSendBytes, *ingestGRPCMaxRecv
	defer func() { *otlpMaxSendBytes, *ingestGRPCMaxRecv = oldSend, oldRecv }()

	for _, tc := range []struct {
		name       string
		send, recv int
		atLeast    int
	}{
		{"defaults: the 16 MiB OTLP/HTTP body", 0, 0, 16 << 20},
		{"a split cap raised below the HTTP body", 8 << 20, 0, 16 << 20},
		{"an application gRPC cap raised past the HTTP body", 0, 64 << 20, 64 << 20},
		{"both raised", 32 << 20, 64 << 20, 64 << 20},
	} {
		*otlpMaxSendBytes, *ingestGRPCMaxRecv = tc.send, tc.recv
		got := sgMaxRecvBytes()
		// Enrichment adds to what the entry shard admitted.
		if want := tc.atLeast + sgEnrichHeadroom; got < want {
			t.Errorf("%s: sgMaxRecvBytes() = %d, below the %d an entry shard can forward as ONE part: a sibling-owned trace carrying one big span is refused while a locally-owned one is not", tc.name, got, want)
		}
		if want := otlpingest.MaxPushBytes(tc.recv) + sgEnrichHeadroom; got < want {
			t.Errorf("%s: sgMaxRecvBytes() = %d, below otlpingest.MaxPushBytes + headroom = %d", tc.name, got, want)
		}
	}
}

// A marked payload must be refused before enrichment, which would spend metadata
// lookups on it, against a peer that is a shard. The refusal must be permanent,
// or the sending shard re-pushes forever. Uses startServiceGraphIngest, because
// the hook has to be set there.
func TestApplicationPortRefusesAForwardedPayloadAboveEnrichment(t *testing.T) {
	var lookups atomic.Int64
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lookups.Add(1)
		http.NotFound(w, r) // only being asked matters
	}))
	defer metaSrv.Close()

	defer func(on bool, g, h string, shards int, ep string) {
		*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP = on, g, h
		*serviceGraphShards, *serviceGraphEndpoint = shards, ep
	}(*serviceGraphIngest, *serviceGraphIngestGRPC, *serviceGraphIngestHTTP, *serviceGraphShards, *serviceGraphEndpoint)
	*serviceGraphIngest = true
	*serviceGraphIngestGRPC, *serviceGraphIngestHTTP = testsupport.FreeAddr(t), testsupport.FreeAddr(t)
	*serviceGraphShards, *serviceGraphEndpoint = 0, "" // a single-shard tier

	builders, err := buildAttrs(nil)
	if err != nil {
		t.Fatal(err)
	}
	p := testPipelines(t)
	p.meta = metaclient.New(metaclient.Config{Base: metaSrv.URL, Timeout: 5 * time.Second})
	p.attrBuilders = builders

	owner := &captureTraces{}
	resharder, err := p.startResharder()
	if err != nil {
		t.Fatalf("startResharder: %v", err)
	}
	p.startServiceGraphIngest(owner, resharder)

	conn, err := grpc.NewClient(*serviceGraphIngestGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	grpcClient := ptraceotlp.NewGRPCClient(conn)

	sendGRPC := func(t *testing.T, td ptrace.Traces) error {
		t.Helper()
		var lastErr error
		for range 100 {
			_, lastErr = grpcClient.Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td))
			if status.Code(lastErr) != codes.Unavailable {
				return lastErr // bound: the server's own answer
			}
			time.Sleep(20 * time.Millisecond)
		}
		return lastErr
	}
	postHTTP := func(t *testing.T, td ptrace.Traces) int {
		t.Helper()
		body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		for range 100 {
			resp, err := http.Post("http://"+*serviceGraphIngestHTTP+"/v1/traces", "application/x-protobuf", bytes.NewReader(body))
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			defer func() { _ = resp.Body.Close() }()
			return resp.StatusCode
		}
		t.Fatal("the application HTTP listener never answered")
		return 0
	}

	// A container id the enricher would look up, so zero lookups proves the ordering.
	marked := func() ptrace.Traces {
		td := oneClientSpan()
		a := td.ResourceSpans().At(0).Resource().Attributes()
		a.PutStr("container.id", "cafe01")
		a.PutBool(servicegraph.ForwardedMarker, true)
		return td
	}

	if err := sendGRPC(t, marked()); status.Code(err) != codes.InvalidArgument {
		t.Errorf("gRPC refusal = %v (%v), want InvalidArgument: anything else has the sending shard re-push it forever", status.Code(err), err)
	} else if !strings.Contains(err.Error(), servicegraph.ForwardedMarker) {
		t.Errorf("the refusal %q does not name the marker that caused it", err)
	}
	if code := postHTTP(t, marked()); code != http.StatusBadRequest {
		t.Errorf("HTTP refusal status = %d, want 400 (otlpexport.IsPermanent reads it as do-not-retry)", code)
	}
	if n := lookups.Load(); n != 0 {
		t.Errorf("a refused payload cost %d metadata lookups; the guard runs above enrichment precisely so it costs none", n)
	}
	if owner.spans() != 0 {
		t.Errorf("a refused payload reached the owner chain (%d spans)", owner.spans())
	}

	// Unmarked, the same payload does consult the enricher.
	unmarked := func() ptrace.Traces {
		td := oneClientSpan()
		td.ResourceSpans().At(0).Resource().Attributes().PutStr("container.id", "cafe01")
		return td
	}
	if err := sendGRPC(t, unmarked()); err != nil {
		t.Fatalf("an ordinary application push over gRPC failed: %v", err)
	}
	if code := postHTTP(t, unmarked()); code != http.StatusOK {
		t.Fatalf("an ordinary application push over HTTP answered %d", code)
	}
	if lookups.Load() == 0 {
		t.Error("an accepted push consulted no metadata service; the refusal assertion above proves nothing")
	}
	if owner.spans() != 2 {
		t.Errorf("the owner chain saw %d spans, want 2 (one per transport)", owner.spans())
	}
}

// A sibling's payload arrives marked, so this port must accept it and strip the
// marker, which would otherwise reach every exported span.
func TestInternalPortStripsTheMarkerAndAccepts(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	tok, err := bearer.NewRotating(tokenPath, log)
	if err != nil {
		t.Fatal(err)
	}

	owner := &captureTraces{}
	ready := make(chan struct{})
	rcv := &sgReceiver{
		grpcAddr: testsupport.FreeAddr(t),
		httpAddr: testsupport.FreeAddr(t),
		tokens:   tok.Tokens,
		cached:   tok.Cached,
		consume:  ownerReceive(owner), // the production callback
		ready:    sync.OnceFunc(func() { close(ready) }),
		log:      log,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(ctx) }()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver never became ready")
	}

	send := func(t *testing.T, endpoint, protocol string) {
		t.Helper()
		c, err := otlpexport.New(otlpexport.Config{
			Endpoint: endpoint, Protocol: protocol, Insecure: true,
			BearerTokenFile: tokenPath, Compression: "gzip", Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		td := oneClientSpan()
		td.ResourceSpans().At(0).Resource().Attributes().PutBool(servicegraph.ForwardedMarker, true)
		if err := c.ExportTraces(ctx, td); err != nil {
			t.Fatalf("a marked %s forward to the internal port was refused: %v", protocol, err)
		}
	}
	send(t, rcv.grpcAddr, "grpc")
	send(t, "http://"+rcv.httpAddr, "http")

	if owner.spans() != 2 {
		t.Fatalf("the owner chain saw %d spans, want 2 (one per transport)", owner.spans())
	}
	for _, batch := range owner.got {
		if servicegraph.IsForwarded(batch) {
			t.Error("the internal marker reached the owner chain, and from there the collector")
		}
	}

	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}
