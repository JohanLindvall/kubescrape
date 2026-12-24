// SPDX-License-Identifier: MIT

package main

// The trace tier's wiring (-service-graph). Two kinds of listener:
//
//   - Application (-service-graph-ingest-grpc / -http): OTLP traces from any pod,
//     unauthenticated. Only here does the source address name the sender, so
//     payloads are enriched here and then re-sharded by trace id.
//   - Internal (-service-graph-listen): spans a sibling shard re-sharded to us,
//     authenticated with the shared token because they are taken as final. It is
//     terminal: nothing arriving here is enriched or re-sharded again.
//
// Both feed one owner chain (buildOwnerChain), which runs once per span, on the
// shard that owns its trace.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/spanmetrics"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tracesample"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// gateServiceGraph is satisfied once the internal receiver is bound. Not once it has
// received something: an idle new shard would never become ready and would block
// the StatefulSet rollout.
const gateServiceGraph = "service-graph-receiver"

// gateServiceGraphIngest is the same for the application listeners, which can fail
// independently.
const gateServiceGraphIngest = "service-graph-ingest"

// startServiceGraph starts the trace tier; it does nothing without -service-graph.
func (p *pipelines) startServiceGraph(ctx context.Context) error {
	if !*serviceGraphOn {
		return nil
	}
	var cfg servicegraph.Config
	if p.fileCfg.ServiceGraph != nil {
		cfg = *p.fileCfg.ServiceGraph
	}

	// Fatal: any pod can reach the internal listener, so it must never open without a
	// token to check against.
	tok, err := bearer.NewRotating(*serviceGraphToken, p.log)
	if err != nil {
		return fmt.Errorf("-service-graph-token-file: %w", err)
	}
	// Tokens() re-reads only when called, so without Run a rotation goes unnoticed
	// on a quiet listener and the revoked token stays accepted. Run is also the
	// only thing that refreshes the set the gRPC auth tap reads (sgReceiver.cached).
	//
	// Outside the lifecycle: it holds nothing, and a read on a wedged mount must not
	// delay the shutdown.
	go tok.Run(ctx)

	reg := servicegraph.NewRegistry(cfg, p.log)
	proc := servicegraph.NewProcessor(cfg, reg, p.log)
	obs.RegisterServiceGraphStats(func() obs.ServiceGraphStat {
		st := proc.Stats()
		return obs.ServiceGraphStat{
			Pending:     st.Items,
			Completed:   st.Completed,
			VirtualNode: st.VirtualNode,
			Unkeyable:   st.Unkeyable,
		}
	})

	// The edge's two services are data-point labels, never the emitting process's
	// identity.
	res := agentSelfResource(*nodeName)
	p.lc.Add(lifecycle.Aggregators, lifecycle.Part{
		Name: "service graph",
		Run: func(ctx context.Context) {
			var wg sync.WaitGroup
			wg.Go(func() { sweepServiceGraph(ctx, proc) })
			reg.Run(ctx, p.selfOut, *serviceGraphIv, res, p.log)
			wg.Wait()
		},
		Final: func(ctx context.Context) error {
			// A half-edge that came due during the shutdown is an edge. Those not yet
			// due are lost, by design.
			proc.Sweep()
			return reg.Export(ctx, p.selfOut, res)
		},
	})

	owner, err := p.buildOwnerChain(proc, reg)
	if err != nil {
		return err
	}
	// Acquire before serving: the resharder is the last step here that can fail, and a
	// start that is going to fail must not acknowledge pushes first.
	var resharder *servicegraph.Resharder
	if tierIngestOn() {
		if resharder, err = p.startResharder(); err != nil {
			return err
		}
	}

	rcv := &sgReceiver{
		grpcAddr: *serviceGraphListen,
		httpAddr: *serviceGraphHTTPListen,
		tokens:   tok.Tokens,
		cached:   tok.Cached,
		consume:  ownerReceive(owner),
		ready:    p.ready.gate(gateServiceGraph),
		log:      p.log,
	}
	p.spawn("service-graph receiver", func(ctx context.Context) {
		if err := rcv.Run(ctx); err != nil {
			// Fatal: a shard with a dead internal receiver would look healthy while
			// its siblings' pushes fail.
			p.lc.Fail("service-graph receiver", err)
		}
	})
	p.startServiceGraphIngest(owner, resharder)
	p.log.Info("trace tier started", "serviceGraphInternalGRPC", *serviceGraphListen, "serviceGraphInternalHTTP", *serviceGraphHTTPListen,
		"wait", proc.Wait(), "interval", *serviceGraphIv)
	return nil
}

// ownerReceive is the internal receiver's consume callback. It must strip the
// re-shard marker first, or a kubescrape.* resource attribute reaches the collector
// on every application span.
func ownerReceive(owner servicegraph.TracesExporter) func(context.Context, ptrace.Traces) error {
	return func(ctx context.Context, td ptrace.Traces) error {
		servicegraph.StripForwarded(td)
		return owner.ExportTraces(ctx, td)
	}
}

// buildOwnerChain assembles what happens to a span on the shard that owns its
// trace:
//
//	pair the edge -> derive RED metrics -> head sample -> tail sample -> export
//
// The two taps forward first and count only on success: a failed export goes back
// to the application, whose retry would otherwise be counted twice.
//
// Sampling must stay below both, which count requests: sampled input would report a
// fraction of the traffic as all of it.
//
// Head sampling comes before tail so that a dropped trace is never buffered. The
// two nest rather than compound, since both hash the trace id against the same
// threshold. The head's guard rails are per span, so keepErrors can hand the tail
// sampler a fragment of a trace.
//
// reg is nil when there are no edge metrics whose exemplars must follow the sampler.
func (p *pipelines) buildOwnerChain(proc *servicegraph.Processor, reg *servicegraph.Registry) (servicegraph.TracesExporter, error) {
	// Buffered passes forwarded traces through, since the sender owns the retry, but
	// spools what the tail sampler marks otlpexport.Own: those senders were already
	// acked.
	out, ok := p.out.(servicegraph.TracesExporter)
	if !ok {
		return nil, errors.New("exporter does not support traces")
	}
	chain := out
	if cfg := p.fileCfg.TailSampling; cfg.Enabled() { // nil-receiver safe
		if p.transforms != nil {
			// nil without a sample: section; the policy compiler then refuses
			// `type: script`.
			cfg.Script = p.transforms.SampleDecider()
		}
		tb, err := tailbuffer.New(*cfg, chain, p.log)
		if err != nil {
			return nil, fmt.Errorf("tailSampling: %w", err)
		}
		obs.RegisterTailSamplingStats(func() obs.TailSamplingStat {
			st := tb.Stats()
			return obs.TailSamplingStat{Traces: st.Traces, Spans: st.Spans}
		})
		p.lc.Add(lifecycle.TailBuffer, lifecycle.Part{
			Name: "tail sampling",
			Run:  tb.Run,
			// The receivers may still deliver a straggler: Flush latches the buffer, so
			// a later push is decided at once instead of waiting for another flush.
			Final: func(ctx context.Context) error {
				tb.Flush(ctx)
				return nil
			},
		})
		chain = tb
		// Said at startup because this pipeline acks payloads it has not delivered.
		p.log.Info("tail sampling enabled", "policies", len(cfg.Policies), "decisionWait", tb.Wait(),
			"note", "buffered spans are acked to their senders before they are decided; a hard kill of this pod loses them (kubescrape_tail_sampling_buffered_spans)")
	}
	var sampler *tracesample.Sampler
	if cfg := p.fileCfg.TraceSampling; cfg != nil && cfg.Enabled() {
		sampler = tracesample.New(*cfg, chain)
		chain = sampler
		// The aggregators above count every request, but an exemplar links to a
		// trace, and must not link to one this sampler drops.
		if reg != nil {
			reg.SetExemplarKeep(sampler.TraceKept)
		}
		p.log.Info("trace sampling enabled", "probability", cfg.Probability,
			"maxSpansPerSecond", cfg.MaxSpansPerSecond, "keepSlowerThan", cfg.KeepSlowerThan)
	}
	if *spanMetrics {
		var smCfg spanmetrics.Config
		if p.fileCfg.TraceMetrics != nil {
			smCfg = *p.fileCfg.TraceMetrics
		}
		if sampler != nil {
			smCfg.ExemplarKeep = sampler.SpanKept
		}
		gen := spanmetrics.New(smCfg)
		chain = gen.Tap(chain)
		smRes := agentSelfResource(*nodeName)
		p.lc.Add(lifecycle.Aggregators, lifecycle.Part{
			Name:  "span metrics",
			Run:   func(ctx context.Context) { gen.Run(ctx, p.selfOut, *spanMetricsIv, smRes, p.log) },
			Final: func(ctx context.Context) error { return gen.Export(ctx, p.selfOut, smRes) },
		})
		p.log.Info("span metrics from traces enabled", "interval", *spanMetricsIv)
	}
	return proc.Tap(chain), nil
}

// tierIngestOn reports whether the trace tier serves the application-facing
// ports at all.
func tierIngestOn() bool {
	return *serviceGraphIngest && (*serviceGraphIngestGRPC != "" || *serviceGraphIngestHTTP != "")
}

// startResharder builds the application ports' resharder (nil for a single-shard
// tier) and publishes its counters.
func (p *pipelines) startResharder() (*servicegraph.Resharder, error) {
	resharder, err := serviceGraphResharder(p.fileCfg.ServiceGraphShards, p.log)
	if err != nil {
		return nil, fmt.Errorf("service-graph shards: %w", err)
	}
	obs.RegisterServiceGraphResharder(func() obs.ServiceGraphReshardStat {
		return obs.ServiceGraphReshardStat(resharder.Stats()) // nil-receiver safe
	})
	if resharder != nil {
		p.lc.Add(lifecycle.Closers, closer("service-graph shard clients", resharder.Close))
		shards := resharder.Ring().Shards()
		p.log.Info("trace re-sharding enabled", "shards", len(shards), "self", *serviceGraphSelf, "ring", strings.Join(shards, ","))
	} else {
		p.log.Info("trace re-sharding is off: a single-shard tier owns every trace locally")
	}
	return resharder, nil
}

// startServiceGraphIngest starts the tier's OTLP trace receiver for applications.
// Nothing here can fail: the caller acquires whatever could first.
func (p *pipelines) startServiceGraphIngest(owner servicegraph.TracesExporter, resharder *servicegraph.Resharder) {
	if !tierIngestOn() {
		return
	}
	ecfg := p.enricherBase()
	// Veto a peer IP that resolves to our own workload.
	ecfg.PeerReject = p.peerIsOurOwnWorkload
	// NodeInfo stays nil: this tier receives from the whole cluster, so a template
	// reading `.Node` would stamp this shard's node onto every application span.
	scfg := otlpingest.ServerConfig{
		GRPCAddr: *serviceGraphIngestGRPC,
		HTTPAddr: *serviceGraphIngestHTTP,
		// Traces only, so there is no Exporter and no log-chain field: logs and
		// metrics belong on the node-local DaemonSet.
		Traces: &sgEntry{resharder: resharder, owner: owner},
		// On the receive path, above enrichment: a payload that will be refused must
		// not cost metadata lookups or move the ingest counters.
		RejectTraces: func(_ context.Context, td ptrace.Traces) error {
			return refuseForwarded(resharder, td)
		},
		Ready: p.ready.gate(gateServiceGraphIngest),
	}
	srv := p.newAppIngestServer(ecfg, scfg)
	p.spawn("service-graph trace ingest", func(ctx context.Context) {
		if err := srv.Run(ctx); err != nil {
			p.lc.Fail("service-graph trace ingest", err)
		}
	})
	p.log.Info("trace ingest listening", "serviceGraphIngestGRPC", *serviceGraphIngestGRPC, "serviceGraphIngestHTTP", *serviceGraphIngestHTTP,
		"peerIPFallback", *ingestPeerIP)
}

// msgForwardedToAppPort is the loop guard's refusal.
const msgForwardedToAppPort = "this payload carries " + servicegraph.ForwardedMarker +
	": it was re-sharded by another shard and addressed to the tier's APPLICATION port instead of its internal receiver (-service-graph-listen). Point serviceGraphShards at the internal port"

// refuseForwarded refuses, and counts, a payload that already carries the tier's
// re-shard marker: an internal hop addressed to the application port.
//
// The refusal must be permanent (InvalidArgument). Accepting the payload would
// re-shard it on every hop, and a retryable refusal would have the sending shard
// re-push it forever.
//
// r is nil on a single-shard tier; CountLoopBlocked is nil-receiver safe.
func refuseForwarded(r *servicegraph.Resharder, td ptrace.Traces) error {
	if !servicegraph.IsForwarded(td) {
		return nil
	}
	r.CountLoopBlocked(td.SpanCount())
	return status.Error(codes.InvalidArgument, msgForwardedToAppPort)
}

// sgEntry is the terminal exporter of the application listener: it re-shards the
// payload and runs the owner chain over whatever this shard owns. Enrichment must
// come first, in the server: only that hop carries the sender's address.
type sgEntry struct {
	resharder *servicegraph.Resharder // nil on a single-shard tier
	owner     servicegraph.TracesExporter
}

func (e *sgEntry) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	// Second line of the loop guard, for a receiver wired without RejectTraces.
	// With the hook in place this is never reached, so nothing is counted twice.
	if err := refuseForwarded(e.resharder, td); err != nil {
		return err
	}
	// An error can come with a local share. Export that share anyway: after a
	// permanent rejection the sender does not retry, so it would be lost.
	local, err := e.resharder.Reshard(ctx, td) // nil-receiver safe: everything stays local
	if local.SpanCount() == 0 {
		return err
	}
	return otlpexport.JoinErrs([]error{err, e.owner.ExportTraces(ctx, local)})
}

// peerIsOurOwnWorkload vetoes a peer-IP attribution that resolved to a pod of this
// process's own workload. A proxy, a mesh sidecar or a misaddressed internal hop
// replaces the sender's address, often with one of ours, and every application span
// would then carry a kubescrape shard's identity.
//
// It returns false while our own pod is still unknown.
func (p *pipelines) peerIsOurOwnWorkload(pod *kubemeta.Pod) bool {
	if p.selfPod == nil {
		return false
	}
	return sameWorkload(p.selfPod(), pod)
}

// sameWorkload reports whether two pods are the same pod or replicas of one
// workload. It compares the top of each owner chain, so that two ReplicaSet
// generations of one Deployment match.
func sameWorkload(a, b *kubemeta.Pod) bool {
	if a == nil || b == nil {
		return false
	}
	if a.UID != "" && a.UID == b.UID {
		return true
	}
	if a.Namespace != b.Namespace || a.Namespace == "" {
		return false
	}
	ao, bo := topOwner(a), topOwner(b)
	return ao != nil && bo != nil && ao.UID != "" && ao.UID == bo.UID
}

// topOwner is the last link of a pod's ownership chain: the workload object.
func topOwner(p *kubemeta.Pod) *kubemeta.Owner {
	if len(p.Owners) == 0 {
		return nil
	}
	return &p.Owners[len(p.Owners)-1]
}

// sweepServiceGraph runs the pairing store's expiry on a ticker. Consume expires on
// the way in, but a shard that goes quiet would hold its half-edges, and the
// virtual-node edges they become, until the next push.
func sweepServiceGraph(ctx context.Context, proc *servicegraph.Processor) {
	t := time.NewTicker(sweepInterval(proc.Wait()))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			proc.Sweep()
		}
	}
}

// sweepInterval is half the effective pairing window, which bounds an edge's
// promotion delay at 1.5x wait. The clamps stop an extreme wait from spinning or
// from holding half-edges for minutes.
func sweepInterval(wait time.Duration) time.Duration {
	return min(max(wait/2, time.Second), 30*time.Second)
}

// serviceGraphResharder builds the tier's internal resharder from the flags and
// the config section, or (nil, nil) for a single-shard tier.
func serviceGraphResharder(sec *servicegraph.ReshardConfig, log *slog.Logger) (*servicegraph.Resharder, error) {
	cfg, err := serviceGraphShardConfig(sec)
	if err != nil {
		return nil, err
	}
	return servicegraph.NewResharder(cfg, baseExportConfig(), log)
}

// serviceGraphShardConfig merges the flags into the config's serviceGraphShards
// section. The section wins, field by field: the chart always renders the flags, so
// if they won the richer form would be unusable there.
//
// It acquires nothing, so -check-config runs it as is.
func serviceGraphShardConfig(sec *servicegraph.ReshardConfig) (servicegraph.ReshardConfig, error) {
	var cfg servicegraph.ReshardConfig
	if sec != nil {
		cfg = *sec
	}
	// Not beside explicit endpoints: that would address two different shard sets.
	if *serviceGraphEndpoint != "" && cfg.StatefulSet == "" && len(cfg.Endpoints) == 0 {
		name, ns, port, err := parseShardEndpoint(*serviceGraphEndpoint)
		if err != nil {
			return cfg, err
		}
		cfg.StatefulSet = name
		// Only a default: overwriting a section's own Service would make the ring dial
		// per-pod names nothing publishes.
		if cfg.Service == "" {
			cfg.Service = name
		}
		if cfg.Namespace == "" {
			cfg.Namespace = ns
		}
		if cfg.Port == 0 {
			cfg.Port = port
		}
	}
	if cfg.Replicas == 0 {
		cfg.Replicas = *serviceGraphShards
	}
	if cfg.Self == "" {
		cfg.Self = strings.TrimSpace(*serviceGraphSelf)
	}
	if cfg.BearerTokenFile == "" {
		// The same flag as the internal listener's credential, so a shard cannot
		// present a token its siblings refuse.
		cfg.BearerTokenFile = *serviceGraphToken
	}
	// Half a template looks configured but re-shards nothing. ReshardConfig.Validate
	// refuses the same shapes; these messages name the flag instead.
	switch {
	case *serviceGraphShards > 1 && cfg.StatefulSet == "" && len(cfg.Endpoints) == 0:
		return cfg, fmt.Errorf("-service-graph-shards=%d has nothing to address: set -service-graph-endpoint to the tier's governing headless Service, or name the shards in the config's serviceGraphShards section", *serviceGraphShards)
	case *serviceGraphEndpoint != "" && cfg.Replicas <= 0 && len(cfg.Endpoints) == 0:
		return cfg, fmt.Errorf("-service-graph-endpoint %q has no shard count: set -service-graph-shards to the StatefulSet's replica count (it is part of the ring's definition, so every shard must be given the same number)", *serviceGraphEndpoint)
	}
	return cfg, nil
}

// shardRingReachesThisShard cross-checks the ring's transport and port against the
// receivers this shard binds. The two are configured separately, and a template
// ring dials every shard alike, so a mismatch refuses every application push while
// the readiness gates, which check only binding, stay green.
//
// Explicit endpoints and a single-shard template are exempt: this pod need not be
// in the ring it dials.
func shardRingReachesThisShard(cfg servicegraph.ReshardConfig) error {
	if len(cfg.Endpoints) > 0 || cfg.StatefulSet == "" || cfg.Replicas <= 1 {
		return nil
	}
	proto, listen, flagName := "gRPC", *serviceGraphListen, "-service-graph-listen"
	if cfg.Protocol == "http" {
		proto, listen, flagName = "OTLP/HTTP", *serviceGraphHTTPListen, "-service-graph-http-listen"
	}
	if strings.TrimSpace(listen) == "" {
		return fmt.Errorf("serviceGraphShards addresses the ring over %s but %s is empty: a sibling's forward would reach a receiver this shard does not serve", proto, flagName)
	}
	port := cfg.Port
	if port == 0 {
		port = servicegraph.DefaultShardPort
	}
	_, p, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("%s %q is not host:port: %w", flagName, listen, err)
	}
	if lp, err := strconv.Atoi(p); err != nil || lp != port {
		return fmt.Errorf("serviceGraphShards addresses each shard on port %d but %s binds %q: a sibling's forward would reach nothing", port, flagName, listen)
	}
	return nil
}

// parseShardEndpoint reads the tier's governing headless Service address,
// `<statefulset>.<namespace>.svc[.cluster.local][:port]`, into the template
// ReshardConfig expands to each shard's per-pod name.
//
// The Service itself must never be dialled: load balancing would split a trace's
// client and server halves across shards.
//
// The first label names both the StatefulSet and its Service, by convention. The
// second is the namespace, empty meaning the agent's own. The rest is dropped.
func parseShardEndpoint(ep string) (name, namespace string, port int, err error) {
	ep = strings.TrimSpace(ep)
	if ep == "" {
		return "", "", 0, errors.New("-service-graph-endpoint is empty")
	}
	if strings.Contains(ep, "//") {
		// A URL would end up inside a DNS name and fail only at connect time.
		return "", "", 0, fmt.Errorf("-service-graph-endpoint %q is a URL: give host:port (the transport is serviceGraphShards.protocol)", ep)
	}
	host := ep
	if h, p, e := net.SplitHostPort(ep); e == nil {
		host = h
		if port, err = strconv.Atoi(p); err != nil || port <= 0 || port > 65535 {
			return "", "", 0, fmt.Errorf("-service-graph-endpoint %q: invalid port %q", ep, p)
		}
	}
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	if labels[0] == "" {
		return "", "", 0, fmt.Errorf("-service-graph-endpoint %q names no host", ep)
	}
	name = labels[0]
	if len(labels) > 1 {
		namespace = labels[1]
	}
	return name, namespace, port, nil
}
