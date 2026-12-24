// SPDX-License-Identifier: MIT

// Command kubescrape-agent is one binary deployed as three workloads, selected
// by its pipeline flags (agentRole names which one a process is):
//
//   - the per-node DaemonSet: tails container (and plain and journal) logs,
//     scrapes the node's Prometheus targets (discovered through the kubescrape
//     metadata service) and the kubelet, and receives OTLP logs and metrics
//     pushed by the node's pods (-ingest);
//   - the cluster singleton Deployment: Kubernetes events (-events) and Azure
//     diagnostics (-azure-diagnostics);
//   - the trace tier StatefulSet (-service-graph): receives the cluster's OTLP
//     traces, derives service-graph and span metrics, and samples.
//
// Everything is enriched with Kubernetes resource attributes from the metadata
// service and exported as OTLP, over gRPC or HTTP, to an OpenTelemetry
// collector.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/cgroupstats"
	"github.com/JohanLindvall/kubescrape/internal/agent/debugtap"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/agent/promscrape"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/spanmetrics"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

func main() {
	// Until run() has parsed -log-level, an error must still come out as logfmt.
	slog.SetDefault(slog.New(cli.NewLogfmtHandler(os.Stderr, slog.LevelInfo)))
	if err := run(); err != nil {
		slog.Error("kubescrape-agent failed", "error", err)
		os.Exit(1)
	}
}

// agentServiceName is the service.name every metric this process generates about
// itself carries.
const agentServiceName = "kubescrape-agent"

// agentSelfResource is the agent's own OTLP resource identity, shared by its
// self-metrics and span-metrics exporters. It must stay free of lookups: the
// startup summary reads it under -check-config too.
func agentSelfResource(node string) pcommon.Resource {
	res := pcommon.NewResource()
	a := res.Attributes()
	a.PutStr("service.name", agentServiceName)
	a.PutStr("service.version", obs.BuildVersion())
	a.PutStr("k8s.node.name", node)
	// Set here, not left to the self-metadata stamp: attrs.Identity derives half of
	// the Prometheus job from it, and learning it later would rename the job of
	// running cumulative series mid-flight.
	if ns := selfmeta.Namespace(); ns != "" {
		a.PutStr("k8s.namespace.name", ns)
	}
	// A singleton or shard is identified by its pod: by node it would share one
	// (job, instance) with that node's DaemonSet agent. Leave the key unset without
	// a pod name, since an empty value would defeat attrs.Identity's fallback.
	if singletonRole() || shardRole() {
		if inst := selfInstanceName(); inst != "" {
			a.PutStr("service.instance.id", inst)
		}
	}
	attrs.Identity(res)
	return res
}

// shardRole reports whether this process is a trace-tier shard rather than a node
// agent.
func shardRole() bool {
	if !*serviceGraphOn {
		return false
	}
	return perNodePipelinesOff()
}

// perNodePipelinesOff reports the shape the cluster-scoped roles are deployed in.
// The role helpers must check it and not the flag alone: -events added to the
// DaemonSet would otherwise switch every agent's instance from the node to a pod
// name that changes on restart, resetting its cumulative history.
func perNodePipelinesOff() bool {
	return !*logsOn && !*metricsOn && !*cadvisorOn && !*nodeOn && !*summaryOn && !*journaldOn && !*ingestOn && !*cgroupStatsOn
}

// singletonRole reports whether this process is the events/Azure singleton rather
// than a node agent.
func singletonRole() bool {
	if !*eventsOn && !*azureOn {
		return false
	}
	return perNodePipelinesOff()
}

// pipelines bundles what the per-pipeline start functions share. A start function
// must take a value compileConfig derived from here, not re-read its flag.
type pipelines struct {
	// The process lifetime is a parameter of every start function, not a field;
	// stop is the handle a pipeline uses to end the process.
	wg   *sync.WaitGroup
	stop context.CancelFunc
	log  *slog.Logger
	out  otlpexport.Exporter
	// selfOut is out for the agent's own metrics, with this pod's Kubernetes
	// resource attributes filled in (see selfattrs.go).
	selfOut selfmeta.Exporter
	// selfPod is the pod this process runs in. It returns nil until the lookup
	// lands, and is itself nil when nothing is stamped (startSelfPod).
	selfPod      func() *kubemeta.Pod
	meta         *metaclient.Client
	nodeInfo     func() *attrs.NodeInfo
	attrBuilders *attrs.Builders
	fileCfg      agentConfig
	posStore     *positions.Store
	ready        *readiness
	logAttrs     *logattrs.Extractor
	scrub        *logscrub.Scrubber
	transforms   *transform.Wrapper
	// debugTap serves the on-demand GET /debug/otlp stream (and its /ui).
	debugTap   *debugtap.Tap
	logMetrics *metrics.DynamicMetricSet
	// logRules is the compiled logs.rules chain, shared by every log producer.
	logRules *logline.LineFilter
	// logSources is the validated logs.sources list; nil means the default
	// containerd source over -log-dir.
	logSources []tailer.Source
	// cgroupSampler is set by startCgroupStats so run() can export the last
	// window: Sampler.Run does not export on cancel.
	cgroupSampler *cgroupstats.Sampler
	// spanMetricsGen is set by buildOwnerChain so run() can export the last
	// window after every producer has joined.
	spanMetricsGen *spanmetrics.Generator
	spanMetricsRes pcommon.Resource
	// Set by startServiceGraph so run() can sweep and export one last time once
	// the receiver has stopped.
	serviceGraphProc *servicegraph.Processor
	serviceGraphReg  *servicegraph.Registry
	serviceGraphRes  pcommon.Resource
	// sgResharder is the tier's internal hop, nil on a single-shard tier. run()
	// closes it.
	sgResharder *servicegraph.Resharder
	// tailBuffer holds spans whose trace is undecided, nil unless tailSampling is
	// configured. run() must flush it: the senders were acked and hold no copy.
	tailBuffer *tailbuffer.Buffer
	ingestMode otlpingest.MetricsMode
	filters    *promscrape.MetricFilters
	splitters  []*promscrape.Splitter
	// kubeletBase is the normalised -kubelet-endpoint; "" leaves the kubelet
	// scrapes unscheduled.
	kubeletBase string
	// fatalErr receives a pipeline's fatal failure, first one wins. Atomic because
	// the shutdown join is budgeted, so a straggler may write while run() reads.
	fatalErr *atomic.Pointer[error]
}

func (p *pipelines) spawn(fn func()) { p.wg.Go(fn) }

// fatal reports a pipeline's fatal failure, named by what, and shuts the agent
// down, so that the process exits non-zero instead of looking healthy.
func (p *pipelines) fatal(what string, err error) {
	p.log.Error(what+" failed; shutting down", "error", err)
	ferr := fmt.Errorf("%s: %w", what, err)
	p.fatalErr.CompareAndSwap(nil, &ferr) // first fatal wins
	p.stop()
}

// shutdownTotal bounds the whole shutdown sequence and shutdownStep any single
// step of it. The total must stay below the terminationGracePeriodSeconds the
// manifests set (60s), with room for the deferred closes, or the kubelet kills the
// last steps.
const (
	shutdownTotal = 45 * time.Second
	shutdownStep  = 10 * time.Second
)

func run() error {
	flag.Parse()

	if *nodeName == "" {
		return errors.New("node name is required (set -node-name or $NODE_NAME)")
	}

	// stop is also what a pipeline's fatal failure calls (pipelines.fatal).
	ctx, stop, releaseSignals := cli.ShutdownContext()
	defer releaseSignals() // registered first, so it runs last: see cli.ShutdownContext
	defer stop()

	log, err := cli.SetupLogging(*logLevel)
	if err != nil {
		return err
	}
	// Names the optional pipelines: a bare `go build` has none of them.
	log.Info("kubescrape-agent starting", "version", obs.BuildVersion(), "built", obs.BuildTime(),
		"optionalPipelines", builtPipelines())
	// Before anything large is allocated.
	cli.SetMemoryLimit(log)

	fileCfg, cc, err := loadConfig(log)
	if err != nil {
		return err
	}
	// Emitted by -check-config and by every real start alike.
	printConfigSummary(fileCfg, log)
	logConfigWarnings(fileCfg, cc.transforms, log)
	if *checkConfig {
		log.Info("config is valid")
		return nil
	}
	if *testConfig != "" {
		return runConfigTests(fileCfg, cc, *testConfig, log)
	}

	posStore, err := openPositions()
	if err != nil {
		return err
	}

	if fileCfg.LogScrubbing != nil {
		log.Info("log scrubbing enabled", "patterns", len(fileCfg.LogScrubbing.Builtin)+len(fileCfg.LogScrubbing.Rules))
	}

	var scrapeAuthTok func() string
	if *scrapeAuthToken != "" {
		// /v1/scrape-auth returns Secret values and is authenticated. The file is
		// cached, and re-read so that a rotation needs no restart.
		reader := bearer.NewFile(*scrapeAuthToken, log)
		// Only the initial read is fatal; a later failure keeps the last good value.
		if _, err := reader.Read(); err != nil {
			return fmt.Errorf("reading -scrape-auth-token-file: %w", err)
		}
		scrapeAuthTok = reader.Get
	}
	// Shared by every metadata client in the process. A second transport would hold
	// one more idle connection per agent open on the metadata service.
	metaTransport := metaclient.NewTransport()
	meta := newMetaClient(metaTransport, scrapeAuthTok)

	// With the OTLP self-metrics push off, kubescrape_* rides /metrics instead, so
	// the two never double-deliver.
	stopMetrics, err := obs.ServeMetrics(*metricsListen, *selfMetricsIntv <= 0, log)
	if err != nil {
		// Fatal: with the OTLP push off this is the only path for kubescrape_*.
		return err
	}
	defer stopMetrics()
	stopPprof, err := obs.ServePprof(*pprofListen, log)
	if err != nil {
		return err
	}
	defer stopPprof()

	ready := newReadiness()
	// Makes a stuck gate visible without reaching the pod.
	obs.RegisterReadiness(ready.states)
	var metaReady func()
	if *nodeRefresh > 0 {
		// With refresh disabled the agent never calls the metadata service here, so
		// there is nothing to gate on.
		metaReady = ready.gate(gateMetadata)
	}
	nodeInfo := startNodeInfo(ctx, meta, *nodeName, *nodeRefresh, log, metaReady)

	selfPod := startSelfPod(ctx, metaTransport, log)

	exporter, err := otlpexport.BuildExporter(baseExportConfig(), fileCfg.Export)
	if err != nil {
		return fmt.Errorf("creating OTLP exporter: %w", err)
	}
	defer func() {
		if err := exporter.Close(); err != nil {
			log.Warn("closing the OTLP exporter", "error", err)
		}
	}()

	var wg sync.WaitGroup

	// Every consumer exports through out. With -buffer-dir, a collector outage
	// spools to disk (bounded per signal) instead of holding the tailer at old
	// offsets or dropping scraped metrics.
	var out otlpexport.Exporter = exporter
	// finalDrain empties the spools once every producer has stopped.
	var finalDrain func(context.Context)
	// startBuffered is Buffered.Run, held until the drain defer below exists.
	var startBuffered func(context.Context)
	if *bufferDir != "" {
		logBuf, err := openSpool("log")
		if err != nil {
			return err
		}
		defer func() {
			if err := logBuf.Close(); err != nil {
				log.Warn("closing the log buffer", "error", err)
			}
		}()
		metricBuf, err := openSpool("metric")
		if err != nil {
			return err
		}
		defer func() {
			if err := metricBuf.Close(); err != nil {
				log.Warn("closing the metric buffer", "error", err)
			}
		}()
		// Only for payloads the tail sampler owns. A forwarded trace must stay
		// pass-through: its sender holds it and retries.
		var traceBuf *otlpexport.Buffer
		if *serviceGraphOn && fileCfg.TailSampling.Enabled() { // nil-receiver safe
			if traceBuf, err = openSpool("trace"); err != nil {
				return err
			}
			defer func() {
				if err := traceBuf.Close(); err != nil {
					log.Warn("closing the trace buffer", "error", err)
				}
			}()
		}
		buffered := otlpexport.NewBuffered(exporter, logBuf, metricBuf, traceBuf, *otlpBackoff, log)
		// Started below the drain defer: until then an early return would close the
		// spools and the exporter under a live drain goroutine.
		startBuffered = buffered.Run
		out = buffered
		finalDrain = buffered.FinalDrain
		// Shows a filling buffer before it starts refusing writes.
		obs.RegisterBufferStats(buffered.Stats)
		log.Info("disk buffer enabled", "dir", *bufferDir, "maxBytesPerSignal", *bufferMax,
			"traces", traceBuf != nil)
	}

	var dests []route.Destination
	if fileCfg.Routing != nil && len(fileCfg.Routing.Routes) > 0 {
		for i, rt := range fileCfg.Routing.Routes {
			// cc.routes matches Routes index for index.
			rc, err := newRouteClient(rt.Name, cc.routes[i])
			if err != nil {
				return err
			}
			defer func() {
				if err := rc.Close(); err != nil {
					log.Warn("closing a routing destination", "error", err, "route", rt.Name)
				}
			}()
			dests = append(dests, route.Destination{Name: rt.Name, Namespaces: rt.Namespaces, Exporter: rc})
		}
		log.Info("routing enabled", "routes", len(dests))
	}
	chain := newExportChain(out, dests, cc.transforms, log)
	out, transforms := chain.out, chain.transforms

	// Registered after the exporter and spool closes (LIFO), so that an early
	// return drains every goroutine before what it uses is closed. Nothing the
	// producer WaitGroup joins may be started above this point.
	//
	// For an early return only. The normal path joins inline, and waiting again for
	// a wedged producer would spend the rest of the deadline after "shutdown
	// complete" was logged.
	shutdown := cli.NewShutdown(shutdownTotal, log)
	// Registered here so that LIFO closes the sibling-shard clients after the drain.
	// p is nil until it is built below.
	var p *pipelines
	defer func() {
		if p != nil {
			_ = p.sgResharder.Close() // nil-receiver safe
		}
	}()
	defer func() {
		if shutdown.Begun() {
			return // joined inline
		}
		stop()
		if !cli.WaitFor(&wg, shutdownDrain) {
			log.Warn("producers did not stop within the shutdown budget; closing anyway",
				"budget", shutdownDrain)
		}
		// A start that fails after the tier's receivers are up has acked spans no
		// sender still holds. Flush before the exporter and spools close.
		if p != nil && p.tailBuffer != nil {
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownStep)
			p.tailBuffer.Flush(fctx)
			cancel()
		}
	}()

	if startBuffered != nil {
		wg.Go(func() { startBuffered(ctx) })
	}
	if transforms != nil {
		wg.Go(func() { transform.Reload(ctx, transforms, *transformsFile, 0, log) })
	}

	// The sink for the metrics the agent generates about itself.
	selfOut := selfmeta.Wrap(selfSink(chain.preRoute, transforms), selfPod,
		selfBuild(cc.attrs.Self, nodeInfo))

	var selfRes pcommon.Resource
	if *selfMetricsIntv > 0 {
		selfRes = agentSelfResource(*nodeName)
		wg.Go(func() {
			// Consumed: the Registry renders fresh pdata per export and never re-offers
			// a failed payload. Marked here because internal/metrics cannot import the
			// transform package.
			obs.Registry.Run(transform.Consumed(ctx), selfOut, *selfMetricsIntv, selfRes, log)
		})
		log.Info("self-metrics export started", "interval", *selfMetricsIntv)
	}

	logMetrics := cc.logMetrics
	if transforms != nil && logMetrics != nil {
		// Lets scripts observe into declared logMetrics series. Guarded because a nil
		// set boxed into the interface would defeat the builtin's nil check.
		transforms.SetMetricEmitter(logMetrics)
	}
	if logMetrics != nil {
		obs.RegisterLogMetricsDrops(logMetrics)
		wg.Go(func() {
			// Handoff, not Consumed: a failed chunk's samples are retained and come back
			// as the same points, so its script drops are counted on delivery. The pdata
			// itself is never re-offered.
			logMetrics.Run(transform.Handoff(ctx), out, *logsMetricsEvery, *logsMetricsBytes)
		})
		log.Info("log-derived metrics started", "metrics", logMetrics.Count, "interval", *logsMetricsEvery)
	}

	var fatalErr atomic.Pointer[error]

	p = newPipelines(fileCfg, cc)
	p.wg, p.stop, p.log, p.fatalErr = &wg, stop, log, &fatalErr
	p.out, p.selfOut = out, selfOut
	p.transforms, p.debugTap = transforms, chain.debugTap
	p.selfPod, p.nodeInfo, p.meta = selfPod, nodeInfo, meta
	p.posStore, p.ready = posStore, ready

	// Acquire before serving: the token read is fatal, and once the receivers ack,
	// an early return risks spans the tail buffer has not decided.
	var guard *debugGuard
	if *listen != "" {
		if guard, err = newDebugGuard(ctx, *debugToken, log); err != nil {
			return fmt.Errorf("-debug-token-file: %w", err)
		}
	}
	tl := p.startLogs(ctx)
	if err := p.startJournald(ctx); err != nil {
		return err
	}
	if err := p.startIngest(ctx); err != nil {
		return err
	}
	if err := p.startServiceGraph(ctx); err != nil {
		return err
	}
	if err := p.startEvents(ctx); err != nil {
		return err
	}
	if err := p.startAzure(ctx); err != nil {
		return err
	}
	sc := p.startScraper(ctx)
	if err := p.startCgroupStats(ctx, sc); err != nil {
		return err
	}
	p.startDebugServer(ctx, guard, tl, sc)

	// Every gate is registered by now.
	p.spawn(func() { ready.watch(ctx, log) })

	<-ctx.Done()
	// Before the producer join, which can itself spend shutdownDrain: on top of the
	// total it would use up the termination grace.
	shutdown.Begin()
	// Bounded: a producer stuck on a dead collector would otherwise hold up every
	// final export below. One that misses the deadline loses nothing it owns: log
	// offsets, the journal cursor and the events position are re-read.
	if drain := shutdown.Budget(shutdownDrain); !cli.WaitFor(&wg, drain) {
		log.Warn("producers did not stop within the shutdown budget; continuing with the final exports",
			"budget", drain)
	}
	// step runs one shutdown step within the shared deadline, on a context detached
	// from the cancellation. WithoutCancel, never Background: the tail-sampling
	// flush needs otlpexport.Own's marker, which rides on the context, to reach the
	// buffer.
	step := func(limit time.Duration, fn func(context.Context)) {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdown.Budget(min(limit, shutdownStep)))
		defer cancel()
		fn(sctx)
	}
	if p.tailBuffer != nil {
		// First, because these spans were acked and nothing else holds a copy. The
		// receivers may still deliver a straggler: Flush latches the buffer, so a
		// later push is decided at once instead of waiting for another flush.
		step(shutdownStep, p.tailBuffer.Flush)
	}
	if logMetrics != nil {
		// After the join, because the tailer's final flush feeds the set.
		// DynamicMetricSet.Run does not export on cancel.
		step(shutdownStep, func(sctx context.Context) {
			if err := logMetrics.Export(transform.Handoff(sctx), out, *logsMetricsBytes); err != nil {
				log.Warn("final log-metrics export failed", "error", err)
			}
		})
	}
	if p.cgroupSampler != nil {
		// The last window holds the final seconds of an OOM-killed container.
		// Sampler.Run does not export on cancel.
		step(shutdownStep, func(sctx context.Context) {
			if err := p.cgroupSampler.FinalExport(transform.Consumed(sctx), p.out); err != nil {
				log.Warn("final cgroup-stats export failed", "error", err)
			}
		})
	}
	if p.spanMetricsGen != nil {
		// Generator.Run's own final export races the RPCs the receiver completes
		// while stopping. Those spans ship, so their RED metrics must too.
		step(shutdownStep, func(sctx context.Context) {
			if err := p.spanMetricsGen.Export(sctx, p.selfOut, p.spanMetricsRes); err != nil {
				log.Warn("final span-metrics export failed", "error", err)
			}
		})
	}
	if p.serviceGraphReg != nil {
		// As above, after one last sweep: a half-edge that came due during the
		// shutdown is an edge. Those not yet due are lost, by design.
		if p.serviceGraphProc != nil {
			p.serviceGraphProc.SweepAll()
		}
		step(shutdownStep, func(sctx context.Context) {
			if err := p.serviceGraphReg.Export(sctx, p.selfOut, p.serviceGraphRes); err != nil {
				log.Warn("final service-graph export failed", "error", err)
			}
		})
	}
	if *selfMetricsIntv > 0 {
		// After the exports above, whose counters this carries: Registry.Run's own
		// final export raced them and the producers' last flushes.
		step(metrics.FinalExportTimeout, func(sctx context.Context) {
			obs.Registry.FinalExport(transform.Consumed(sctx), selfOut, selfRes, log)
		})
	}
	if finalDrain != nil {
		// Last: everything above reached only the spool, whose drain stopped with ctx.
		// Left there it waits for this pod's next start on this node, if any.
		step(shutdownStep, finalDrain)
	}
	shutdown.Complete()
	if ferr := fatalErr.Load(); ferr != nil {
		return *ferr
	}
	return nil
}

// loadConfig reads -config, every section of which is optional, and compiles it
// with the transforms file. It acquires nothing, and compiles only once: everything
// a start uses comes from this result.
func loadConfig(log *slog.Logger) (agentConfig, *compiledConfig, error) {
	var fileCfg agentConfig
	if *configFile != "" {
		c, err := loadAgentConfig(*configFile)
		if err != nil {
			return agentConfig{}, nil, fmt.Errorf("config: %w", err)
		}
		fileCfg = *c
	}
	cc, err := compileConfig(fileCfg, *transformsFile,
		// Injected because metrics cannot import otlpexport. It drops, counted, a
		// chunk that is definitively rejected instead of re-offering it forever.
		metrics.WithLogger(log), metrics.WithPermanentClassifier(otlpexport.IsPermanent))
	if err != nil {
		return agentConfig{}, nil, err
	}
	return fileCfg, cc, nil
}

// openPositions opens the store behind both the log tailer's offsets and the
// journald cursor; nil without -positions-file.
func openPositions() (*positions.Store, error) {
	if *positionsFile == "" {
		return nil, nil
	}
	store, err := positions.Open(*positionsFile)
	if err != nil {
		return nil, fmt.Errorf("positions file: %w", err)
	}
	return store, nil
}

// newMetaClient builds the metadata client the pipelines share.
func newMetaClient(rt http.RoundTripper, scrapeAuthTok func() string) *metaclient.Client {
	return metaclient.New(metaclient.Config{
		Base:            *metadataURL,
		Timeout:         metaTimeout(),
		Observe:         func(outcome string) { obs.MetadataRequests.WithLabelValues(outcome).Inc() },
		ScrapeAuthToken: scrapeAuthTok,
		Transport:       rt,
	})
}

// openSpool opens the -buffer-dir spool of one signal ("log", "metric" or
// "trace"). The caller must close it.
func openSpool(signal string) (*otlpexport.Buffer, error) {
	buf, err := otlpexport.OpenBuffer(filepath.Join(*bufferDir, signal+"s"), int64(*bufferMax))
	if err != nil {
		return nil, fmt.Errorf("%s buffer: %w", signal, err)
	}
	return buf, nil
}

// newRouteClient builds the client of one routing destination, unbuffered. The
// report names the route, so the client narrates its own failures and the router
// need not. The caller must close it.
func newRouteClient(name string, cfg otlpexport.Config) (*otlpexport.Client, error) {
	rc, err := otlpexport.New(cfg, otlpexport.WithReport(nil, "a routing destination", "route", name))
	if err != nil {
		return nil, fmt.Errorf("routing route %q: %w", name, err)
	}
	return rc, nil
}

// exportChain is what the producers export through.
type exportChain struct {
	out otlpexport.Exporter
	// preRoute carries the agent's own metrics past the routes (selfSink).
	preRoute   otlpexport.Exporter
	debugTap   *debugtap.Tap
	transforms *transform.Wrapper // nil without -transforms-file
}

// newExportChain wraps def, the default destination:
// producers -> transform -> debug tap -> router -> {def | dests}.
func newExportChain(def otlpexport.Exporter, dests []route.Destination, prog *transform.Program, log *slog.Logger) exportChain {
	// Both chains must end in a Router, even without destinations: only it strips
	// route.ScriptMarker, which would otherwise reach the collector and change the
	// stream's identity.
	c := exportChain{preRoute: route.New(def, nil)}
	// Between the transforms and the router, so the debug stream shows payloads as
	// they will ship. The agent's own metrics bypass it.
	c.debugTap = debugtap.New(route.New(def, dests))
	c.out = c.debugTap
	// Above the disk buffer, so spooled bytes are final and a reload never
	// re-interprets a durable backlog.
	if prog != nil {
		c.transforms = transform.Wrap(c.debugTap, c.debugTap, prog)
		c.out = c.transforms
		log.Info("transforms enabled", "path", *transformsFile, "hash", prog.Hash)
	}
	return c
}

// newPipelines sets the configuration-derived half of pipelines; run() sets the
// live half.
func newPipelines(fileCfg agentConfig, cc *compiledConfig) *pipelines {
	return &pipelines{
		fileCfg:      fileCfg,
		attrBuilders: cc.attrs,
		logAttrs:     cc.logAttrs,
		scrub:        cc.scrub,
		logMetrics:   cc.logMetrics,
		logRules:     cc.logRules,
		logSources:   cc.logSources,
		ingestMode:   otlpingest.MetricsMode(*ingestMetrics), // vetted by checkFlagChoices
		filters:      cc.metricFilters,
		splitters:    cc.splitters,
		kubeletBase:  cc.kubeletBase,
	}
}

// startLogs starts the log tailer. The returned Tailer (nil when -logs is off) is
// exposed on /debug/tailer.
func (p *pipelines) startLogs(ctx context.Context) *tailer.Tailer {
	if !*logsOn {
		return nil
	}
	cfg := tailer.Config{
		Dir:               *logDir,
		Sources:           p.logSources,
		Positions:         p.posStore,
		Chain:             p.logChain(),
		Watch:             *logsWatch,
		PollInterval:      *logsPoll,
		FingerprintBytes:  *logsFingerprint,
		FlushInterval:     *logsFlush,
		BatchSize:         *logsBatch,
		MaxEntryBytes:     *maxEntryBytes,
		RateLimit:         *logsRateLimit,
		RateBurst:         *logsRateBurst,
		RateDrop:          *logsRateDrop,
		UnknownFiles:      *logsUnknownFiles,
		IdleClose:         *logsIdleClose,
		Multiline:         *multilineOn,
		MultilineTimeout:  *multilineWait,
		FileAttributes:    *logsFileAttrs,
		ExcludeNamespaces: cli.SplitList(*excludeNs),
		Attrs:             p.attrBuilders.Logs,
		NodeInfo:          p.nodeInfo,
		MetadataWait:      *metadataWait,
		Metadata:          p.meta,
		Exporter:          p.out,
		Logger:            p.log,
	}
	if p.transforms != nil {
		// The tailer transforms each batch itself, once, and exports below the
		// transform layer: its retries re-send the same payload, which the wrapper
		// would copy and transform again each time.
		cfg.Transform = p.transforms.TransformLogs
		cfg.Exporter = p.transforms.Inner()
		// Consulted only for sources with parseScript. An adapter, so the tailer
		// does not depend on transform.
		w := p.transforms
		cfg.ParseLine = func(line string) (tailer.ParsedLine, bool) {
			parsed, ok := w.ParseLine(line)
			if !ok {
				return tailer.ParsedLine{}, false
			}
			return tailer.ParsedLine{
				Body:         parsed.Body,
				HasBody:      parsed.HasBody,
				SeverityText: parsed.SeverityText,
				TimeUnixNano: parsed.TimeUnixNano,
			}, true
		}
	}
	tl := tailer.New(cfg)
	p.spawn(func() {
		tl.Run(ctx)
	})
	p.log.Info("log tailer started", "dir", *logDir, "positionsFile", *positionsFile)
	return tl
}

// startJournald, startAzure and startEvents live in build-tag-gated file pairs; see
// buildtags.go.

// gateIngest is satisfied when the ingest listeners are bound, so a rollout does
// not advance while the node's apps push into a void.
const gateIngest = "otlp-ingest"

// startIngest starts the node-local OTLP ingest receiver, for logs and metrics.
//
// Not traces: they need every span of a trace in one process, and a node holds an
// arbitrary subset. The -service-graph tier receives them.
func (p *pipelines) startIngest(ctx context.Context) error {
	if !*ingestOn {
		return nil
	}
	ecfg := p.enricherBase()
	// NodeInfo is right here, unlike on the trace tier: this receiver takes pushes
	// only from pods on its own node.
	ecfg.MetricsMode = p.ingestMode
	ecfg.NodeInfo = p.nodeInfo
	// Traces stays nil, so a sender pointed here for traces gets Unimplemented or a
	// 404 rather than an ack.
	scfg := otlpingest.ServerConfig{
		GRPCAddr: *ingestGRPC,
		HTTPAddr: *ingestHTTP,
		Exporter: p.out,
		// The same log chain as every other producer. LogAttrs must come along: a
		// rule or metric label may select on an attribute it renames, and without
		// it pushed records would be dropped that the tailer keeps. Only its
		// `target: log` half applies (see ServerConfig.LogAttrs).
		Scrub:       p.scrub,
		EnrichLines: *enrichOn,
		Rules:       p.logRules,
		LogAttrs:    p.logAttrs,
		LogMetrics:  p.logMetrics,
	}
	// With neither address configured Ready never fires, so the gate would hold
	// /readyz down for the process lifetime.
	if *ingestGRPC != "" || *ingestHTTP != "" {
		scfg.Ready = p.ready.gate(gateIngest)
	}
	srv := p.newAppIngestServer(ecfg, scfg)
	p.spawn(func() {
		if err := srv.Run(ctx); err != nil {
			// Fatal: the agent must not look healthy while apps push into a void.
			p.fatal("otlp ingest server", err)
		}
	})
	p.log.Info("otlp ingest started", "ingestGRPC", *ingestGRPC, "ingestHTTP", *ingestHTTP, "metricsMode", *ingestMetrics)
	return nil
}

// ingestReservedAttrs is what every application-facing receiver strips from a push.
//
// Resource and Element are kubescrape's own markers, whose consumers cannot tell a
// sender's copy from ours: route.ScriptMarker on a resource picks the route and its
// tenant headers, and transform.DropMarker on an element deletes it.
//
// Identity is what the sender claims to be. Nothing authenticates it, so a forged
// k8s.namespace.name would route records to another tenant. The Enricher supplies
// the list because stripping runs before enrichment and must spare its lookup keys.
// Keep it out of Resource: honest SDKs send these keys, and would be counted and
// warned about as if they shipped our markers.
func ingestReservedAttrs(enr *otlpingest.Enricher) otlpingest.ReservedAttrs {
	return otlpingest.ReservedAttrs{
		Resource: []string{route.ScriptMarker},
		Element:  []string{transform.DropMarker},
		Identity: enr.SenderIdentityStrip(),
	}
}

// newAppIngestServer builds an application-facing OTLP receiver from the caller's
// deltas. The DaemonSet's and the trace tier's share it, so that their admission
// rules cannot drift.
func (p *pipelines) newAppIngestServer(ecfg otlpingest.Config, scfg otlpingest.ServerConfig) *otlpingest.Server {
	enr := otlpingest.NewEnricher(ecfg)
	scfg.Enricher = enr
	scfg.MaxInFlight = *ingestMaxInFlight
	scfg.MaxRecvBytes = *ingestGRPCMaxRecv
	// Both callers are first receipt. The tier's internal receiver must not strip:
	// that would delete the identity the entry shard resolved.
	scfg.ReservedAttrs = ingestReservedAttrs(enr)
	if p.transforms != nil {
		// The ingest: admission hook. AdmitResource resolves the active program per
		// call, so a hot reload can add or remove it.
		scfg.Admit = p.transforms.AdmitResource
	}
	scfg.Logger = p.log
	return otlpingest.NewServer(scfg)
}

// logChain is the per-record log chain the tailer, journald, events and Azure
// producers share.
func (p *pipelines) logChain() logchain.Config {
	return logchain.Config{
		Scrub:      p.scrub,
		LogAttrs:   p.logAttrs,
		Enrich:     *enrichOn,
		LogMetrics: p.logMetrics,
		Rules:      p.logRules,
	}
}

// enricherBase is the part of the ingest enricher's config that the DaemonSet's
// receiver and the trace tier's application listeners share.
func (p *pipelines) enricherBase() otlpingest.Config {
	return otlpingest.Config{
		ContainerIDKeys: cli.SplitList(*ingestCidKeys),
		PodUIDKeys:      cli.SplitList(*ingestUIDKeys),
		Wait:            *ingestWait,
		PeerIPFallback:  *ingestPeerIP,
		Attrs:           p.attrBuilders.Ingest,
		Meta:            p.meta,
		Logger:          p.log,
	}
}

// startScraper starts the Prometheus scraper. The returned Scraper (nil when
// scraping is off) is exposed on /debug/targets.
func (p *pipelines) startScraper(ctx context.Context) *promscrape.Scraper {
	// Normalised by compileConfig; never re-read the flag here. Empty means the
	// kubelet scrapes are never scheduled, which only configWarnings reports.
	kubeletEP := p.kubeletBase
	kubeletScrapes := kubeletEP != "" && (*cadvisorOn || *nodeOn || *summaryOn)
	var sc0 *promscrape.Scraper
	if *metricsOn || kubeletScrapes {
		var targetHook func([]kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget
		if p.transforms != nil {
			targetHook = p.transforms.TransformTargets
		}
		sc := promscrape.New(promscrape.Config{
			Node:           *nodeName,
			TargetHook:     targetHook,
			Interval:       *scrapeInterval,
			Timeout:        *scrapeTimeout,
			Concurrency:    *scrapeConcurrency,
			BatchPoints:    *metricsBatch,
			BatchBytes:     *metricsBatchBytes,
			MaxSamples:     *maxSamples,
			Exemplars:      *exemplars,
			HealthMetrics:  *healthMetrics,
			DisableTargets: !*metricsOn,
			Kubelet: promscrape.KubeletConfig{
				Endpoint:       kubeletEP,
				Cadvisor:       *cadvisorOn,
				DisableRollups: !*rollupsOn,
				NodeMetrics:    *nodeOn,
				Summary:        *summaryOn,
				TokenFile:      *kubeletToken,
				InsecureTLS:    *kubeletInsecure,
				Meta:           p.meta,
			},
			Attrs:            p.attrBuilders,
			NodeInfo:         p.nodeInfo,
			Filters:          p.filters,
			Splitters:        p.splitters,
			Logger:           p.log,
			Targets:          p.meta,
			Auth:             p.meta,
			NativeHistograms: *nativeHists,
			Exporter:         p.out,
			StartTime:        time.Now(),
		})
		p.spawn(func() {
			sc.Run(ctx)
		})
		p.log.Info("prometheus scraper started", "node", *nodeName, "interval", *scrapeInterval,
			"targets", *metricsOn, "cadvisor", kubeletScrapes && *cadvisorOn, "nodeMetrics", kubeletScrapes && *nodeOn,
			"summary", kubeletScrapes && *summaryOn)
		sc0 = sc
	}
	return sc0
}

// startCgroupStats starts the high-frequency cgroup sampler (-cgroup-stats).
//
// It must build resources as the cadvisor scrape does, so it uses the Scraper's
// resolver and metadata cache. With every scrape off, sc is nil and it gets a
// resolver of its own.
func (p *pipelines) startCgroupStats(ctx context.Context, sc *promscrape.Scraper) error {
	if !*cgroupStatsOn {
		return nil
	}
	var resolver *promscrape.Resolver
	if sc != nil {
		resolver = sc.Resolver()
	} else {
		resolver = promscrape.NewResolver(promscrape.ResolverConfig{
			Meta: p.meta, Node: *nodeName, NodeInfo: p.nodeInfo, Attrs: p.attrBuilders,
		})
	}
	s, err := cgroupstats.New(cgroupstats.Config{
		Root:             *cgroupRoot,
		Interval:         *cgroupStatsIv,
		DiscoverInterval: *cgroupDiscoverIv,
		Resolver:         resolver,
		Logger:           p.log,
	})
	switch {
	case errors.Is(err, cgroupstats.ErrUnsupportedNode):
		// A property of the node (cgroup v1, or none mounted), which -check-config
		// cannot see. Degrade: failing would stop log shipping on such nodes over a
		// metric. A bad explicit -cgroup-stats-root is an operator error, fatal below.
		p.log.Error("cgroup stats are not available on this node; the pipeline is disabled and every other pipeline keeps running",
			"error", err, "flag", "-cgroup-stats", "root", cmp.Or(*cgroupRoot, cgroupstats.DefaultRoot))
		return nil
	case err != nil:
		return fmt.Errorf("cgroup stats: %w", err)
	}
	// Only now, so that 0 means "running and finding nothing" rather than "off".
	obs.RegisterCgroupStats(s.Containers, s.Unresolved)
	p.cgroupSampler = s
	p.spawn(func() {
		// Consumed: a window is reset as it is rendered and a failed payload is never
		// re-offered, so its script drops are counted now or never.
		s.Run(transform.Consumed(ctx), p.out, *scrapeInterval)
	})
	// The effective periods: New clamps one below the floor.
	p.log.Info("cgroup sampler started", "root", s.Root(), "interval", s.Interval(),
		"discoverInterval", s.DiscoverInterval(), "window", *scrapeInterval, "cgroups", s.Discovered())
	return nil
}

// startNodeInfo provides the node's labels and annotations for attribute
// templates, refreshed in the background. The provider never yields nil: until a
// lookup succeeds, or with a refresh of 0, it holds the bare name.
func startNodeInfo(ctx context.Context, meta *metaclient.Client, nodeName string, refresh time.Duration, log *slog.Logger, onReady func()) func() *attrs.NodeInfo {
	resolve := func(ctx context.Context) (*attrs.NodeInfo, error) {
		md, err := meta.Node(ctx, nodeName)
		if err != nil {
			return nil, err
		}
		return &attrs.NodeInfo{Name: nodeName, Labels: md.Labels, Annotations: md.Annotations}, nil
	}
	return selfmeta.Poll(ctx, resolve, selfmeta.PollConfig[attrs.NodeInfo]{
		Refresh: refresh,
		Initial: &attrs.NodeInfo{Name: nodeName},
		// Clears the metadata-service readiness gate; nil when there is none.
		OnFirst: func(*attrs.NodeInfo) {
			if onReady != nil {
				onReady()
			}
		},
		Log: log,
	})
}

// shutdownDrain bounds the producer join. During the shutdown sequence it is
// clamped to the shared deadline; on an early return it applies in full.
const shutdownDrain = 15 * time.Second

// metaTimeout is every metadata client's HTTP timeout. It must exceed the longest
// server-side wait a lookup can ask for.
func metaTimeout() time.Duration {
	return max(*metadataWait, *ingestWait) + 10*time.Second
}

// baseExportConfig is the exporter configuration the OTLP flags describe. A
// function so that -check-config can validate it without building anything.
func baseExportConfig() otlpexport.Config {
	cfg := otlpexport.ConfigFromFlags(otlpFlags)
	cfg.RetryAttempts = *otlpRetries
	cfg.RetryBackoff = *otlpBackoff
	cfg.MaxSendBytes = *otlpMaxSendBytes
	return cfg
}

// selfSink picks the export chain for the agent's own metrics: the pre-routing
// chain, forked through the shared transform program when transforms are on.
//
// Always the pre-routing one: a route matching the agent's own namespace would move
// the fleet's health signal off the buffered chain onto a tenant's destination. The
// debug tap is bypassed with it.
func selfSink(preRoute otlpexport.Exporter, transforms *transform.Wrapper) selfmeta.Exporter {
	if transforms != nil {
		return transforms.Fork(preRoute, nil)
	}
	return preRoute
}

// selfDescribing reports whether this process exports metrics carrying
// agentSelfResource, which make its own pod worth resolving. A trace-tier shard
// does: its edge metrics are emitted under its own identity.
func selfDescribing() bool {
	return *selfMetricsIntv > 0 || *serviceGraphOn
}

// buildAttrs compiles the resource-attribute builders from the config's
// resourceAttributes section.
func buildAttrs(cfg *attrs.Config) (*attrs.Builders, error) {
	var enable, disable []string
	if cfg != nil {
		enable, disable = cfg.Enable, cfg.Disable
	}
	filter, err := attrs.NewFilterFromLists(enable, disable)
	if err != nil {
		return nil, err
	}
	return attrs.NewBuilders(cfg, filter)
}
