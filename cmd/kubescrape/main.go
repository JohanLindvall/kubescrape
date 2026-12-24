// SPDX-License-Identifier: MIT

// Command kubescrape serves Kubernetes pod and container metadata over HTTP.
//
// It builds an in-memory view of all pods via a single LIST followed by a
// WATCH (shared informers), plus a Service informer (service-annotation scrape
// discovery) and metadata-only informers for every owners.AllGVRs resource —
// the owner kinds and Namespaces and Nodes — so pod owner chains (Deployment,
// CronJob, ...) and namespace/node metadata resolve without caching full
// objects. With -servicemonitors it also watches ServiceMonitors and
// PodMonitors through dynamic informers.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/cli/kubecfg"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/owners"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/internal/server"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

func main() {
	// Until run() has parsed -log-level, an error must still come out as logfmt.
	slog.SetDefault(slog.New(cli.NewLogfmtHandler(os.Stderr, slog.LevelInfo)))
	if err := run(); err != nil {
		slog.Error("kubescrape failed", "error", err)
		os.Exit(1)
	}
}

// selfExportConfig is the self-metrics exporter's configuration. run() and
// validateConfig share it, so -check-config cannot accept a transport a real start
// then refuses.
func selfExportConfig() otlpexport.Config {
	cfg := otlpexport.ConfigFromFlags(otlpFlags)
	cfg.Headers = otlpHeaders.m
	return cfg
}

// serviceSelfResource is this process's own OTLP resource identity, used by the
// periodic and the final self-metrics export alike.
//
// It must call attrs.Identity: only that produces service.namespace, half of the
// Prometheus job, and the self-metadata stamp that also calls it may come late or
// never.
func serviceSelfResource() pcommon.Resource {
	res := pcommon.NewResource()
	a := res.Attributes()
	a.PutStr("service.name", serviceName)
	a.PutStr("service.version", obs.BuildVersion())
	if host, err := os.Hostname(); err == nil {
		a.PutStr("service.instance.id", host)
	}
	// Set here, not left to the self-metadata stamp: learning it later would
	// rename the job of running cumulative series mid-flight.
	if ns := selfmeta.Namespace(); ns != "" {
		a.PutStr("k8s.namespace.name", ns)
	}
	attrs.Identity(res)
	return res
}

// newMetadataStore builds the store with the operator's blocked-lookup cap.
// A function so a test can pin that the flag reaches the shed decision.
func newMetadataStore(ttl time.Duration, maxWaiters int) *store.Store {
	return store.New(ttl, store.WithMaxWaiters(maxWaiters))
}

// checkWaiterCap validates -max-blocked-lookups. Below 1 every blocking lookup is
// shed, a 503 on the first log line of every new container, so it is refused.
// Above the memory budget is allowed, with a WARN giving the arithmetic.
func checkWaiterCap(n int, log *slog.Logger) error {
	if n < 1 {
		return fmt.Errorf("-max-blocked-lookups %d: must be at least 1 (every blocking container lookup would be shed; "+
			"the default %d is store.WaiterBudgetBytes/store.WaiterCostBytes)", n, store.DefaultMaxWaiters)
	}
	if over := int64(n) * store.WaiterCostBytes; over > store.WaiterBudgetBytes {
		log.Warn("-max-blocked-lookups is above the memory budget its default was derived from",
			"waiters", n, "saturatedMiB", over>>20, "budgetMiB", int64(store.WaiterBudgetBytes)>>20,
			"perWaiterKiB", store.WaiterCostBytes>>10,
			"note", "parked lookups are unauthenticated HTTP handlers held for up to -wait-timeout; raise the pod's memory to match")
	}
	return nil
}

func run() error {
	flag.Parse()

	// stop cancels ctx without releasing the signal handler, so a SIGTERM during
	// the final export is still absorbed (cli.ShutdownContext).
	ctx, stop, releaseSignals := cli.ShutdownContext()
	defer releaseSignals() // registered first, so it runs last
	defer stop()

	log, err := cli.SetupLogging(*logLevel)
	if err != nil {
		return err
	}
	log.Info("kubescrape starting", "version", obs.BuildVersion(), "built", obs.BuildTime())
	// Before anything large is allocated. The chart sets no memory limit on this
	// binary, so this acts only for an operator who added one.
	cli.SetMemoryLimit(log)

	// Every refusal made before anything is acquired. -check-config runs exactly
	// this call, so a dry run cannot accept what the rollout refuses.
	if err := validateConfig(log); err != nil {
		return err
	}

	cfg, err := kubecfg.KubeConfig(*kubeconfig)
	if *checkConfig {
		// A kubeconfig the dry run cannot resolve is not a verdict on the
		// configuration: off-cluster it is expected, so the check still passes.
		host := "(unresolved)"
		if err != nil {
			log.Warn("no API server could be resolved here, so the dry run cannot say whether this deployment will reach one",
				"error", err, "kubeconfig", *kubeconfig,
				"note", "expected off-cluster: neither in-cluster credentials nor a kubeconfig are present")
		} else {
			host = cfg.Host
		}
		logStartupSummary(log, host)
		log.Info("config is valid")
		return nil
	}
	if err != nil {
		return fmt.Errorf("building kubernetes client config: %w", err)
	}
	cfg.UserAgent = "kubescrape"
	// These limits matter only for the initial list and relists after watch gaps.
	cfg.QPS = 50
	cfg.Burst = 100

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("creating kubernetes client: %w", err)
	}
	logStartupSummary(log, cfg.Host)
	metaClient, err := metadata.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("creating metadata client: %w", err)
	}

	st := newMetadataStore(*cacheTTL, *maxWaiters)
	obs.RegisterStoreStats(st.Stats)
	obs.RegisterWaiterStats(st.BlockedLookups, st.ShedLookups, st.DrainedLookups)

	factory := informers.NewSharedInformerFactoryWithOptions(client, *resync,
		informers.WithTransform(trimPod))
	svcIndex := services.NewIndex()
	// Anomalies decided under a write lock on the informer goroutine, where
	// nothing may log, so they are counted instead.
	obs.RegisterStoreAnomalies(st.NameReuses, svcIndex.NameReuses, st.ContestedPodIPs)
	obs.RegisterInformerFreshness(freshness.snapshot)
	synced, err := registerCoreInformers(factory, st, svcIndex)
	if err != nil {
		return err
	}

	metaFactory := metadatainformer.NewSharedInformerFactory(metaClient, *resync)
	ownerChanges := &owners.Changes{}
	listers, ownerSynced, err := registerOwnerInformers(metaFactory, ownerChanges)
	if err != nil {
		return err
	}
	synced = append(synced, ownerSynced...)
	resolver := owners.NewFromListers(listers)

	var monitors *servicemonitors.Index
	if *monitorsOn {
		dynClient, err := dynamic.NewForConfig(cfg)
		if err != nil {
			return fmt.Errorf("creating dynamic client: %w", err)
		}
		idx, smSynced, err := startServiceMonitors(ctx, dynClient, client.Discovery(), *resync, parseNamespaceSet(*monitorNamespaces), log)
		if err != nil {
			return err
		}
		if idx != nil {
			monitors = idx
			synced = append(synced, smSynced...)
		}
	}

	var exporter *otlpexport.Client
	if *selfMetricsIntv > 0 {
		var err error
		exporter, err = otlpexport.New(selfExportConfig())
		if err != nil {
			return fmt.Errorf("creating OTLP exporter: %w", err)
		}
		defer func() {
			if err := exporter.Close(); err != nil {
				log.Warn("closing the OTLP exporter", "error", err)
			}
		}()
	}
	// run waits for this group's final exports before the deferred exporter.Close.
	var wg sync.WaitGroup
	// One shared deadline, not a budget per step: fixed budgets sum past the 30s
	// default termination grace this Deployment runs on, and the kubelet would kill
	// the final exports. It begins only on the signal path; an early return races
	// no grace period.
	shutdown := cli.NewShutdown(shutdownTotal, log)
	stepBudget := func() time.Duration { return shutdown.Budget(shutdownStep) }
	// Registered after exporter.Close (LIFO): an early return must stop and drain
	// the goroutines before the exporter is closed under them.
	joined := false
	defer func() { joinOnEarlyReturn(joined, stop, &wg, stepBudget) }()
	var selfRes pcommon.Resource
	// selfOut adds this pod's own Kubernetes attributes to the exporter. The
	// periodic run and the final export must both use it, or a series' last point
	// carries a different resource. It stays nil while self-metrics are off.
	var selfOut selfmeta.Exporter
	if *selfMetricsIntv > 0 {
		selfRes = serviceSelfResource()
		selfOut = exporter
		if *selfAttrs {
			// Wait for the pod cache: the informers start below, so an immediate
			// lookup always misses. The pod gate alone, because a monitor informer
			// stuck on RBAC must not hold the attributes back.
			selfPod := selfmeta.StartPodAfter(ctx, selfResolver(st, resolver), selfmeta.DefaultRefresh,
				gatesSynced(ctx, synced, podGate), log)
			obs.RegisterSelfMetadata(func() bool { return selfPod() != nil })
			selfOut = selfmeta.Wrap(selfOut, selfPod, selfBuild)
		}
		wg.Go(func() {
			obs.Registry.Run(ctx, selfOut, *selfMetricsIntv, selfRes, log)
		})
		log.Info("self-metrics export started", "interval", *selfMetricsIntv)
	}

	factory.Start(ctx.Done())
	metaFactory.Start(ctx.Done())
	go st.Run(ctx)

	// The only active check on the API server; see apiserver.go.
	if startAPIServerWatchdog(ctx, apiserverProbe(metaClient), *apiserverProbeInterval, log) != nil {
		log.Info("api server probe started", "interval", *apiserverProbeInterval)
	}

	// Readiness latches, deliberately: do not re-evaluate the informers' health.
	// A 503 when the API server is unreachable would remove the Service endpoints
	// and cut every agent off a cache that is still useful. Staleness is
	// kubescrape_apiserver_reachable's to report.
	ready := make(chan struct{})
	obs.RegisterReadiness(gateStates(synced))
	go waitForCaches(ctx, synced, st, log, ready)

	var secretReader server.SecretReader
	var scrapeAuthTokens func() []string
	if *scrapeAuthOn {
		// Read the token before serving: an unauthenticated /v1/scrape-auth is a
		// cluster-wide secret leak, so a missing or empty token file must fail
		// startup.
		rt, err := newScrapeAuthTokens(*scrapeAuthTokenFile, log)
		if err != nil {
			return err
		}
		scrapeAuthTokens = rt.Tokens
		// Detects rotation on a clock: checking only on requests would leave a
		// revoked token accepted indefinitely.
		wg.Go(func() {
			rt.Run(ctx)
		})
		secretReader = &k8sSecretReader{client: client}
		log.Info("scrape auth secrets enabled", "tokenFile", *scrapeAuthTokenFile)
	}
	serverCfg := server.Config{
		Store:            st,
		Services:         svcIndex,
		Monitors:         monitors,
		Resolver:         resolver,
		OwnerGeneration:  ownerChanges.Generation,
		MaxWait:          *maxWait,
		CacheTTL:         *metaCacheTTL,
		Ready:            ready,
		Secrets:          secretReader,
		ScrapeAuthTokens: scrapeAuthTokens,
		Log:              log,
	}
	if err := serverCfg.Validate(); err != nil {
		return err
	}
	api := server.New(serverCfg)

	// Who may read this port. The /v1 metadata routes are unauthenticated by
	// design: they return pod, owner and namespace metadata, and no log line, metric
	// sample or credential (kubemeta.FilterAnnotations drops the annotations that
	// embed an applied spec). /v1/explain is the same metadata as a narrative.
	// /v1/scrape-auth returns Secret material and is the one authenticated route.
	// /debug is a static page of forms, and /healthz and /readyz stay open for the
	// kubelet.
	//
	// A route here that serves telemetry bodies would need the agent's gate
	// (cmd/kubescrape-agent/debugauth.go).
	srv := api.HTTPServer(*listen)

	// With the OTLP self-metrics push off, kubescrape_* rides /metrics instead.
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

	errCh := make(chan error, 1)
	go func() {
		log.Info("metadata api listening", "addr", *listen)
		errCh <- srv.ListenAndServe()
	}()
	// Unconditional, for the ListenAndServe-error arm: request contexts are not
	// derived from ctx, so nothing else wakes a parked lookup before the exit cuts
	// it. A second drain is a no-op.
	defer api.Drain()

	var runErr error
	select {
	case err := <-errCh:
		runErr = fmt.Errorf("http server: %w", err)
		// Not left to the deferred drain, which runs only after the remaining
		// shutdown steps have spent their budgets.
		if n := api.Drain(); n > 0 {
			log.Info("released blocked container lookups so they can be answered", "lookups", n)
		}
	case <-ctx.Done():
		shutdown.Begin()
		// WithoutCancel keeps ctx's values, which every shutdown step needs.
		// api.Drain, not st.Drain: a lookup also parks on the initial sync, before
		// the store has any waiters.
		runErr = shutdownHTTP(context.WithoutCancel(ctx), srv, api.Drain, api.InFlight, stepBudget(), log)
	}
	api.StopSecretReads()
	// Wait for the exporting goroutines' final flushes before exporter.Close.
	// Bounded: Registry.Run's own final export could otherwise spend the whole
	// budget and leave nothing for the export below.
	stop()
	if !cli.WaitFor(&wg, stepBudget()) {
		log.Warn("exporting goroutines did not stop within the shutdown budget; continuing with the final export")
	}
	joined = true
	if *selfMetricsIntv > 0 {
		// Registry.Run's own final export raced the other goroutines' last flushes;
		// export again so the counters they bumped are not lost.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepBudget())
		obs.Registry.FinalExport(fctx, selfOut, selfRes, log)
		cancel()
	}
	shutdown.Complete()
	return runErr
}
