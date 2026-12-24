// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// printConfigSummary dumps the effective configuration. Every real start and
// -check-config both emit it, so they cannot describe different agents. Never log
// a credential here, only the path it is read from.
func printConfigSummary(cfg agentConfig, log *slog.Logger) {
	on := func(b bool) string {
		if b {
			return "on"
		}
		return "off"
	}
	// Derived, not enumerated: a section missing from a hand-written list would
	// read as "not configured".
	sections := presentSections(cfg)
	if len(sections) == 0 {
		sections = append(sections, "(none)")
	}

	// "requested", not "on": a node without cgroup v2 disables this pipeline, and
	// the startup log reports which happened.
	cgroupStats := "off"
	if *cgroupStatsOn {
		cgroupStats = "requested"
	}

	log.Info("effective configuration",
		// The role decides service.instance.id.
		"role", agentRole(),
		"sections", strings.Join(sections, ","),
		// These depend on build tags (buildtags.go).
		"optionalPipelines", builtPipelines(),
		"pipelines", fmt.Sprintf("logs=%s metrics=%s cadvisor=%s cgroupStats=%s node=%s summary=%s journald=%s ingest=%s events=%s azure=%s serviceGraph=%s",
			on(*logsOn), on(*metricsOn), on(*cadvisorOn), cgroupStats, on(*nodeOn), on(*summaryOn), on(*journaldOn), on(*ingestOn), on(*eventsOn), on(*azureOn), on(*serviceGraphOn)),
		"positionsFile", *positionsFile,
		"transformsFile", *transformsFile,
		"enrich", *enrichOn,
		"selfAttributes", *selfAttrsOn,
		"logLevel", *logLevel,
	)

	// Credentials appear as paths only.
	dest := append([]any{"metadataEndpoint", *metadataURL}, otlpFlags.SummaryAttrs()...)
	dest = append(dest,
		"kubeletEndpoint", *kubeletEndpoint,
		"bufferDir", *bufferDir,
		"bufferMaxBytes", *bufferMax,
	)
	for _, s := range cfg.Export.Overrides() {
		if s.Override != nil && s.Override.Endpoint != "" {
			// otlpLogsEndpoint, otlpMetricsEndpoint, otlpTracesEndpoint.
			dest = append(dest, "otlp"+strings.ToUpper(s.Name[:1])+s.Name[1:]+"Endpoint", s.Override.Endpoint)
		}
	}
	log.Info("effective destinations", dest...)

	// An empty listener is never bound and says nothing itself.
	var listeners []any
	for _, l := range processListeners() {
		listeners = append(listeners, l.key, l.addr)
		if l.flag == "-listen" {
			listeners = append(listeners, "debugAccess", debugAccessMode())
		}
	}
	log.Info("effective listeners", listeners...)

	// Read from the resource agentSelfResource stamps: a second derivation could
	// report one instance while the metrics carry another.
	self := agentSelfResource(*nodeName).Attributes()
	selfAttr := func(k string) string {
		if v, ok := self.Get(k); ok {
			return v.AsString()
		}
		return "" // absent: no namespace known, or no instance derivable
	}
	log.Info("effective identity",
		"node", *nodeName,
		"namespace", selfAttr("k8s.namespace.name"),
		"serviceName", selfAttr("service.name"),
		"instance", selfAttr("service.instance.id"),
		"selfAttributesRefresh", *selfAttrsRefresh,
		"selfMetricsInterval", *selfMetricsIntv,
	)

	limits := []any{
		"scrapeInterval", *scrapeInterval,
		"scrapeTimeout", *scrapeTimeout,
		"scrapeConcurrency", *scrapeConcurrency,
		"metadataWait", *metadataWait,
		"logsExcludeNamespaces", strings.Join(cli.SplitList(*excludeNs), ","),
		"logsUnknownFiles", *logsUnknownFiles,
		"logsBatchSize", *logsBatch,
		"logsFlushInterval", *logsFlush,
		"logsMaxEntryBytes", *maxEntryBytes,
		"logsRateLimit", *logsRateLimit,
		"logsMetricsInterval", *logsMetricsEvery,
	}
	// Printed resolved: the flags default to 0, which would read as unbounded.
	if *ingestOn || (*serviceGraphOn && tierIngestOn()) {
		limits = append(limits,
			"ingestMaxInFlight", otlpingest.EffectiveMaxInFlight(*ingestMaxInFlight),
			"ingestGRPCMaxRecvBytes", otlpingest.EffectiveMaxRecvBytes(*ingestGRPCMaxRecv),
			"ingestMetadataWait", *ingestWait)
	}
	log.Info("effective limits", limits...)

	if cfg.LogMetrics != nil {
		log.Info("logMetrics", "rules", len(cfg.LogMetrics.Metrics))
	}
	if cfg.Routing != nil {
		for _, rt := range cfg.Routing.Routes {
			log.Info("routing route", "route", rt.Name, "namespaces", strings.Join(rt.Namespaces, ","), "endpoint", rt.Endpoint)
		}
	}
	// The merged shard set, since the chart sets only the flags. A shard count that
	// does not match the StatefulSet silently leaves traces unpaired.
	if *serviceGraphOn {
		if shards, err := serviceGraphShardConfig(cfg.ServiceGraphShards); err == nil && shards.Enabled() {
			count := shards.Replicas
			if len(shards.Endpoints) > 0 {
				count = len(shards.Endpoints)
			}
			log.Info("service-graph forwarding", "shards", count, "statefulSet", shards.StatefulSet,
				"namespace", shards.Namespace, "port", shards.Port, "endpoints", strings.Join(shards.Endpoints, ","))
		}
		log.Info("service-graph shard role", "listen", *serviceGraphListen, "httpListen", *serviceGraphHTTPListen,
			"interval", *serviceGraphIv, "tokenFile", *serviceGraphToken)
	}
	if inert := tierOnlySections(cfg); len(inert) > 0 {
		log.Info("tier-only config sections present; only the trace tier (-service-graph) reads them, so they are inert on this workload",
			"sections", strings.Join(inert, ","), "role", agentRole())
	}
}

// agentRole names the deployment shape this process is in.
func agentRole() string {
	switch {
	case shardRole():
		return "trace-tier-shard"
	case singletonRole():
		return "cluster-singleton"
	default:
		return "node-agent"
	}
}
