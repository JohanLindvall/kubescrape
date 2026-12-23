// SPDX-License-Identifier: MIT

package main

// The warnings for legal but surprising configuration. The refusals are in
// validateConfig.

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/cgroupstats"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// plainSourcePodSelectionWarnings names the pod-selection keys on a plain log
// source, whose files have no pods, so the keys do nothing.
//
// Not refused: one ConfigMap is shared by every workload, and refusing would abort
// the singleton and the trace tier over a key they never read. Not gated on a
// pipeline either, so one -check-config speaks for all of them.
func plainSourcePodSelectionWarnings(logs *tailer.SourcesConfig) []string {
	if logs == nil {
		return nil
	}
	var out []string
	for i, s := range logs.Sources {
		if s.Containerd {
			continue
		}
		var keys []string
		if len(s.Namespaces) > 0 {
			keys = append(keys, "namespaces")
		}
		if len(s.ExcludeNamespaces) > 0 {
			keys = append(keys, "excludeNamespaces")
		}
		if len(s.Selector) > 0 {
			keys = append(keys, "selector")
		}
		if len(keys) > 0 {
			out = append(out, fmt.Sprintf(
				"logs.sources[%d] (%q) is a plain (non-containerd) source and %s selects pods, which its files do not have — the namespace filters read the CRI FILENAME at discovery and the selector reads pod labels at resolve time, so the key is IGNORED and every matched file is collected. "+
					"Set containerd: true if these are container logs, or narrow the source with include/exclude globs (or logs.rules, which costs the read first).",
				i, s.Name, strings.Join(keys, " and ")))
		}
	}
	return out
}

// configWarnings reports combinations that are legal but do something other than
// what they read like. Refuse instead when the config can only be a mistake.
// -check-config and every real start emit the same list.
func configWarnings(cfg agentConfig) []string {
	var out []string

	out = append(out, plainSourcePodSelectionWarnings(cfg.Logs)...)

	// journald has no cursor file of its own, so without one it resumes at the
	// journal tail and loses what was written while the process was down.
	if *positionsFile == "" && (*logsOn || *journaldOn) {
		out = append(out, "no -positions-file: offsets are not persisted — a -logs restart re-reads per -logs-unknown-files, and -journald resumes at the journal TAIL, losing every entry written while the process was down (journald has no cursor file of its own)")
	}

	// Without an endpoint the kubelet scrapes are never scheduled, so no counter
	// moves and nothing is logged. Judge the values, not whether they were typed:
	// the chart always renders them, and two of the flags default to on. Not
	// refused: a logs-only agent may leave them at their defaults.
	if *kubeletEndpoint == "" {
		var asked []string
		if *cadvisorOn {
			asked = append(asked, "-cadvisor")
		}
		if *nodeOn {
			asked = append(asked, "-node-metrics")
		}
		if *summaryOn {
			asked = append(asked, "-kubelet-summary")
		}
		if len(asked) > 0 {
			out = append(out, fmt.Sprintf(
				"-kubelet-endpoint is empty, so the kubelet scrapes that depend on it are never scheduled: %s. Nothing is attempted and nothing fails — no scrape counter moves and no error is logged — so the only symptom is the missing metrics. "+
					"Set -kubelet-endpoint=https://$(NODE_IP):10250 (the shipped manifests and the chart do), or turn those flags off so the startup log describes what is actually collected.",
				strings.Join(asked, ", ")))
		}
	}

	// Not refused, unlike a typed burst below 1: the requested rate is delivered
	// exactly, and a rate such as 0.4 lines/s is legitimate.
	if *logsRateLimit > 0 && *logsRateBurst <= 0 {
		if burst := 2 * *logsRateLimit; burst < 1 {
			out = append(out, fmt.Sprintf(
				"-logs-rate-limit=%g derives a token bucket of %g (-logs-rate-burst=0 means 2x the rate), below the one whole token a line costs: the tailer raises the bucket to 1 — the refill rate stays %g/s — because a bucket that cannot hold a token pauses every file forever, or with -logs-rate-drop discards every line. Set -logs-rate-burst explicitly to choose the bucket.",
				*logsRateLimit, burst, *logsRateLimit))
		}
	}

	// A tier-only flag off the tier is a mistake on this workload's own command
	// line. Tier-only sections are not (tierOnlySections): the ConfigMap is shared.
	if !*serviceGraphOn && *spanMetrics {
		out = append(out, "-ingest-span-metrics ignored: span metrics are derived from received traces, and traces are received by the trace tier (-service-graph), which this process is not")
	}
	// On the tier, the section does nothing without -ingest-span-metrics. Not
	// refused: the shared ConfigMap may carry it for a later enable.
	if *serviceGraphOn && !*spanMetrics && cfg.TraceMetrics != nil {
		out = append(out, "traceMetrics configured but inert: this is the trace tier, but -ingest-span-metrics is off, so no span metrics are derived and the section tunes nothing. Pass -ingest-span-metrics to derive them, or drop the section")
	}

	if *listen == "" {
		out = append(out, "-listen is empty: no /healthz, no /readyz and no /debug surfaces are served, so a rolling update cannot gate on this agent's readiness")
	}
	if *serviceGraphOn && !tierIngestOn() {
		out = append(out, "the trace tier accepts no application pushes (-service-graph-ingest=false, or both -service-graph-ingest-grpc and -service-graph-ingest-http are empty); it will only receive spans re-sharded by sibling shards")
	}

	// Dimensions the tier's aggregators will drop. Gated as the constructors are
	// reached. The constructors log the drops only at Debug, so that a start does
	// not report each twice.
	if *serviceGraphOn {
		out = append(out, cfg.ServiceGraph.DimensionWarnings()...) // nil-receiver safe
		if *spanMetrics && cfg.TraceMetrics != nil {
			out = append(out, cfg.TraceMetrics.DimensionWarnings()...)
		}
	}

	// traceSampling's guard rails decide per span: they rescue the error or slow
	// spans of a trace the probability dropped, and the tail sampler then judges,
	// and may export, that fragment as a whole trace.
	//
	// Not refused: keepErrors defaults to true, so that would reject any
	// probability next to tailSampling. Only when the probability drops traces;
	// otherwise there are no fragments.
	if *serviceGraphOn && cfg.TailSampling.Enabled() && cfg.TraceSampling != nil &&
		cfg.TraceSampling.Probability > 0 && cfg.TraceSampling.Probability < 1 {
		var rails []string
		if cfg.TraceSampling.KeepsErrors() {
			rails = append(rails, "keepErrors")
			if cfg.TraceSampling.KeepErrors == nil {
				rails[len(rails)-1] = "keepErrors (defaulted on)"
			}
		}
		if d, err := cfg.TraceSampling.SlowerThan(); err == nil && d > 0 {
			rails = append(rails, "keepSlowerThan")
		}
		if len(rails) > 0 {
			out = append(out, fmt.Sprintf(
				"traceSampling %s runs ABOVE tailSampling and decides PER SPAN: it rescues individual spans of traces the probability dropped, so the tail sampler is handed trace fragments and may export a trace that never existed. "+
					"Set traceSampling.keepErrors: false (and drop keepSlowerThan), and express the same intent as tail policies — statusCode: [ERROR] and latency — which judge whole traces. "+
					"traceSampling.probability is safe below a tail sampler (the two nest: a tail probabilistic policy at the same fraction keeps exactly what the head kept) and so is maxSpansPerSecond, which is an overload valve.",
				strings.Join(rails, " and ")))
		}
	}

	// `probability: 0` reads as "ship no traces" but keeps them all. Not refused:
	// 0 cannot be told from an unset field.
	if *serviceGraphOn && cfg.TraceSampling != nil && !cfg.TraceSampling.Enabled() && cfg.TraceSampling.Probability != 1 {
		out = append(out, fmt.Sprintf(
			"traceSampling is configured but samples nothing: probability=%v keeps EVERY trace (only a fraction strictly BETWEEN 0 and 1 samples — 0.1 is a tenth; 0 is indistinguishable from an unset field and means keep-all, not drop-all) and maxSpansPerSecond=%v is uncapped, so the section is inert and 100%% of the cluster's spans are shipped. "+
				"There is no value here that drops everything — stop the senders, or express the intent as tailSampling policies.",
			cfg.TraceSampling.Probability, cfg.TraceSampling.MaxSpansPerSecond))
	}

	// peerIsOurOwnWorkload needs this process's own pod, and without the lookup it
	// never vetoes. The misattribution is invisible: the peer_ip_rejected outcome
	// stays flat either way. Not refused: on a direct hop the fallback is right.
	if *serviceGraphOn && *ingestPeerIP && (!*selfAttrsOn || *selfAttrsRefresh <= 0) {
		off := "-self-attributes=false"
		if *selfAttrsOn {
			off = fmt.Sprintf("-self-attributes-refresh=%s (0 disables the lookup)", *selfAttrsRefresh)
		}
		out = append(out, fmt.Sprintf(
			"-ingest-peer-ip-fallback on the trace tier needs this process's own pod to veto an attribution that resolved to the tier's OWN workload, and %s never resolves it: a proxy, mesh or misaddressed hop then labels application spans with a kubescrape pod's identity — on every span, and with peer_ip_rejected flat, so it is indistinguishable from success. "+
				"Leave -self-attributes on with a positive -self-attributes-refresh, or drop -ingest-peer-ip-fallback and have senders carry k8s.pod.uid / container.id.", off))
	}

	// Lifting a line value into an identity attribute lets whatever writes the log
	// line set it, and k8s.namespace.name selects the tenant's route. The
	// pod-annotation path refuses these keys; here the config is the operator's
	// own, so a deliberate lift is legal but named.
	if cfg.LogAttributes != nil {
		for _, r := range cfg.LogAttributes.Rules {
			attr := r.Attribute
			if attr == "" {
				attr = r.Key
			}
			tgt := r.Target
			if tgt == "" {
				tgt = logattrs.TargetLog
			}
			// Only on the resource: routing and series identity read it there, and
			// rule keys and metric labels resolve these keys resource-first.
			if tgt == logattrs.TargetResource && attrs.ReservedIdentity(attr) {
				out = append(out, fmt.Sprintf(
					"logAttributes rule %q lifts a log-line value into %q, a RESOLVED-IDENTITY resource attribute: whatever writes the line controls it (k8s.namespace.name keys tenancy routing; service.instance.id and k8s.pod.* forge series identity). The pod-annotation path refuses these keys; lift into a differently-named attribute unless the workload is genuinely authoritative for this one.",
					r.Key, attr))
			}
			// The plumbing markers are honoured in different places: the router reads
			// route.ScriptMarker off a resource only, and the transform prune reads
			// transform.DropMarker off the element, which for logs is the record. A new
			// marker needs its own case above the inert arm.
			var why string
			switch {
			case attr == route.ScriptMarker && tgt == logattrs.TargetResource:
				why = "the router honours the route marker on a resource BEFORE its namespace globs, so whatever writes the line chooses the destination — and that route's tenant headers"
			case attr == transform.DropMarker && tgt == logattrs.TargetLog:
				why = "with any logs: transform program active, the engine's post-script prune DELETES every record carrying the drop marker and counts it into kubescrape_transform_dropped_total{signal=\"logs\"} as an operator-intended drop, so a line's own content decides whether its record ships"
			case attrs.ReservedPlumbing(attr):
				why = fmt.Sprintf("nothing reads this marker off a %s, so the rule is inert today — but it is kubescrape's own control-plane key, one changed `target:` away from the surface that does honour it", tgt)
			}
			if why != "" {
				out = append(out, fmt.Sprintf(
					"logAttributes rule %q lifts a log-line value into %q, which is kubescrape's OWN plumbing, not a describable attribute: %s. The pod-annotation path and the ingest receivers both refuse this key; lift into a differently-named attribute.",
					r.Key, attr, why))
			}
		}
	}

	// A route with its own endpoint does not inherit the flag base's credentials.
	// That is right, but losing them otherwise shows only as an export failure.
	if cfg.Routing != nil {
		base := baseExportConfig()
		for _, rt := range cfg.Routing.Routes {
			o := rt.ExportOverride()
			if dropped := otlpexport.DroppedBaseCredentials(&o, base); len(dropped) > 0 {
				out = append(out, fmt.Sprintf(
					"routing route %q names its own endpoint %q, so the flag base's collector credentials are NOT presented to it (%s): they authenticate this deployment to ITS collector, and this is a different host. "+
						"Set bearerTokenFile / caFile / insecureSkipVerify on the route itself if this destination needs them.",
					rt.Name, rt.Endpoint, strings.Join(dropped, ", ")))
			}
		}
	}

	// A CPU rate needs two readings inside one export window, so a sampling period
	// near the window yields nothing. The threshold is a judgement, so not refused.
	if *cgroupStatsOn && *scrapeInterval > 0 && *cgroupStatsIv*4 > *scrapeInterval {
		out = append(out, fmt.Sprintf(
			"-cgroup-stats-interval=%s against a -scrape-interval=%s export window yields at most %d samples per window: the CPU gauges need TWO readings to derive one rate and are omitted below that, and a one- or two-sample window's stddev/max/min is not a distribution — it is the last one re-stated (which the exported container_cpu_usage_samples / container_memory_working_set_bytes_samples then report as 0 or 1), i.e. the average the cadvisor scrape already publishes, under ten new names. "+
				"Sample at a small fraction of the window (the default 1s against 30s is 30 samples) or turn -cgroup-stats off.",
			*cgroupStatsIv, *scrapeInterval, *scrapeInterval / *cgroupStatsIv))
	}
	if *cgroupStatsOn && *cgroupStatsIv > 0 && *cgroupStatsIv < costlyCgroupInterval {
		out = append(out, fmt.Sprintf(
			"-cgroup-stats-interval=%s asks this node agent for %.0f cgroup file reads a second per 100 containers — on the process that also tails every log file on the node. "+
				"The default %s already resolves a burst far shorter than any export window; go below %s only for a measured reason.",
			*cgroupStatsIv, 300*float64(time.Second)/float64(*cgroupStatsIv),
			cgroupstats.DefaultInterval, costlyCgroupInterval))
	}
	// Fast discovery is paid for by the metadata service, not this node: every pass
	// re-offers every unresolved cgroup, and a pod's sandbox never resolves.
	if *cgroupStatsOn && *cgroupDiscoverIv > 0 && *cgroupDiscoverIv < costlyCgroupDiscoverInterval {
		out = append(out, fmt.Sprintf(
			"-cgroup-stats-discover-interval=%s re-walks the cgroup hierarchy and re-offers every unresolved cgroup to the metadata service that often; on a 110-pod node that is ~%.0f lookups a second while pods are starting, since each pod's sandbox cgroup is permanently unresolvable. "+
				"It does buy shorter-lived containers (the default %s misses most containers living under ~10s, and there is no counter for the ones it never sees) — go below %s deliberately, and watch kubescrape_cgroup_unresolved_total.",
			*cgroupDiscoverIv, 110*float64(time.Second)/float64(*cgroupDiscoverIv),
			cgroupstats.DefaultDiscoverInterval, costlyCgroupDiscoverInterval))
	}
	return out
}

// costlyCgroupInterval is where a legal -cgroup-stats-interval becomes costly
// enough to warn about. cgroupstats.MinInterval is the refused floor.
const costlyCgroupInterval = 500 * time.Millisecond

// costlyCgroupDiscoverInterval is the same for discovery. It is larger because a
// pass costs the metadata service one lookup per unresolved cgroup, on every node.
const costlyCgroupDiscoverInterval = 5 * time.Second

// tierOnlySections names the sections in cfg that only the trace tier reads, when
// this process is not the tier.
//
// Reported at Info, not as warnings: the DaemonSet, the singleton and the tier
// mount one ConfigMap, so a correct deployment has them on every node.
func tierOnlySections(cfg agentConfig) []string {
	if *serviceGraphOn {
		return nil
	}
	var out []string
	for _, sec := range tierOnly {
		if sec.present(cfg) {
			out = append(out, sec.name)
		}
	}
	return out
}

// tierOnly is every config section only the trace tier reads, with what
// "configured" means for it. TestEveryConfigSectionIsClassified checks it against
// sectionNames().
var tierOnly = []struct {
	name    string
	present func(agentConfig) bool
}{
	{"serviceGraph", func(c agentConfig) bool { return c.ServiceGraph != nil }},
	{"serviceGraphShards", func(c agentConfig) bool { return c.ServiceGraphShards != nil }},
	{"traceSampling", func(c agentConfig) bool { return c.TraceSampling != nil && c.TraceSampling.Enabled() }},
	{"tailSampling", func(c agentConfig) bool { return c.TailSampling.Enabled() }}, // nil-receiver safe
	{"traceMetrics", func(c agentConfig) bool { return c.TraceMetrics != nil }},
}

// parseScriptWarnings names every plain log source with parseScript set while no
// parse: hook is loaded: its lines ship unparsed, with nothing logged or counted.
//
// Not refused: the hook can arrive with a hot reload, and the ConfigMap is shared
// with workloads that have no -transforms-file.
func parseScriptWarnings(cfg agentConfig, hasParse bool) []string {
	if !*logsOn || hasParse || cfg.Logs == nil {
		return nil
	}
	var out []string
	for i, s := range cfg.Logs.Sources {
		if !s.ParseScript {
			continue
		}
		out = append(out, fmt.Sprintf(
			"logs.sources[%d] (%q) sets parseScript but no parse: hook is loaded (no -transforms-file, or the file defines no parse: section), so every line of this source ships unparsed. "+
				"Add a parse: section defining parse(line) to the transforms file, or drop parseScript from the source.",
			i, s.Name))
	}
	return out
}

// logConfigWarnings emits configWarnings plus the reports that need the compiled
// transforms program (prog, nil without -transforms-file).
func logConfigWarnings(cfg agentConfig, prog *transform.Program, log *slog.Logger) {
	for _, w := range configWarnings(cfg) {
		log.Warn(w)
	}
	for _, w := range parseScriptWarnings(cfg, prog.HasParse()) {
		log.Warn(w)
	}
}
