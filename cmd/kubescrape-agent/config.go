// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/cgroupstats"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/promscrape"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/spanmetrics"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tracesample"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// agentConfig is the single -config YAML file.
type agentConfig struct {
	// ResourceAttributes builds exported resource attributes (defaults, static,
	// template attributes, per-pipeline overrides).
	ResourceAttributes *attrs.Config `json:"resourceAttributes,omitempty"`
	// Logs declares the tailer's log sources (include/exclude globs, containerd
	// vs plain, per-source attributes/encoding/compression).
	Logs *tailer.SourcesConfig `json:"logs,omitempty"`
	// LogAttributes lifts JSON/logfmt keys out of log lines onto records as
	// resource/scope/log attributes.
	LogAttributes *logattrs.Config `json:"logAttributes,omitempty"`
	// LogMetrics declares metrics derived from log lines.
	LogMetrics *metrics.DynamicConfig `json:"logMetrics,omitempty"`
	// Metrics holds per-pipeline keep/drop rules for scraped series and target
	// splitters.
	Metrics *promscrape.MetricsConfig `json:"metrics,omitempty"`
	// TraceMetrics tunes the RED metrics derived from trace spans (histogram
	// buckets, extra dimensions, cardinality cap). -ingest-span-metrics turns
	// them on, on the trace tier; this section only tunes them.
	TraceMetrics *spanmetrics.Config `json:"traceMetrics,omitempty"`
	// Routing fans exported payloads out by namespace to extra destinations
	// or tenants (headers); unmatched resources use the default chain.
	Routing *route.Config `json:"routing,omitempty"`
	// LogScrubbing redacts sensitive values (built-in + user patterns) from log
	// bodies on every log path, before enrichment copies from them.
	LogScrubbing *logscrub.Config `json:"logScrubbing,omitempty"`
	// ServiceGraph tunes edge pairing on the trace tier (-service-graph): the
	// wait window, the store and series caps, the latency buckets and the extra
	// dimensions. It is read only by that role.
	ServiceGraph *servicegraph.Config `json:"serviceGraph,omitempty"`
	// ServiceGraphShards tells a tier pod which shards exist, which one it is, and
	// how to reach the others. It is the richer form of the -service-graph-shard*
	// flags and wins field by field (see serviceGraphShardConfig).
	ServiceGraphShards *servicegraph.ReshardConfig `json:"serviceGraphShards,omitempty"`
	// TraceSampling drops spans before export: consistent trace-ID
	// probabilistic sampling with keep-errors/keep-slow guard rails and a
	// spans/second cap. It runs below the RED metrics tap, which sees every span.
	TraceSampling *tracesample.Config `json:"traceSampling,omitempty"`
	// TailSampling decides each trace as a whole, after buffering its spans for
	// a decision window. It runs on the trace tier, below traceSampling and both
	// taps. Buffered spans are acked before they are decided, so a hard kill
	// loses them.
	TailSampling *tailbuffer.Config `json:"tailSampling,omitempty"`
	// Export overlays per-signal OTLP destinations and default-chain additions
	// (static headers, an mTLS client certificate) onto the -otlp-* flag base.
	Export *otlpexport.ExportConfig `json:"export,omitempty"`
}

// configSectionTable is every agentConfig section, in declaration order. The -config
// help and the startup summary read it, so a section missing here is reported as
// not configured. TestConfigSectionTableMatchesTheStruct checks it.
var configSectionTable = []struct {
	name    string
	present func(agentConfig) bool
}{
	{"resourceAttributes", func(c agentConfig) bool { return c.ResourceAttributes != nil }},
	{"logs", func(c agentConfig) bool { return c.Logs != nil }},
	{"logAttributes", func(c agentConfig) bool { return c.LogAttributes != nil }},
	{"logMetrics", func(c agentConfig) bool { return c.LogMetrics != nil }},
	{"metrics", func(c agentConfig) bool { return c.Metrics != nil }},
	{"traceMetrics", func(c agentConfig) bool { return c.TraceMetrics != nil }},
	{"routing", func(c agentConfig) bool { return c.Routing != nil }},
	{"logScrubbing", func(c agentConfig) bool { return c.LogScrubbing != nil }},
	{"serviceGraph", func(c agentConfig) bool { return c.ServiceGraph != nil }},
	{"serviceGraphShards", func(c agentConfig) bool { return c.ServiceGraphShards != nil }},
	{"traceSampling", func(c agentConfig) bool { return c.TraceSampling != nil }},
	{"tailSampling", func(c agentConfig) bool { return c.TailSampling != nil }},
	{"export", func(c agentConfig) bool { return c.Export != nil }},
}

func sectionNames() []string {
	names := make([]string, 0, len(configSectionTable))
	for _, sec := range configSectionTable {
		names = append(names, sec.name)
	}
	return names
}

func configSections() string { return strings.Join(sectionNames(), ", ") }

// presentSections lists the sections cfg carries, in declaration order.
func presentSections(cfg agentConfig) []string {
	var present []string
	for _, sec := range configSectionTable {
		if sec.present(cfg) {
			present = append(present, sec.name)
		}
	}
	return present
}

// loadAgentConfig reads and strictly parses the unified config file. No package loads
// its own section from a file; a standalone loader belongs in that package's tests.
func loadAgentConfig(path string) (*agentConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg agentConfig
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &cfg, nil
}

// flagWasSet reports whether the operator typed this flag. Never compare against
// the default instead: a default must not trip a refusal.
//
// A var for the tests: flag.Set cannot be undone, so a test typing a flag would
// leak into the next.
var flagWasSet = func(name string) bool {
	set := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			set = true
		}
	})
	return set
}

// checkFlagValues refuses typed flag values whose only workable meaning is not the
// one the flag reads like. Consumers normalise such values, but an operator who
// typed one would silently get something else.
//
// Only typed values, and regardless of whether the pipeline reading them is on: an
// unrelated toggle must not make the same value legal or illegal.
func checkFlagValues() error {
	for _, r := range []struct {
		flag    string
		value   any
		refused bool
		reason  string
	}{
		// The value is each request's whole context budget, so a non-positive one
		// expires before the request goes out.
		{"scrape-timeout", *scrapeTimeout, *scrapeTimeout <= 0,
			"does not mean 'no timeout': the value IS each request's context budget, so a non-positive one expires before the request goes out and every target plus both kubelet scrapes fail with 'context deadline exceeded'. " +
				"Pass a positive duration (the default is 15s); this flag has no spelling for 'unbounded'"},
		// A line costs one whole token, so a smaller bucket never grants. Zero is the
		// sentinel for "derive it", and the chart always passes it.
		{"logs-rate-burst", *logsRateBurst, *logsRateBurst != 0 && *logsRateBurst < 1,
			"is a bucket that can never admit a line: a line spends one WHOLE token and the bucket never holds more than the burst, so pause mode stops reading every log file on this node forever (with -logs-rate-drop, every line is discarded instead). " +
				"Pass a burst of 1 or more, or -logs-rate-burst=0 to derive it as 2x -logs-rate-limit"},
		// time.NewTicker panics on a non-positive period, when the pipeline starts.
		{"cgroup-stats-interval", *cgroupStatsIv, *cgroupStatsIv <= 0,
			fmt.Sprintf("is not a sampling period: this flag has no spelling for 'as fast as possible' or for 'off' (-cgroup-stats=false is off). "+
				"Pass a positive duration well below -scrape-interval, which is the window the distribution describes (the default is %s)", cgroupstats.DefaultInterval)},
		// One sweep is three cgroup reads per container, so a very short period is a
		// busy loop on the process that also tails every log file.
		{"cgroup-stats-interval", *cgroupStatsIv, *cgroupStatsIv < cgroupstats.MinInterval,
			fmt.Sprintf("is below the %s floor: one sweep is three cgroup file reads per container, so this asks the node agent for %.0f reads a second per 100 containers and buys no burst resolution that survives a %s export window. "+
				"Pass %s or more (the default is %s)",
				cgroupstats.MinInterval, 300*float64(time.Second)/float64(*cgroupStatsIv),
				*scrapeInterval, cgroupstats.MinInterval, cgroupstats.DefaultInterval)},
		// As above: a ticker panic, and below the floor every pass re-offers every
		// unresolved cgroup to the metadata service.
		{"cgroup-stats-discover-interval", *cgroupDiscoverIv, *cgroupDiscoverIv <= 0,
			fmt.Sprintf("is not a discovery cadence: this flag has no spelling for 'never re-scan' or for 'off' (-cgroup-stats=false is off), and discovery is the ONLY way a container enters the sampled set. "+
				"Pass a positive duration (the default is %s)", cgroupstats.DefaultDiscoverInterval)},
		{"cgroup-stats-discover-interval", *cgroupDiscoverIv, *cgroupDiscoverIv < cgroupstats.MinDiscoverInterval,
			fmt.Sprintf("is below the %s floor: every pass walks the cgroup hierarchy AND asks the metadata service about each cgroup that has not resolved yet, which on a fresh node is one per pod (the sandbox cgroup, which never resolves) for the first few minutes. "+
				"Pass %s or more (the default is %s)",
				cgroupstats.MinDiscoverInterval, cgroupstats.MinDiscoverInterval, cgroupstats.DefaultDiscoverInterval)},
		// cumagg.Store.Run substitutes a minute for a non-positive period, while the
		// startup lines print the typed value.
		{"ingest-span-metrics-interval", *spanMetricsIv, *spanMetricsIv <= 0,
			"is not an export period: this flag has no spelling for 'as fast as possible' or for 'off' (-ingest-span-metrics=false is off). " +
				"Pass a positive duration (the default is 1m)"},
		{"service-graph-interval", *serviceGraphIv, *serviceGraphIv <= 0,
			"is not an export period: this flag has no spelling for 'as fast as possible' or for 'off' (-service-graph=false is off). " +
				"Pass a positive duration (the default is 1m)"},
		// A non-positive period stops the scraper, while the cgroup sampler substitutes
		// its own window and keeps exporting.
		{"scrape-interval", *scrapeInterval, *scrapeInterval <= 0,
			"is not a scrape period: a non-positive one stops the whole scrape loop — every annotation-discovered target and all three kubelet scrapes — while -cgroup-stats keeps exporting on a 30s window of its own; this flag has no spelling for 'off' " +
				"(-metrics=false -cadvisor=false -node-metrics=false -kubelet-summary=false is off). Pass a positive duration (the default is 30s)"},
		// metrics.DynamicMetricSet.Run reads a non-positive period as "never export"
		// but still observes every line.
		{"logs-metrics-interval", *logsMetricsEvery, *logsMetricsEvery <= 0,
			"is not an export period: a non-positive one still matches and observes every log line and never exports the result (only the final flush at shutdown sends); this flag has no spelling for 'off' " +
				"(removing the logMetrics section is off). Pass a positive duration (the default is 30s)"},
		// A relative root resolves against the working directory and finds nothing,
		// without an error.
		{"cgroup-stats-root", strconv.Quote(*cgroupRoot), *cgroupRoot != "" && !filepath.IsAbs(*cgroupRoot),
			fmt.Sprintf("must be an absolute path (empty autodetects %s): a relative one resolves against the container's working directory and would find no cgroups while reporting no error", cgroupstats.DefaultRoot)},
		// otlpingest.NewServer turns a negative into the default, but the neighbouring
		// -otlp-max-send-bytes documents "negative disables", so -1 would be typed for
		// "no bound". There is none to offer: it protects an unauthenticated listener.
		{"ingest-max-in-flight", *ingestMaxInFlight, *ingestMaxInFlight < 0,
			"is not 'unbounded': a negative value is normalised to the built-in default (32), so the concurrency bound runs at the default while the flag reads as unbounded. " +
				"Pass a positive bound, or 0 for the default; this flag has no spelling for 'no bound' — it is what keeps an unauthenticated listener from being an OOM the process cannot defend against (the neighbouring -otlp-max-send-bytes is the flag where a negative disables)"},
		{"ingest-grpc-max-recv-bytes", *ingestGRPCMaxRecv, *ingestGRPCMaxRecv < 0,
			"is not 'no cap': a negative value is normalised to gRPC's own default (4 MiB), and every larger push is then refused with ResourceExhausted while the cap looks disabled. " +
				"Pass a positive byte count, or 0 for the default; unlike -otlp-max-send-bytes, this flag has no spelling for 'unbounded'"},
	} {
		if r.refused && flagWasSet(r.flag) {
			return fmt.Errorf("-%s=%v %s", r.flag, r.value, r.reason)
		}
	}
	return nil
}

// checkFlagChoices refuses a value outside a flag's closed set, or a combination
// that names nothing to do, whether typed or not: no default spells any of these.
func checkFlagChoices() error {
	switch otlpingest.MetricsMode(*ingestMetrics) {
	case otlpingest.MetricsResource, otlpingest.MetricsDatapoint, otlpingest.MetricsAuto:
	default:
		return fmt.Errorf("invalid -ingest-metrics-mode %q (want resource, datapoint or auto)", *ingestMetrics)
	}
	switch *logsUnknownFiles {
	case "auto", "end", "start":
	default:
		return fmt.Errorf("invalid -logs-unknown-files %q (want auto, end or start)", *logsUnknownFiles)
	}
	if *ingestOn && *ingestGRPC == "" && *ingestHTTP == "" {
		return errors.New("-ingest is set but both -ingest-grpc-endpoint and -ingest-http-endpoint are empty")
	}
	// A build without the tag does not link the package that defines these values
	// (see buildtags.go); the same holds for the azure flags below.
	if err := validateEventsFlags(); err != nil {
		return err
	}
	return validateAzureFlags()
}

// validateConfig is compileConfig's dry-run face: a verdict, with the result
// discarded.
func validateConfig(cfg agentConfig, transformsFile string) error {
	_, err := compileConfig(cfg, transformsFile)
	return err
}

// compiledConfig is everything compileConfig compiled that a real start uses, so
// that nothing is compiled or read twice. Every field is nil or empty when its
// section is absent.
type compiledConfig struct {
	attrs      *attrs.Builders
	logAttrs   *logattrs.Extractor
	scrub      *logscrub.Scrubber
	logMetrics *metrics.DynamicMetricSet
	// logRules is the logs.rules chain, shared by every log producer.
	logRules *logline.LineFilter
	// logSources is the validated logs.sources list; nil means the tailer's
	// default containerd source over -log-dir.
	logSources    []tailer.Source
	metricFilters *promscrape.MetricFilters
	splitters     []*promscrape.Splitter
	// kubeletBase is the normalised -kubelet-endpoint; "" when the flag is empty.
	kubeletBase string
	// routes holds one exporter config per routing.routes entry, index for
	// index (validateRoutes); nil without a routing section.
	routes []otlpexport.Config
	// transforms is the compiled -transforms-file; nil without the flag.
	transforms *transform.Program
}

// compileConfig compiles every section of the unified config and the transforms
// file, refusing what a start would refuse. It must acquire nothing: no listeners,
// spools, positions file or network. run() and -check-config both use it, so every
// new config surface must be added here.
//
// extra reaches only the logMetrics set and must not affect whether it compiles.
func compileConfig(cfg agentConfig, transformsFile string, extra ...metrics.Option) (*compiledConfig, error) {
	var cc compiledConfig
	if err := checkExcludedPipelines(); err != nil {
		return nil, err
	}
	if err := checkFlagValues(); err != nil {
		return nil, err
	}
	if err := checkFlagChoices(); err != nil {
		return nil, err
	}
	// The one place the flag is read, so the value checked is the value scraped.
	kb, err := kubeletBase(*kubeletEndpoint)
	if err != nil {
		return nil, err
	}
	cc.kubeletBase = kb
	// Judge exactly the Configs BuildExporter would build: every merged per-signal
	// destination, and the default chain only when it is used. With all three
	// signals overridden the flag endpoint is never dialled and must not be refused.
	if err := cfg.Export.ValidateAgainst(baseExportConfig()); err != nil {
		return nil, err
	}
	if cc.attrs, err = buildAttrs(cfg.ResourceAttributes); err != nil {
		return nil, fmt.Errorf("resourceAttributes: %w", err)
	}
	if cc.logAttrs, err = compileLogAttrs(cfg.LogAttributes); err != nil {
		return nil, fmt.Errorf("logAttributes: %w", err)
	}
	if cc.scrub, err = compileScrub(cfg.LogScrubbing); err != nil {
		return nil, fmt.Errorf("logScrubbing: %w", err)
	}
	if cc.logMetrics, err = compileLogMetrics(cfg.LogMetrics, extra...); err != nil {
		return nil, fmt.Errorf("logMetrics: %w", err)
	}
	if cfg.Metrics != nil {
		if cc.metricFilters, err = promscrape.NewMetricFilters(cfg.Metrics.Pipelines); err != nil {
			return nil, fmt.Errorf("metrics.pipelines: %w", err)
		}
		if cc.splitters, err = promscrape.NewSplitters(cfg.Metrics.Splitters); err != nil {
			return nil, fmt.Errorf("metrics.splitters: %w", err)
		}
	}
	if cc.logSources, err = compileSources(cfg.Logs); err != nil {
		return nil, fmt.Errorf("logs.sources: %w", err)
	}
	if cc.logRules, err = compileLogRules(cfg.Logs); err != nil {
		return nil, fmt.Errorf("logs.rules: %w", err)
	}
	if cfg.TraceMetrics != nil {
		if err := cfg.TraceMetrics.Validate(); err != nil {
			return nil, fmt.Errorf("traceMetrics: %w", err)
		}
	}
	if cfg.TraceSampling != nil {
		if err := cfg.TraceSampling.Validate(); err != nil {
			return nil, fmt.Errorf("traceSampling: %w", err)
		}
	}
	if err := cfg.TailSampling.Validate(); err != nil { // nil-receiver safe
		return nil, fmt.Errorf("tailSampling: %w", err)
	}
	if err := cfg.ServiceGraph.Validate(); err != nil { // nil-receiver safe
		return nil, fmt.Errorf("serviceGraph: %w", err)
	}
	// Every pod in the cluster can reach the shard's receiver, so an
	// unauthenticated one is refused. The chart omits the flag when no Secret is
	// configured, so that this is what an operator sees. The file itself is read at
	// the real start.
	if *serviceGraphOn && strings.TrimSpace(*serviceGraphToken) == "" {
		return nil, errors.New("-service-graph requires -service-graph-token-file: the shard's span receiver is reachable from every pod in the cluster and must not be unauthenticated")
	}
	// A shard with no listener receives nothing. sgReceiver.Run refuses it too, but
	// only at the real start.
	if *serviceGraphOn && *serviceGraphListen == "" && *serviceGraphHTTPListen == "" {
		return nil, errors.New(msgShardNoListener)
	}
	// Not only on the tier: -ingest and -service-graph-ingest share their default
	// ports.
	if err := listenersDistinct(); err != nil {
		return nil, err
	}
	// Only on the tier, like every tier-only refusal: the ConfigMap is shared, and
	// elsewhere the flags are empty, so a valid section would look half-filled and
	// stop the other workloads.
	if *serviceGraphOn {
		shards, err := serviceGraphShardConfig(cfg.ServiceGraphShards)
		if err != nil {
			return nil, err
		}
		// ValidateAgainst, not Validate: it also judges the per-shard exporter
		// configs NewResharder derives from the flag base.
		if err := shards.ValidateAgainst(baseExportConfig()); err != nil { // its messages already name the section
			return nil, err
		}
		// The section cannot see the flags, so check the ring against this shard's
		// own listeners here.
		if err := shardRingReachesThisShard(shards); err != nil {
			return nil, err
		}
	}
	if cfg.Routing != nil {
		if cc.routes, err = validateRoutes(cfg.Export, cfg.Routing.Routes); err != nil {
			return nil, err
		}
	}
	if cc.transforms, err = compileTransforms(transformsFile); err != nil {
		return nil, fmt.Errorf("transforms: %w", err)
	}
	// TailSampling.Validate uses a placeholder script, so check the transforms file
	// here. Only on the tier: the other workloads share the ConfigMap but not the
	// transforms file.
	if *serviceGraphOn && cfg.TailSampling.Enabled() && cfg.TailSampling.UsesScript() && !cc.transforms.HasSample() {
		return nil, errors.New("tailSampling: a `type: script` policy requires -transforms-file with a sample: section defining decide(trace)")
	}
	return &cc, nil
}

// Per-section compile helpers. compileConfig and the -test-config harness must
// share them, so that a refusal lands in both. They acquire nothing.

// compileScrub compiles the logScrubbing section; nil = no scrubbing.
func compileScrub(cfg *logscrub.Config) (*logscrub.Scrubber, error) {
	if cfg == nil {
		return nil, nil
	}
	return logscrub.New(*cfg)
}

// compileLogAttrs compiles the logAttributes section; nil when absent or empty.
func compileLogAttrs(cfg *logattrs.Config) (*logattrs.Extractor, error) {
	return logattrs.New(cfg)
}

// compileLogRules compiles the logs.rules chain; nil when the logs section is
// absent. Every log producer shares it, so it is needed even with -logs=false.
func compileLogRules(logs *tailer.SourcesConfig) (*logline.LineFilter, error) {
	if logs == nil {
		return nil, nil
	}
	return logline.NewLineFilter(logs.Rules)
}

// compileSources validates the logs.sources list; nil when the section is absent,
// which means the default containerd source over -log-dir.
func compileSources(logs *tailer.SourcesConfig) ([]tailer.Source, error) {
	if logs == nil {
		return nil, nil
	}
	return tailer.ValidateSources(logs.Sources)
}

// compileLogMetrics compiles the logMetrics section into a set; nil when the
// section is absent or empty. The name prefix takes part in validation: an empty
// rule name is legal only because of it.
func compileLogMetrics(cfg *metrics.DynamicConfig, extra ...metrics.Option) (*metrics.DynamicMetricSet, error) {
	if cfg == nil || len(cfg.Metrics) == 0 {
		return nil, nil
	}
	opts := append([]metrics.Option{metrics.WithNamePrefix(*logsMetricsPrefix)}, extra...)
	return metrics.NewDynamicMetricSet(cfg.Metrics, opts...)
}

// compileTransforms compiles the -transforms-file; "" = none.
func compileTransforms(file string) (*transform.Program, error) {
	if file == "" {
		return nil, nil
	}
	return transform.CompileFile(file)
}
