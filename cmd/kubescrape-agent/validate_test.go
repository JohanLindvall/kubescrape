// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/agent/tracesample"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// -check-config must reject everything a real start rejects.
func TestValidateConfigRejectsBadSections(t *testing.T) {
	cases := []struct {
		name string
		cfg  agentConfig
		want string
	}{
		{
			"unknown scrub pattern",
			agentConfig{LogScrubbing: &logscrub.Config{Builtin: []string{"no-such"}}},
			"logScrubbing",
		},
		{
			"malformed routing glob",
			agentConfig{Routing: &route.Config{Routes: []route.Route{
				{Name: "team-a", Namespaces: []string{"team-[a"}},
			}}},
			"routing",
		},
		{
			"route without namespaces",
			agentConfig{Routing: &route.Config{Routes: []route.Route{{Name: "x"}}}},
			"namespaces are required",
		},
		{
			// route("name") resolves to the first route of a name and the per-route series
			// are keyed by it.
			"duplicate route name",
			agentConfig{Routing: &route.Config{Routes: []route.Route{
				{Name: "team", Namespaces: []string{"team-a-*"}, Headers: map[string]string{"X-Scope-OrgID": "a"}},
				{Name: "team", Namespaces: []string{"team-b-*"}, Headers: map[string]string{"X-Scope-OrgID": "b"}},
			}}},
			`name "team" is already used by route 0`,
		},
		{
			"malformed trace-sampling duration",
			agentConfig{TraceSampling: &tracesample.Config{Probability: 0.5, KeepSlowerThan: "2quarters"}},
			"traceSampling",
		},
		{
			// The dry run compiles the policy list.
			"unknown tail-sampling policy type",
			agentConfig{TailSampling: &tailbuffer.Config{Config: tailsample.Config{
				Policies: []tailsample.PolicyConfig{{Name: "x", Type: "sometimes"}}}}},
			"tailSampling",
		},
		{
			"malformed tail-sampling duration",
			agentConfig{TailSampling: &tailbuffer.Config{
				Config:       tailsample.Config{Policies: []tailsample.PolicyConfig{{Name: "all", Type: tailsample.TypeAlwaysSample}}},
				DecisionWait: "five seconds"}},
			"decisionWait",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateConfig(tc.cfg, "")
			if err == nil {
				t.Fatalf("validateConfig accepted an invalid config")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name the offending section (%q)", err, tc.want)
			}
		})
	}
}

func TestValidateConfigAcceptsEmpty(t *testing.T) {
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("an empty config must be valid: %v", err)
	}
}

// A start uses what compileConfig returns, so a section left nil would be off
// although -check-config accepts it. An absent section must be nil, which the
// start functions test for.
func TestCompileConfigHandsTheStartEverythingItCompiled(t *testing.T) {
	restoreKubeletFlags(t)
	dir := t.TempDir()
	cfg, err := loadAgentConfig(writeFile(t, dir, "config.yaml", `
resourceAttributes:
  static:
    k8s.cluster.name: prod
logAttributes:
  rules:
    - key: level
      attribute: log.level
logScrubbing:
  builtin: [defaults]
logMetrics:
  metrics:
    - name: errors_total
      value: "1"
      match: ["level=error"]
logs:
  sources:
    - name: app
      include: ["/var/log/app/*.log"]
  rules:
    - action: drop
      match: ["__severity__=debug"]
metrics:
  pipelines:
    all:
      - action: drop
        metrics: "go_.*"
routing:
  routes:
    - name: team-a
      namespaces: ["team-a-*"]
      headers: {X-Scope-OrgID: a}
`))
	if err != nil {
		t.Fatal(err)
	}
	transforms := writeFile(t, dir, "transforms.yaml", "logs: |\n  def transform(batch):\n      pass\n")
	*kubeletEndpoint = "https://fd00:10::5:10250"

	cc, err := compileConfig(*cfg, transforms)
	if err != nil {
		t.Fatalf("compileConfig: %v", err)
	}
	for name, missing := range map[string]bool{
		"resourceAttributes": cc.attrs == nil,
		"logAttributes":      cc.logAttrs == nil,
		"logScrubbing":       cc.scrub == nil,
		"logMetrics":         cc.logMetrics == nil,
		"logs.rules":         cc.logRules == nil,
		"logs.sources":       len(cc.logSources) != 1,
		"metrics.pipelines":  cc.metricFilters == nil,
		"routing":            len(cc.routes) != len(cfg.Routing.Routes),
		"-transforms-file":   cc.transforms == nil,
	} {
		if missing {
			t.Errorf("%s was compiled and validated but not handed to the start", name)
		}
	}
	if want := "https://[fd00:10::5]:10250"; cc.kubeletBase != want {
		t.Errorf("kubeletBase = %q, want the normalised %q", cc.kubeletBase, want)
	}

	*kubeletEndpoint = ""
	empty, err := compileConfig(agentConfig{}, "")
	if err != nil {
		t.Fatalf("compileConfig(empty): %v", err)
	}
	if empty.scrub != nil || empty.logMetrics != nil || empty.logRules != nil || empty.logSources != nil ||
		empty.metricFilters != nil || empty.routes != nil || empty.transforms != nil || empty.kubeletBase != "" {
		t.Errorf("an absent section must come back nil (run() and the start functions test for it): %+v", *empty)
	}
}

// typedFlags makes flagWasSet report exactly these flags. flag.Set cannot be
// undone in flag.Visit's record, so really typing one would leak into later
// tests. TestCheckConfigExitStatus covers the real command line.
func typedFlags(t *testing.T, names ...string) {
	t.Helper()
	old := flagWasSet
	t.Cleanup(func() { flagWasSet = old })
	flagWasSet = func(name string) bool { return slices.Contains(names, name) }
}

func restoreFlagValues(t *testing.T) {
	t.Helper()
	timeout, limit, burst := *scrapeTimeout, *logsRateLimit, *logsRateBurst
	inFlight, recv := *ingestMaxInFlight, *ingestGRPCMaxRecv
	scrapeIv, logsMetricsIv := *scrapeInterval, *logsMetricsEvery
	cgroupIv, discoverIv, root := *cgroupStatsIv, *cgroupDiscoverIv, *cgroupRoot
	spanIv, graphIv := *spanMetricsIv, *serviceGraphIv
	t.Cleanup(func() {
		*scrapeTimeout, *logsRateLimit, *logsRateBurst = timeout, limit, burst
		*ingestMaxInFlight, *ingestGRPCMaxRecv = inFlight, recv
		*scrapeInterval, *logsMetricsEvery = scrapeIv, logsMetricsIv
		*cgroupStatsIv, *cgroupDiscoverIv, *cgroupRoot = cgroupIv, discoverIv, root
		*spanMetricsIv, *serviceGraphIv = spanIv, graphIv
	})
}

func TestValidateConfigRefusesUnknownFlagChoices(t *testing.T) {
	mode, unknown, on, grpcAddr, httpAddr := *ingestMetrics, *logsUnknownFiles, *ingestOn, *ingestGRPC, *ingestHTTP
	t.Cleanup(func() {
		*ingestMetrics, *logsUnknownFiles, *ingestOn, *ingestGRPC, *ingestHTTP = mode, unknown, on, grpcAddr, httpAddr
	})
	for _, tc := range []struct {
		name  string
		apply func()
		want  string
	}{
		{"unknown ingest metrics mode", func() { *ingestMetrics = "per-point" }, `invalid -ingest-metrics-mode "per-point"`},
		{"unknown unknown-files mode", func() { *logsUnknownFiles = "middle" }, `invalid -logs-unknown-files "middle"`},
		{"ingest with no listener", func() { *ingestOn, *ingestGRPC, *ingestHTTP = true, "", "" }, "both -ingest-grpc-endpoint and -ingest-http-endpoint are empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*ingestMetrics, *logsUnknownFiles, *ingestOn, *ingestGRPC, *ingestHTTP = mode, unknown, on, grpcAddr, httpAddr
			if err := validateConfig(agentConfig{}, ""); err != nil {
				t.Fatalf("the stock flags must validate: %v", err)
			}
			tc.apply()
			err := validateConfig(agentConfig{}, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

// A typed value that can only be a mistake is refused, not normalised, and the
// message names the flag, the value and a usable one.
func TestValidateConfigRefusesTypedFlagNonsense(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flag  string
		apply func()
		want  []string
	}{
		{
			"zero scrape timeout", "scrape-timeout",
			func() { *scrapeTimeout = 0 },
			[]string{"-scrape-timeout=0s", "positive duration"},
		},
		{
			"negative scrape timeout", "scrape-timeout",
			func() { *scrapeTimeout = -time.Second },
			[]string{"-scrape-timeout=-1s", "positive duration"},
		},
		{
			// It can never hold the one token a line costs, so pause mode reads nothing.
			"burst below one whole token", "logs-rate-burst",
			func() { *logsRateLimit, *logsRateBurst = 100, 0.5 },
			[]string{"-logs-rate-burst=0.5", "burst of 1 or more"},
		},
		{
			"negative burst", "logs-rate-burst",
			func() { *logsRateLimit, *logsRateBurst = 100, -1 },
			[]string{"-logs-rate-burst=-1", "burst of 1 or more"},
		},
		{
			// -otlp-max-send-bytes uses negative for "disabled", so a negative here would
			// read as unbounded while the built-in 32 applies.
			"negative ingest in-flight bound", "ingest-max-in-flight",
			func() { *ingestMaxInFlight = -1 },
			[]string{"-ingest-max-in-flight=-1", "0 for the default", "-otlp-max-send-bytes"},
		},
		{
			// As above: the 4 MiB default would apply while the cap looks disabled.
			"negative ingest recv cap", "ingest-grpc-max-recv-bytes",
			func() { *ingestGRPCMaxRecv = -1 },
			[]string{"-ingest-grpc-max-recv-bytes=-1", "0 for the default"},
		},
		{
			// 0 is not "off": the scrape loop never runs, but the cgroup sampler exports on
			// its own 30s window.
			"zero scrape interval", "scrape-interval",
			func() { *scrapeInterval = 0 },
			[]string{"-scrape-interval=0s", "positive duration", "-metrics=false"},
		},
		{
			"negative scrape interval", "scrape-interval",
			func() { *scrapeInterval = -time.Second },
			[]string{"-scrape-interval=-1s", "positive duration"},
		},
		{
			// Observed for every line but not exported until shutdown.
			"zero log-metrics interval", "logs-metrics-interval",
			func() { *logsMetricsEvery = 0 },
			[]string{"-logs-metrics-interval=0s", "positive duration", "logMetrics section"},
		},
		{
			"negative log-metrics interval", "logs-metrics-interval",
			func() { *logsMetricsEvery = -time.Second },
			[]string{"-logs-metrics-interval=-1s", "positive duration"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreFlagValues(t)
			typedFlags(t, tc.flag)
			tc.apply()
			err := validateConfig(agentConfig{}, "")
			if err == nil {
				t.Fatalf("accepted a typed -%s value the process cannot honour", tc.flag)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not name %q", err, want)
				}
			}
		})
	}
}

// Pins the full text of every typed-value refusal and which one wins: each step
// violates its own rule and every later one.
func TestTypedFlagRefusalsKeepTheirTextAndOrder(t *testing.T) {
	cases := []struct {
		flag  string
		apply func()
		want  string
	}{
		{"scrape-timeout", func() { *scrapeTimeout = 0 }, `-scrape-timeout=0s does not mean 'no timeout': the value IS each request's context budget, so a non-positive one expires before the request goes out and every target plus both kubelet scrapes fail with 'context deadline exceeded'. Pass a positive duration (the default is 15s); this flag has no spelling for 'unbounded'`},
		{"logs-rate-burst", func() { *logsRateBurst = -2e6 }, `-logs-rate-burst=-2e+06 is a bucket that can never admit a line: a line spends one WHOLE token and the bucket never holds more than the burst, so pause mode stops reading every log file on this node forever (with -logs-rate-drop, every line is discarded instead). Pass a burst of 1 or more, or -logs-rate-burst=0 to derive it as 2x -logs-rate-limit`},
		{"cgroup-stats-interval", func() { *cgroupStatsIv = 0 }, `-cgroup-stats-interval=0s is not a sampling period: this flag has no spelling for 'as fast as possible' or for 'off' (-cgroup-stats=false is off). Pass a positive duration well below -scrape-interval, which is the window the distribution describes (the default is 1s)`},
		{"cgroup-stats-interval", func() { *cgroupStatsIv = time.Millisecond }, `-cgroup-stats-interval=1ms is below the 100ms floor: one sweep is three cgroup file reads per container, so this asks the node agent for 300000 reads a second per 100 containers and buys no burst resolution that survives a -1.5s export window. Pass 100ms or more (the default is 1s)`},
		{"cgroup-stats-discover-interval", func() { *cgroupDiscoverIv = -time.Second }, `-cgroup-stats-discover-interval=-1s is not a discovery cadence: this flag has no spelling for 'never re-scan' or for 'off' (-cgroup-stats=false is off), and discovery is the ONLY way a container enters the sampled set. Pass a positive duration (the default is 15s)`},
		{"cgroup-stats-discover-interval", func() { *cgroupDiscoverIv = time.Millisecond }, `-cgroup-stats-discover-interval=1ms is below the 1s floor: every pass walks the cgroup hierarchy AND asks the metadata service about each cgroup that has not resolved yet, which on a fresh node is one per pod (the sandbox cgroup, which never resolves) for the first few minutes. Pass 1s or more (the default is 15s)`},
		{"ingest-span-metrics-interval", func() { *spanMetricsIv = 0 }, `-ingest-span-metrics-interval=0s is not an export period: this flag has no spelling for 'as fast as possible' or for 'off' (-ingest-span-metrics=false is off). Pass a positive duration (the default is 1m)`},
		{"service-graph-interval", func() { *serviceGraphIv = 0 }, `-service-graph-interval=0s is not an export period: this flag has no spelling for 'as fast as possible' or for 'off' (-service-graph=false is off). Pass a positive duration (the default is 1m)`},
		{"scrape-interval", func() { *scrapeInterval = -1500 * time.Millisecond }, `-scrape-interval=-1.5s is not a scrape period: a non-positive one stops the whole scrape loop — every annotation-discovered target and all three kubelet scrapes — while -cgroup-stats keeps exporting on a 30s window of its own; this flag has no spelling for 'off' (-metrics=false -cadvisor=false -node-metrics=false -kubelet-summary=false is off). Pass a positive duration (the default is 30s)`},
		{"logs-metrics-interval", func() { *logsMetricsEvery = 0 }, `-logs-metrics-interval=0s is not an export period: a non-positive one still matches and observes every log line and never exports the result (only the final flush at shutdown sends); this flag has no spelling for 'off' (removing the logMetrics section is off). Pass a positive duration (the default is 30s)`},
		{"cgroup-stats-root", func() { *cgroupRoot = "sys/\"fs\"" }, `-cgroup-stats-root="sys/\"fs\"" must be an absolute path (empty autodetects /sys/fs/cgroup): a relative one resolves against the container's working directory and would find no cgroups while reporting no error`},
		{"ingest-max-in-flight", func() { *ingestMaxInFlight = -1 }, `-ingest-max-in-flight=-1 is not 'unbounded': a negative value is normalised to the built-in default (32), so the concurrency bound runs at the default while the flag reads as unbounded. Pass a positive bound, or 0 for the default; this flag has no spelling for 'no bound' — it is what keeps an unauthenticated listener from being an OOM the process cannot defend against (the neighbouring -otlp-max-send-bytes is the flag where a negative disables)`},
		{"ingest-grpc-max-recv-bytes", func() { *ingestGRPCMaxRecv = -1 }, `-ingest-grpc-max-recv-bytes=-1 is not 'no cap': a negative value is normalised to gRPC's own default (4 MiB), and every larger push is then refused with ResourceExhausted while the cap looks disabled. Pass a positive byte count, or 0 for the default; unlike -otlp-max-send-bytes, this flag has no spelling for 'unbounded'`},
	}
	mode := *ingestMetrics
	t.Cleanup(func() { *ingestMetrics = mode })
	*ingestMetrics = "per-point"
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%d %s", i, tc.flag), func(t *testing.T) {
			restoreFlagValues(t)
			var typed []string
			// Backwards, so that this step's value wins where two rules share a flag.
			for _, later := range slices.Backward(cases[i:]) {
				later.apply()
				typed = append(typed, later.flag)
			}
			typedFlags(t, typed...)
			if err := validateConfig(agentConfig{}, ""); err == nil || err.Error() != tc.want {
				t.Errorf("got  %v\nwant %s", err, tc.want)
			}
		})
	}
	// The closed-set checks come after every typed-value refusal.
	typedFlags(t)
	want := `invalid -ingest-metrics-mode "per-point" (want resource, datapoint or auto)`
	if err := validateConfig(agentConfig{}, ""); err == nil || err.Error() != want {
		t.Errorf("got  %v\nwant %s", err, want)
	}
}

// Only typed values are refused; the constructors normalise the others.
func TestValidateConfigRefusesOnlyTypedValues(t *testing.T) {
	restoreFlagValues(t)
	typedFlags(t) // nothing typed
	*scrapeTimeout, *logsRateLimit, *logsRateBurst = 0, 100, 0.5
	*scrapeInterval, *logsMetricsEvery = 0, 0
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused a value no operator typed: %v", err)
	}
}

func TestValidateConfigAcceptsUsableTypedFlags(t *testing.T) {
	restoreFlagValues(t)
	typedFlags(t, "scrape-timeout", "logs-rate-limit", "logs-rate-burst", "scrape-interval", "logs-metrics-interval")

	*scrapeTimeout, *logsRateLimit, *logsRateBurst = 30*time.Second, 100, 200
	*scrapeInterval, *logsMetricsEvery = 15*time.Second, time.Minute
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused usable values: %v", err)
	}

	// 0 means "2x -logs-rate-limit", and the chart passes it.
	*logsRateBurst = 0
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused the derive sentinel the chart passes: %v", err)
	}

	// A derived bucket below one token is only warned about
	// (TestDerivedRateBurstWarns).
	*logsRateLimit = 0.2
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused a rate whose derived bucket the tailer floors: %v", err)
	}
	if got := warnText(agentConfig{}); !strings.Contains(got, "bucket of 0.4") {
		t.Fatalf("the derived bucket normalises silently: %q", got)
	}
}

// 0 means the built-in default, and the chart and manifests pass it.
func TestValidateConfigAcceptsTheIngestBoundDefaults(t *testing.T) {
	restoreFlagValues(t)
	typedFlags(t, "ingest-max-in-flight", "ingest-grpc-max-recv-bytes")

	for _, tc := range []struct{ inFlight, recv int }{
		{0, 0}, {64, 8 << 20}, {1, 1},
	} {
		*ingestMaxInFlight, *ingestGRPCMaxRecv = tc.inFlight, tc.recv
		if err := validateConfig(agentConfig{}, ""); err != nil {
			t.Fatalf("refused -ingest-max-in-flight=%d -ingest-grpc-max-recv-bytes=%d: %v", tc.inFlight, tc.recv, err)
		}
	}
}

const checkConfigArgsEnv = "KUBESCRAPE_TEST_CHECK_CONFIG_ARGS"

// CI and pre-rollout checks read the exit status. It needs a child process, which
// is also the only place flag.Parse sees a real command line.
func TestCheckConfigExitStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		wantErr bool
		want    string
	}{
		{"typed zero scrape timeout", []string{"-scrape-timeout=0"}, true, "-scrape-timeout=0s"},
		{"typed sub-token burst", []string{"-logs-rate-limit=100", "-logs-rate-burst=0.5"}, true, "-logs-rate-burst=0.5"},
		// Warned about only.
		{"derived sub-token bucket", []string{"-logs-rate-limit=0.2"}, false, "bucket of 0.4"},
		{"usable values", []string{"-scrape-timeout=30s", "-logs-rate-limit=100", "-logs-rate-burst=200"}, false, ""},
		{"nothing typed", nil, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argv := append([]string{"-check-config", "-node-name=test-node"}, tc.args...)
			cmd := exec.Command(os.Args[0], "-test.run=TestCheckConfigChild")
			cmd.Env = append(os.Environ(), checkConfigArgsEnv+"="+strings.Join(argv, " "))
			out, err := cmd.CombinedOutput()
			if tc.wantErr && err == nil {
				t.Fatalf("-check-config exited 0 on %v:\n%s", tc.args, out)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("-check-config exited non-zero on %v: %v\n%s", tc.args, err, out)
			}
			if tc.want != "" && !strings.Contains(string(out), tc.want) {
				t.Fatalf("-check-config output does not name %q:\n%s", tc.want, out)
			}
		})
	}
}

// TestCheckConfigChild is the child half of TestCheckConfigExitStatus. It runs
// the real run().
func TestCheckConfigChild(t *testing.T) {
	argv := os.Getenv(checkConfigArgsEnv)
	if argv == "" {
		t.Skip("child half of TestCheckConfigExitStatus")
	}
	os.Args = append([]string{"kubescrape-agent"}, strings.Fields(argv)...)
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

// The dry run must compile with the start's options, name prefix included. A
// nameless rule is refused whatever the prefix, which would otherwise become the
// metric's name.
func TestValidateConfigUsesTheSameOptionsAsAStart(t *testing.T) {
	nameless := agentConfig{LogMetrics: &metrics.DynamicConfig{Metrics: []metrics.Dynamic{{
		Name: "", Type: metrics.CounterType, Value: "1",
		MatchRegexp: []string{"__line__=ERROR"},
	}}}}
	named := agentConfig{LogMetrics: &metrics.DynamicConfig{Metrics: []metrics.Dynamic{{
		Name: "errors_total", Type: metrics.CounterType, Value: "1",
		MatchRegexp: []string{"__line__=ERROR"},
	}}}}

	old := *logsMetricsPrefix
	defer func() { *logsMetricsPrefix = old }()

	for _, prefix := range []string{"app_", ""} {
		*logsMetricsPrefix = prefix
		if err := validateConfig(nameless, ""); err == nil {
			t.Fatalf("prefix %q: accepted a nameless metric rule", prefix)
		}
		if err := validateConfig(named, ""); err != nil {
			t.Fatalf("prefix %q: rejected a config a real start accepts: %v", prefix, err)
		}
	}
}

// With all three signals overridden the default chain is never built, so an
// unusable -otlp-endpoint must not be refused.
func TestValidateConfigSkipsAnUnbuiltBase(t *testing.T) {
	old := *otlpEndpoint
	defer func() { *otlpEndpoint = old }()
	*otlpEndpoint = "" // no default destination

	full := &otlpexport.ExportConfig{
		Logs:    &otlpexport.ExportOverride{Endpoint: "https://loki:443", Protocol: "http"},
		Metrics: &otlpexport.ExportOverride{Endpoint: "https://mimir:443", Protocol: "http"},
		Traces:  &otlpexport.ExportOverride{Endpoint: "https://tempo:443", Protocol: "http"},
	}
	if err := validateConfig(agentConfig{Export: full}, ""); err != nil {
		t.Fatalf("rejected a fully-overridden export config a real start accepts: %v", err)
	}

	// One signal short, the default chain is built.
	partial := &otlpexport.ExportConfig{Logs: full.Logs, Metrics: full.Metrics}
	if err := validateConfig(agentConfig{Export: partial}, ""); err == nil {
		t.Fatal("accepted an endpoint-less base that the default chain would be built from")
	}
}

// The dry run must also check route destinations.
func TestValidateConfigChecksRouteDestinations(t *testing.T) {
	bad := agentConfig{Routing: &route.Config{Routes: []route.Route{{
		Name: "tenant-a", Namespaces: []string{"a-*"},
		Endpoint: "collector.example.com:4318", // no scheme
	}}}}
	oldProto, oldEP := *otlpProtocol, *otlpEndpoint
	defer func() { *otlpProtocol, *otlpEndpoint = oldProto, oldEP }()
	// A valid base, so only the route endpoint is under test.
	*otlpProtocol, *otlpEndpoint = "http", "https://collector.example.com:4318"

	if err := validateConfig(bad, ""); err == nil {
		t.Fatal("accepted a scheme-less route endpoint that otlpexport.New rejects at startup")
	}

	good := agentConfig{Routing: &route.Config{Routes: []route.Route{{
		Name: "tenant-a", Namespaces: []string{"a-*"},
		Endpoint: "https://collector.example.com:4318",
	}}}}
	if err := validateConfig(good, ""); err != nil {
		t.Fatalf("rejected a route a real start accepts: %v", err)
	}
}

// The ConfigMap is shared and only the tier reads tailSampling, so the script
// policy check must not be fatal elsewhere: the chart gives no workload a
// transforms file.
func TestScriptTailSamplingPolicyIsRefusedOnlyOnTheTier(t *testing.T) {
	cfg := agentConfig{TailSampling: &tailbuffer.Config{Config: tailsample.Config{
		Policies: []tailsample.PolicyConfig{{Name: "keep-interesting", Type: tailsample.TypeScript}},
	}}}
	if err := validateConfig(cfg, ""); err != nil {
		t.Fatalf("off the trace tier a script tail-sampling policy must not be fatal — the workload never reads the section: %v", err)
	}

	// On the tier, a policy with no decide(trace) can never be satisfied.
	withServiceGraph(t)
	token, listen := *serviceGraphToken, *serviceGraphListen
	defer func() { *serviceGraphToken, *serviceGraphListen = token, listen }()
	*serviceGraphToken, *serviceGraphListen = "/etc/kubescrape/sg/token", ":4319"
	err := validateConfig(cfg, "")
	if err == nil || !strings.Contains(err.Error(), "sample:") {
		t.Fatalf("on the tier the cross-check must still refuse the unsatisfiable policy, got %v", err)
	}
}
