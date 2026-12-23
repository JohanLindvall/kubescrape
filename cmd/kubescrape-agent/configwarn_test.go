// SPDX-License-Identifier: MIT

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/spanmetrics"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/agent/tracesample"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// withServiceGraph turns the trace tier on, where these compositions matter.
func withServiceGraph(t *testing.T) {
	t.Helper()
	old := *serviceGraphOn
	*serviceGraphOn = true
	t.Cleanup(func() { *serviceGraphOn = old })
}

func tailOnly() *tailbuffer.Config {
	return &tailbuffer.Config{Config: tailsample.Config{Policies: []tailsample.PolicyConfig{
		{Name: "all", Type: tailsample.TypeAlwaysSample},
	}}}
}

// warnText sets -positions-file and -kubelet-endpoint, as every manifest does,
// so their own warnings stay out of the "must be silent" assertions.
func warnText(cfg agentConfig) string {
	pos, endpoint := *positionsFile, *kubeletEndpoint
	*positionsFile = "/var/lib/kubescrape/positions.json"
	*kubeletEndpoint = "https://10.0.0.1:10250"
	defer func() { *positionsFile, *kubeletEndpoint = pos, endpoint }()
	return strings.Join(configWarnings(cfg), "\n")
}

// The head sampler's guard rails are per span, so below a whole-trace tail
// sampler they hand it fragments. keepErrors defaults to on, so the plainest
// config trips it and the warning must name the field.
func TestHeadSamplerGuardRailsBelowTailSamplingWarn(t *testing.T) {
	withServiceGraph(t)
	got := warnText(agentConfig{
		TailSampling:  tailOnly(),
		TraceSampling: &tracesample.Config{Probability: 0.1}, // keepErrors defaults true
	})
	if !strings.Contains(got, "keepErrors (defaulted on)") {
		t.Fatalf("the defaulted guard rail must be named: %q", got)
	}
	if !strings.Contains(got, "PER SPAN") || !strings.Contains(got, "statusCode") {
		t.Fatalf("the warning must say what is wrong and what to do instead: %q", got)
	}

	yes := true
	got = warnText(agentConfig{
		TailSampling:  tailOnly(),
		TraceSampling: &tracesample.Config{Probability: 0.1, KeepErrors: &yes, KeepSlowerThan: "2s"},
	})
	if !strings.Contains(got, "keepErrors and keepSlowerThan") {
		t.Fatalf("both explicit guard rails must be named: %q", got)
	}
}

// Probability nests with a tail probabilistic policy and maxSpansPerSecond is an
// overload valve, so neither may warn.
func TestSupportedHeadTailCombinationIsSilent(t *testing.T) {
	withServiceGraph(t)
	no := false
	if got := warnText(agentConfig{
		TailSampling: tailOnly(),
		TraceSampling: &tracesample.Config{
			Probability: 0.1, KeepErrors: &no, MaxSpansPerSecond: 5000,
		},
	}); got != "" {
		t.Fatalf("probability + maxSpansPerSecond below a tail sampler is supported and must be silent, got: %q", got)
	}
	// A cap-only section keeps every trace, so its guard rails have no effect and
	// naming keepErrors would mislead.
	if got := warnText(agentConfig{
		TailSampling:  tailOnly(),
		TraceSampling: &tracesample.Config{MaxSpansPerSecond: 5000}, // keepErrors UNSET
	}); got != "" {
		t.Fatalf("maxSpansPerSecond alone below a tail sampler drops no trace and must be silent, got: %q", got)
	}
}

// -check-config must report dimensions the aggregators will drop, although it
// never runs their constructors.
func TestDroppedTierDimensionsWarnFromADryRun(t *testing.T) {
	withServiceGraph(t)
	old := *spanMetrics
	*spanMetrics = true
	t.Cleanup(func() { *spanMetrics = old })

	got := warnText(agentConfig{
		ServiceGraph: &servicegraph.Config{Dimensions: []string{"http.route", "http.route", ""}},
		TraceMetrics: &spanmetrics.Config{Dimensions: []string{"span.name", "http.route", "http.route"}},
	})
	for _, want := range []string{
		`serviceGraph.dimensions[1] "http.route" is ignored: it repeats an earlier entry`,
		`serviceGraph.dimensions[2] "" is ignored: it is empty`,
		`traceMetrics.dimensions[0] "span.name" is ignored`,
		`traceMetrics.dimensions[2] "http.route" is ignored: it repeats an earlier entry`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the dry run does not say %q:\n%s", want, got)
		}
	}

	// With -ingest-span-metrics off the generator is never built, so its list is not
	// judged.
	*spanMetrics = false
	if got := warnText(agentConfig{TraceMetrics: &spanmetrics.Config{Dimensions: []string{""}}}); strings.Contains(got, "traceMetrics.dimensions") {
		t.Errorf("a traceMetrics list nothing will read was judged: %q", got)
	}
	if got := warnText(agentConfig{ServiceGraph: &servicegraph.Config{Dimensions: []string{"http.route"}}}); got != "" {
		t.Errorf("a clean serviceGraph dimension list warned: %q", got)
	}
}

func TestEitherSamplerAloneIsSilent(t *testing.T) {
	withServiceGraph(t)
	if got := warnText(agentConfig{TailSampling: tailOnly()}); got != "" {
		t.Fatalf("tailSampling alone warned: %q", got)
	}
	if got := warnText(agentConfig{TraceSampling: &tracesample.Config{Probability: 0.1}}); got != "" {
		t.Fatalf("traceSampling alone warned: %q", got)
	}
}

// A bucket derived from a sub-0.5 -logs-rate-limit is raised to 1, since the
// operator did not type it; typed nonsense is refused instead
// (TestValidateConfigRefusesTypedFlagNonsense).
func TestDerivedRateBurstWarns(t *testing.T) {
	defer func(limit, burst float64) {
		*logsRateLimit, *logsRateBurst = limit, burst
	}(*logsRateLimit, *logsRateBurst)

	*logsRateLimit, *logsRateBurst = 0.2, 0
	got := warnText(agentConfig{})
	for _, want := range []string{"-logs-rate-limit=0.2", "bucket of 0.4", "raises the bucket to 1"} {
		if !strings.Contains(got, want) {
			t.Fatalf("warning %q does not name %s", got, want)
		}
	}

	// Silent: limiting off, a derived bucket that already holds a token, and a
	// bucket the operator chose.
	for _, tc := range []struct {
		name         string
		limit, burst float64
	}{
		{"rate limiting off", 0, 0},
		{"usable derived bucket", 100, 0},
		{"explicit bucket", 0.2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*logsRateLimit, *logsRateBurst = tc.limit, tc.burst
			if got := warnText(agentConfig{}); got != "" {
				t.Fatalf("warned: %q", got)
			}
		})
	}
}

// Off the tier both sections are ignored, so the composition does not matter.
func TestNoCompositionWarningOffTheTraceTier(t *testing.T) {
	old := *serviceGraphOn
	*serviceGraphOn = false
	t.Cleanup(func() { *serviceGraphOn = old })
	got := warnText(agentConfig{
		TailSampling:  tailOnly(),
		TraceSampling: &tracesample.Config{Probability: 0.1},
	})
	if strings.Contains(got, "PER SPAN") {
		t.Fatalf("a DaemonSet agent warned about composing two samplers it never runs: %q", got)
	}
	if got := tierOnlySections(agentConfig{TailSampling: tailOnly(), TraceSampling: &tracesample.Config{Probability: 0.1}}); strings.Join(got, ",") != "traceSampling,tailSampling" {
		t.Errorf("tierOnlySections = %v, want both samplers reported inert", got)
	}
}

// Tier-only sections are reported once at Info, not as warnings: all workloads
// mount one ConfigMap, so their presence is correct. The flag is on this
// workload's own command line, so it warns.
func TestTierOnlySectionsAreReportedIgnoredOffTheTier(t *testing.T) {
	restoreSummaryFlags(t)
	old, oldSM := *serviceGraphOn, *spanMetrics
	*serviceGraphOn, *spanMetrics = false, true
	t.Cleanup(func() { *serviceGraphOn, *spanMetrics = old, oldSM })

	cfg := agentConfig{
		ServiceGraph:       &servicegraph.Config{},
		ServiceGraphShards: &servicegraph.ReshardConfig{},
		TailSampling:       tailOnly(),
		TraceSampling:      &tracesample.Config{Probability: 0.1},
		TraceMetrics:       &spanmetrics.Config{},
	}
	got := warnText(cfg)
	if !strings.Contains(got, "-ingest-span-metrics ignored") {
		t.Errorf("the tier-only FLAG must still warn, got:\n%s", got)
	}
	for _, section := range []string{"serviceGraph", "serviceGraphShards", "traceSampling", "tailSampling", "traceMetrics"} {
		if strings.Contains(got, section+" configured but ignored") {
			t.Errorf("section %s in the shared ConfigMap is reported as a WARNING on every node:\n%s", section, got)
		}
	}
	line := summaryLines(t, cfg)["tier-only config sections present; only the trace tier (-service-graph) reads them, so they are inert on this workload"]
	if line == nil {
		t.Fatal("the config summary does not report the inert tier-only sections")
	}
	if want := "serviceGraph,serviceGraphShards,traceSampling,tailSampling,traceMetrics"; line["sections"] != want {
		t.Errorf("sections = %q, want %q", line["sections"], want)
	}
}

func TestTierOnlySectionsAreSilentOnTheTier(t *testing.T) {
	withServiceGraph(t)
	oldSM := *spanMetrics
	*spanMetrics = true
	t.Cleanup(func() { *spanMetrics = oldSM })

	cfg := agentConfig{ServiceGraph: &servicegraph.Config{}, ServiceGraphShards: &servicegraph.ReshardConfig{},
		TraceMetrics: &spanmetrics.Config{}}
	got := warnText(cfg)
	if strings.Contains(got, "configured but ignored") || strings.Contains(got, "-ingest-span-metrics ignored") ||
		strings.Contains(got, "configured but inert") {
		t.Fatalf("the tier reported its own sections ignored: %q", got)
	}
	if inert := tierOnlySections(cfg); len(inert) != 0 {
		t.Fatalf("the tier reported its own sections inert: %v", inert)
	}
}

// Only the span-metrics generator reads traceMetrics, so without
// -ingest-span-metrics the section does nothing even on the tier.
func TestTraceMetricsOnATierWithoutSpanMetricsWarns(t *testing.T) {
	withServiceGraph(t)
	oldSM := *spanMetrics
	*spanMetrics = false
	t.Cleanup(func() { *spanMetrics = oldSM })

	got := warnText(agentConfig{TraceMetrics: &spanmetrics.Config{}})
	for _, want := range []string{"traceMetrics configured but inert", "-ingest-span-metrics"} {
		if !strings.Contains(got, want) {
			t.Fatalf("warning %q does not name %q", got, want)
		}
	}
	if got := warnText(agentConfig{}); strings.Contains(got, "traceMetrics") {
		t.Fatalf("warned about a traceMetrics section that is not configured: %q", got)
	}
}

// A new config section must be classified as tier-only or not, or the report
// would omit it.
func TestEveryConfigSectionIsClassified(t *testing.T) {
	everywhere := map[string]bool{
		"resourceAttributes": true, "logs": true, "logAttributes": true, "logMetrics": true,
		"metrics": true, "routing": true, "logScrubbing": true, "export": true,
	}
	tier := map[string]bool{}
	for _, sec := range tierOnly {
		tier[sec.name] = true
	}
	var sections []string
	for _, name := range sectionNames() {
		if name == "" {
			continue
		}
		sections = append(sections, name)
		switch {
		case tier[name] && everywhere[name]:
			t.Errorf("section %q is classified both ways", name)
		case !tier[name] && !everywhere[name]:
			t.Errorf("section %q is not classified: add it to tierOnly (configwarn.go) if only the trace tier reads it, or to this test's list if every workload may", name)
		}
	}
	for name := range tier {
		if !slices.Contains(sections, name) {
			t.Errorf("tierOnly names %q, which is not an agentConfig section", name)
		}
	}
	// Each tier-only entry's predicate must recognise its own section, or the report
	// silently skips it.
	old := *serviceGraphOn
	*serviceGraphOn = false
	t.Cleanup(func() { *serviceGraphOn = old })
	all := agentConfig{
		ServiceGraph:       &servicegraph.Config{},
		ServiceGraphShards: &servicegraph.ReshardConfig{},
		TailSampling:       tailOnly(),
		TraceSampling:      &tracesample.Config{Probability: 0.1},
		TraceMetrics:       &spanmetrics.Config{},
	}
	if got := tierOnlySections(all); len(got) != len(tierOnly) {
		t.Errorf("tierOnlySections(all tier-only sections) = %v, want all %d of them", got, len(tierOnly))
	}
}

// withPeerIP sets the peer-IP fallback and the self-metadata flags its veto
// depends on.
func withPeerIP(t *testing.T, peerIP, selfAttrs bool, refresh time.Duration) {
	t.Helper()
	oldP, oldS, oldR := *ingestPeerIP, *selfAttrsOn, *selfAttrsRefresh
	*ingestPeerIP, *selfAttrsOn, *selfAttrsRefresh = peerIP, selfAttrs, refresh
	t.Cleanup(func() { *ingestPeerIP, *selfAttrsOn, *selfAttrsRefresh = oldP, oldS, oldR })
}

// The veto on a peer IP resolving to the tier's own workload needs the pod that
// -self-attributes resolves. Without it, a rewritten source address labels
// application spans with a kubescrape pod and peer_ip_rejected stays flat.
func TestPeerIPFallbackWithoutSelfAttributesWarns(t *testing.T) {
	withServiceGraph(t)

	for _, tc := range []struct {
		name      string
		selfAttrs bool
		refresh   time.Duration
		wantFlag  string
	}{
		{"self-attributes off", false, time.Minute, "-self-attributes=false"},
		{"refresh disables the lookup", true, 0, "-self-attributes-refresh=0s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withPeerIP(t, true, tc.selfAttrs, tc.refresh)
			got := warnText(agentConfig{})
			if !strings.Contains(got, "-ingest-peer-ip-fallback") || !strings.Contains(got, tc.wantFlag) {
				t.Fatalf("warning must name both flags, got: %q", got)
			}
			if !strings.Contains(got, "peer_ip_rejected") {
				t.Fatalf("warning must name the counter that stays flat, got: %q", got)
			}
		})
	}
}

// Silent: the veto works, the fallback is off, or this is a DaemonSet agent,
// whose ingest hop comes from its own node.
func TestPeerIPFallbackWarningIsScoped(t *testing.T) {
	withServiceGraph(t)
	withPeerIP(t, true, true, time.Minute)
	if got := warnText(agentConfig{}); got != "" {
		t.Fatalf("a working veto warned: %q", got)
	}
	withPeerIP(t, false, false, 0)
	if got := warnText(agentConfig{}); got != "" {
		t.Fatalf("no peer-IP fallback, nothing to warn about: %q", got)
	}

	old := *serviceGraphOn
	*serviceGraphOn = false
	t.Cleanup(func() { *serviceGraphOn = old })
	withPeerIP(t, true, false, 0)
	if got := warnText(agentConfig{}); got != "" {
		t.Fatalf("a DaemonSet agent warned about the tier's veto: %q", got)
	}
}

// Probability 0 is indistinguishable from unset, so it reads as "ship nothing"
// but keeps everything.
func TestInertTraceSamplingSectionWarns(t *testing.T) {
	withServiceGraph(t)

	got := warnText(agentConfig{TraceSampling: &tracesample.Config{Probability: 0}})
	if !strings.Contains(got, "samples nothing") || !strings.Contains(got, "keeps EVERY trace") {
		t.Fatalf("an inert traceSampling section was not named: %q", got)
	}
	// Without an example the operator tries 0.0 and then 50.
	if !strings.Contains(got, "BETWEEN 0 and 1") {
		t.Fatalf("the warning does not say what to write instead: %q", got)
	}

	// Guard rails only rescue spans a probability decision dropped, so they do not
	// make the section live.
	no := false
	if got := warnText(agentConfig{TraceSampling: &tracesample.Config{KeepErrors: &no, KeepSlowerThan: "2s"}}); !strings.Contains(got, "samples nothing") {
		t.Fatalf("a section of nothing but guard rails is still inert: %q", got)
	}

	// Silent: a rate cap is sampling, probability 1 is an explicit keep-everything,
	// and off the tier the section is reported inert elsewhere.
	for _, tc := range []struct {
		name string
		cfg  agentConfig
		tier bool
	}{
		{"rate cap alone", agentConfig{TraceSampling: &tracesample.Config{MaxSpansPerSecond: 5000}}, true},
		{"a real fraction", agentConfig{TraceSampling: &tracesample.Config{Probability: 0.1}}, true},
		{"an explicit keep-everything", agentConfig{TraceSampling: &tracesample.Config{Probability: 1}}, true},
		{"no section at all", agentConfig{}, true},
		{"inert, off the tier", agentConfig{TraceSampling: &tracesample.Config{}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := *serviceGraphOn
			*serviceGraphOn = tc.tier
			t.Cleanup(func() { *serviceGraphOn = old })
			if got := warnText(tc.cfg); got != "" {
				t.Fatalf("warned: %q", got)
			}
		})
	}
}

func attrRules(key, attr string, tgt logattrs.Target) agentConfig {
	return agentConfig{LogAttributes: &logattrs.Config{
		Rules: []logattrs.Rule{{Key: key, Attribute: attr, Target: tgt}},
	}}
}

// The router reads route.ScriptMarker off a resource, but the transform prune
// reads transform.DropMarker off the log record, so one target gate cannot serve
// both.
func TestLogAttributesPlumbingWarningFollowsWhereTheMarkerIsHonoured(t *testing.T) {
	// The default target is the record, where the prune deletes every match.
	got := warnText(attrRules("dbg", transform.DropMarker, ""))
	if !strings.Contains(got, transform.DropMarker) || !strings.Contains(got, "DELETES") {
		t.Fatalf("a default-target lift into the drop marker must warn that records are deleted: %q", got)
	}
	if !strings.Contains(got, "kubescrape_transform_dropped_total") {
		t.Fatalf("the warning must name the counter the loss is charged to: %q", got)
	}
	if same := warnText(attrRules("dbg", transform.DropMarker, logattrs.TargetLog)); same != got {
		t.Fatalf("an explicit `target: log` must warn exactly as the default does:\n%q\n%q", same, got)
	}

	// The prune never looks at a resource, so the warning must not claim deletion.
	res := warnText(attrRules("dbg", transform.DropMarker, logattrs.TargetResource))
	if strings.Contains(res, "DELETES") {
		t.Fatalf("no prune reads the drop marker off a resource; the warning must not assert it: %q", res)
	}
	if !strings.Contains(res, "inert") {
		t.Fatalf("a reserved marker where nothing reads it should still be named, as inert: %q", res)
	}

	// The route marker is the reverse: honoured on the resource only.
	rt := warnText(attrRules("tenant", route.ScriptMarker, logattrs.TargetResource))
	if !strings.Contains(rt, "route marker") || !strings.Contains(rt, "tenant headers") {
		t.Fatalf("a resource lift into the route marker must warn about the destination it chooses: %q", rt)
	}
	if lg := warnText(attrRules("tenant", route.ScriptMarker, logattrs.TargetLog)); strings.Contains(lg, "route marker") {
		t.Fatalf("the router never reads its marker off a record; that warning must not claim routing: %q", lg)
	}

	for _, tgt := range []logattrs.Target{"", logattrs.TargetLog, logattrs.TargetScope, logattrs.TargetResource} {
		if q := warnText(attrRules("level", "log.level", tgt)); strings.Contains(q, "log.level") {
			t.Fatalf("target %q: an ordinary lift must not warn: %q", tgt, q)
		}
	}
}

// Routing and series identity key on the resource, so the same key on a record
// forges nothing.
func TestLogAttributesIdentityWarningStaysResourceScoped(t *testing.T) {
	got := warnText(attrRules("ns", "k8s.namespace.name", logattrs.TargetResource))
	if !strings.Contains(got, "RESOLVED-IDENTITY") {
		t.Fatalf("a resource lift into a resolved-identity attribute must warn: %q", got)
	}
	if lg := warnText(attrRules("ns", "k8s.namespace.name", logattrs.TargetLog)); strings.Contains(lg, "RESOLVED-IDENTITY") {
		t.Fatalf("a record-target lift of an identity key forges nothing and must not warn: %q", lg)
	}
}

// startLogs wires the parse: hook only when a transforms program defines one;
// otherwise a parseScript source ships every line unparsed. Uses compileConfig,
// so the report reads the program a start would compile.
func TestParseScriptSourceWithoutAParseHookWarns(t *testing.T) {
	oldLogs := *logsOn
	*logsOn = true
	t.Cleanup(func() { *logsOn = oldLogs })

	cfg := agentConfig{Logs: &tailer.SourcesConfig{Sources: []tailer.Source{
		{Name: "app", Include: []string{"/var/log/app/*.log"}},
		{Name: "build", Include: []string{"/var/log/build/*.log"}, ParseScript: true},
	}}}
	dir := t.TempDir()
	write := func(name, body string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	noParse := write("no-parse.yaml", "ingest: |\n  def admit(resource):\n      return True\n")
	withParse := write("parse.yaml", "parse: |\n  def parse(line):\n      return None\n")

	warnings := func(t *testing.T, transformsFile string) string {
		t.Helper()
		cc, err := compileConfig(cfg, transformsFile)
		if err != nil {
			t.Fatalf("compileConfig(%q): %v", transformsFile, err)
		}
		return strings.Join(parseScriptWarnings(cfg, cc.transforms.HasParse()), "\n")
	}
	for _, tc := range []struct{ name, file string }{
		{"no -transforms-file", ""},
		{"a transforms file with no parse: section", noParse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := warnings(t, tc.file)
			for _, want := range []string{`logs.sources[1] ("build")`, "parseScript", "no parse: hook", "unparsed"} {
				if !strings.Contains(got, want) {
					t.Fatalf("warning %q does not name %q", got, want)
				}
			}
			if strings.Contains(got, `"app"`) {
				t.Fatalf("a source that did not opt in was reported: %q", got)
			}
		})
	}
	// Silent where the hook exists, and where nothing tails the sources.
	if got := warnings(t, withParse); got != "" {
		t.Fatalf("a loaded parse: hook still warned: %q", got)
	}
	*logsOn = false
	if got := warnings(t, ""); got != "" {
		t.Fatalf("a -logs=false workload warned about sources it never reads: %q", got)
	}
}

// Without a positions file journald resumes at the journal tail, so a
// journald-only agent must be warned too.
func TestPositionsWarningCoversJournald(t *testing.T) {
	logs, journald, pos := *logsOn, *journaldOn, *positionsFile
	t.Cleanup(func() { *logsOn, *journaldOn, *positionsFile = logs, journald, pos })

	*logsOn, *journaldOn, *positionsFile = false, true, ""
	got := strings.Join(configWarnings(agentConfig{}), "\n")
	if !strings.Contains(got, "-positions-file") || !strings.Contains(got, "journal") {
		t.Fatalf("a journald-only agent with no positions file was not told it starts at the tail: %q", got)
	}

	*logsOn, *journaldOn = true, false
	if got := strings.Join(configWarnings(agentConfig{}), "\n"); !strings.Contains(got, "-positions-file") {
		t.Fatalf("a tailing agent with no positions file was not warned: %q", got)
	}

	// Neither pipeline runs, or the file is configured.
	*logsOn, *journaldOn = false, false
	if got := strings.Join(configWarnings(agentConfig{}), "\n"); strings.Contains(got, "-positions-file") {
		t.Fatalf("warned about persistence with nothing that persists offsets: %q", got)
	}
	*logsOn, *journaldOn, *positionsFile = true, true, "/var/lib/kubescrape/positions.json"
	if got := strings.Join(configWarnings(agentConfig{}), "\n"); strings.Contains(got, "-positions-file") {
		t.Fatalf("warned about a positions file that IS configured: %q", got)
	}
}
