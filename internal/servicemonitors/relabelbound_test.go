// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// monitorWithRelabelings builds a ServiceMonitor whose single endpoint carries
// the given metricRelabelings.
func monitorWithRelabelings(t *testing.T, rules []any) *Monitor {
	t.Helper()
	m, err := Parse(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm", "namespace": "tenant"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port": "http", "metricRelabelings": rules,
			}},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func chainBytes(rules []CostedRule) int {
	n := 0
	for _, r := range rules {
		n += len(r.Regex)
		for _, l := range r.SourceLabels {
			n += len(l)
		}
	}
	return n
}

// A monitor is tenant-authored, and its chain is copied into every target it
// resolves to and walked per sample by every agent, so it is bounded at the parse
// door.
func TestOneEndpointsRelabelChainIsBounded(t *testing.T) {
	rules := make([]any, 0, 20000)
	for i := range 20000 {
		rules = append(rules, map[string]any{
			"action":       "drop",
			"sourceLabels": []any{"__name__"},
			"regex":        strconv.Itoa(i) + strings.Repeat("x", 40),
		})
	}
	m := monitorWithRelabelings(t, rules)
	got := m.Endpoints[0].MetricRelabelings
	t.Logf("20000 rules -> %d kept, %d bytes", len(got), chainBytes(got))
	if len(got) > maxRelabelRules {
		t.Errorf("kept %d rules, over the per-endpoint ceiling of %d", len(got), maxRelabelRules)
	}
	if n := chainBytes(got); n > maxRelabelChainBytes {
		t.Errorf("kept %d chain bytes, over the per-endpoint ceiling of %d", n, maxRelabelChainBytes)
	}
	// A prefix is kept: the rules written first are still applied.
	if len(got) == 0 {
		t.Fatal("the whole chain was refused; the bound keeps the prefix")
	}
	if got[0].Regex != "0"+strings.Repeat("x", 40) {
		t.Errorf("the kept prefix is not the head of the chain: first regex = %q", got[0].Regex)
	}
	// The refusal must be reported: in the data the undropped series simply
	// arrive.
	if ig := m.Endpoints[0].Ignored; !slices.Contains(ig, relabelCappedIgnored) {
		t.Errorf("the refusal is not reported: Ignored = %v", ig)
	}
}

// The byte ceiling, which a rule count cannot express: few rules, huge regexes.
func TestFewHugeRelabelRulesAreBoundedToo(t *testing.T) {
	var rules []any
	for i := range 8 {
		rules = append(rules, map[string]any{
			"action":       "keep",
			"sourceLabels": []any{"__name__"},
			// Under the per-rule budget, so only the chain budget can stop them.
			"regex": strconv.Itoa(i) + strings.Repeat("y", maxRelabelRuleBytes-16),
		})
	}
	m := monitorWithRelabelings(t, rules)
	got := m.Endpoints[0].MetricRelabelings
	if n := chainBytes(got); n > maxRelabelChainBytes {
		t.Errorf("8 near-maximal rules kept %d bytes, over the ceiling of %d", n, maxRelabelChainBytes)
	}
	if !slices.Contains(m.Endpoints[0].Ignored, relabelCappedIgnored) {
		t.Errorf("the refusal is not reported: Ignored = %v", m.Endpoints[0].Ignored)
	}
}

// A rule bigger than the whole chain budget refuses the endpoint. Skipping only
// the rule would fail open: a rule this large is typically a `keep` allowlist, and
// without it every excluded series is exported.
func TestAnOversizedRelabelRuleRefusesTheEndpoint(t *testing.T) {
	m := monitorWithRelabelings(t, []any{
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "first"},
		map[string]any{"action": "keep", "sourceLabels": []any{"__name__"},
			"regex": strings.Repeat("z", maxRelabelRuleBytes+1)},
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "last"},
	})
	ep := m.Endpoints[0]
	if ep.Refused == "" || !strings.Contains(ep.Refused, "metricRelabelings") {
		t.Fatalf("Refused = %q: the endpoint was not refused for its oversized rule", ep.Refused)
	}
	// The port must go too, or a caller that does not read Refused scrapes the
	// default path with a chain the CR does not describe.
	if ep.Port != "" || ep.TargetPort != nil {
		t.Errorf("a refused endpoint still names a port: %q/%v", ep.Port, ep.TargetPort)
	}
	if ep.MetricRelabelings != nil {
		t.Errorf("a refused endpoint still carries %d rules; they filter nothing and are retained for the life of the CR",
			len(ep.MetricRelabelings))
	}
	// Reported once: each entry moves kubescrape_monitor_fields_ignored_total.
	n := 0
	for _, ig := range ep.Ignored {
		if ig == relabelOversizeIgnored {
			n++
		}
	}
	if n != 1 {
		t.Errorf("the oversized rule is reported %d times in %v, want once", n, ep.Ignored)
	}
}

// The per-rule ceiling equals the chain budget so that a large metric allowlist
// in a single keep rule comes through untouched.
func TestALargeSingleKeepAllowlistIsApplied(t *testing.T) {
	names := make([]string, 0, 170)
	for i := range 170 {
		names = append(names, "kube_pod_status_phase_long_"+strconv.Itoa(i))
	}
	regex := strings.Join(names, "|")
	if len(regex) <= 4<<10 || len(regex) >= maxRelabelChainBytes {
		t.Fatalf("precondition: the allowlist is %d bytes; it must be over the old 4 KiB rule ceiling and inside the chain budget",
			len(regex))
	}
	m := monitorWithRelabelings(t, []any{
		map[string]any{"action": "keep", "sourceLabels": []any{"__name__"}, "regex": regex},
	})
	ep := m.Endpoints[0]
	if ep.Refused != "" {
		t.Fatalf("a legitimate %d-byte allowlist refused the endpoint: %q", len(regex), ep.Refused)
	}
	if len(ep.MetricRelabelings) != 1 || ep.MetricRelabelings[0].Regex != regex {
		t.Fatalf("the allowlist was not applied: %d rule(s)", len(ep.MetricRelabelings))
	}
	for _, ig := range ep.Ignored {
		if strings.HasPrefix(ig, "metricRelabelings") {
			t.Errorf("a legitimate allowlist reported %q", ig)
		}
	}
}

// An ordinary chain must report nothing, or an operator learns to ignore the
// report.
func TestAnOrdinaryRelabelChainIsUntouched(t *testing.T) {
	var rules []any
	for i := range 12 {
		rules = append(rules, map[string]any{
			"action":       "drop",
			"sourceLabels": []any{"__name__"},
			"regex":        "container_(network_tcp_usage_total|tasks_state|cpu_load_average_10s)_" + strconv.Itoa(i),
		})
	}
	rules = append(rules, map[string]any{
		"action":       "keep",
		"sourceLabels": []any{"__name__"},
		"regex":        strings.Repeat("kube_pod_status_phase|", 100) + "up",
	})
	m := monitorWithRelabelings(t, rules)
	if got := len(m.Endpoints[0].MetricRelabelings); got != len(rules) {
		t.Errorf("an ordinary chain of %d rules was cut to %d", len(rules), got)
	}
	for _, ig := range m.Endpoints[0].Ignored {
		if strings.HasPrefix(ig, "metricRelabelings") {
			t.Errorf("an ordinary chain reported %q", ig)
		}
	}
}

// A rule's position must not decide the verdict: the walk must keep measuring past
// an aggregate ceiling, or an oversized allowlist behind it is silently absent from
// targets that are still served. This is the count ceiling.
func TestAnOversizedRelabelRulePastTheCountCapStillRefusesTheEndpoint(t *testing.T) {
	var rules []any
	for i := range maxRelabelRules {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"},
			"regex": "small" + strconv.Itoa(i),
		})
	}
	rules = append(rules, map[string]any{
		"action": "keep", "sourceLabels": []any{"__name__"},
		"regex": strings.Repeat("z", maxRelabelRuleBytes+1),
	})
	assertOversizeRefusal(t, monitorWithRelabelings(t, rules))
}

func TestAnOversizedRelabelRulePastTheChainByteCapStillRefusesTheEndpoint(t *testing.T) {
	var rules []any
	// Nine ~1 KiB rules: the byte budget binds here, well inside the count ceiling.
	for i := range 9 {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"},
			"regex": strconv.Itoa(i) + strings.Repeat("y", 1<<10),
		})
	}
	if len(rules) >= maxRelabelRules {
		t.Fatalf("precondition: %d filler rules must stay under the count ceiling of %d", len(rules), maxRelabelRules)
	}
	rules = append(rules, map[string]any{
		"action": "keep", "sourceLabels": []any{"__name__"},
		"regex": strings.Repeat("z", maxRelabelRuleBytes+1),
	})
	assertOversizeRefusal(t, monitorWithRelabelings(t, rules))
}

// assertOversizeRefusal checks that the endpoint yields nothing and says why.
func assertOversizeRefusal(t *testing.T, m *Monitor) {
	t.Helper()
	ep := m.Endpoints[0]
	if ep.Refused == "" || !strings.Contains(ep.Refused, relabelRefusedField) {
		t.Fatalf("Refused = %q, rules kept = %d, Ignored = %v: the oversized rule escaped the per-rule ceiling, "+
			"so the endpoint is served with its allowlist silently missing",
			ep.Refused, len(ep.MetricRelabelings), ep.Ignored)
	}
	if ep.Port != "" || ep.TargetPort != nil {
		t.Errorf("a refused endpoint still names a port: %q/%v", ep.Port, ep.TargetPort)
	}
	if ep.MetricRelabelings != nil {
		t.Errorf("a refused endpoint still carries %d rules", len(ep.MetricRelabelings))
	}
	if !slices.Contains(ep.Ignored, relabelOversizeIgnored) {
		t.Errorf("the refusal is not reported as an oversize: Ignored = %v", ep.Ignored)
	}
}

// A capped chain is one report entry, not one per rule the ceiling refused.
func TestACappedChainReportsOnceHoweverLongTheTailIs(t *testing.T) {
	var rules []any
	for i := range maxRelabelRules + 500 {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"},
			"regex": "small" + strconv.Itoa(i),
		})
	}
	// Unsupported actions in the tail must stay silent: each would embed a distinct
	// tenant-chosen value.
	for i := range 20 {
		rules = append(rules, map[string]any{"action": "hashmod" + strconv.Itoa(i), "regex": "x"})
	}
	ep := monitorWithRelabelings(t, rules).Endpoints[0]
	if len(ep.MetricRelabelings) != maxRelabelRules {
		t.Errorf("kept %d rules, want the %d-rule prefix", len(ep.MetricRelabelings), maxRelabelRules)
	}
	if got := len(ep.Ignored); got != 1 || ep.Ignored[0] != relabelCappedIgnored {
		t.Errorf("Ignored = %v (%d entries), want exactly one %q", ep.Ignored, got, relabelCappedIgnored)
	}
}

// fillEchoBudget returns maxRelabelIgnored rules that each report a distinct
// echo, so the report's echo ceiling is full before whatever follows them.
func fillEchoBudget() []any {
	var rules []any
	for i := range maxRelabelIgnored {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__", "job"},
			"separator": "sep" + strconv.Itoa(i), "regex": "x",
		})
	}
	return rules
}

// The echo ceiling must not swallow the walk's verdicts, or a refused endpoint's
// report names only the ordinary unsupported rules.
func TestRefusalVerdictSurvivesAFullReport(t *testing.T) {
	rules := append(fillEchoBudget(), map[string]any{
		"action": "keep", "sourceLabels": []any{"__name__"},
		"regex": strings.Repeat("z", maxRelabelRuleBytes+1),
	})
	assertOversizeRefusal(t, monitorWithRelabelings(t, rules))
}

// For the aggregate cap the report entry is the only signal: the endpoint still
// yields targets.
func TestCappedVerdictSurvivesAFullReport(t *testing.T) {
	rules := fillEchoBudget()
	for i := range maxRelabelRules + 6 {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "small" + strconv.Itoa(i),
		})
	}
	ep := monitorWithRelabelings(t, rules).Endpoints[0]
	if len(ep.MetricRelabelings) != maxRelabelRules {
		t.Fatalf("kept %d rules, want the %d-rule prefix", len(ep.MetricRelabelings), maxRelabelRules)
	}
	if !slices.Contains(ep.Ignored, relabelCappedIgnored) {
		t.Errorf("the chain was capped and the report does not say so: %v", ep.Ignored)
	}
}

// Identical echoes are one entry, so repeated `labeldrop` rules cannot push a
// different unsupported action out of the report.
func TestIdenticalUnsupportedRulesAreReportedOnce(t *testing.T) {
	var rules []any
	for range 2 * maxRelabelIgnored {
		rules = append(rules, map[string]any{"action": "labeldrop", "regex": "tmp_.*"})
	}
	rules = append(rules, map[string]any{"action": "hashmod", "sourceLabels": []any{"pod"}, "regex": "x"})
	ep := monitorWithRelabelings(t, rules).Endpoints[0]
	want := []string{"metricRelabelings.action=labeldrop", "metricRelabelings.action=hashmod"}
	if !slices.Equal(ep.Ignored, want) {
		t.Errorf("Ignored = %v, want %v", ep.Ignored, want)
	}
}

// The agent fails the whole scrape on such a regex, and chains of monitors
// resolving to one URL are merged, so one tenant's typo would fail another
// monitor's target.
func TestUncompilableRelabelRegexRefusesTheEndpoint(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "ok_.*"},
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "("},
	}).Endpoints[0]
	if !strings.Contains(ep.Refused, relabelRefusedField) {
		t.Fatalf("Refused = %q: an uncompilable regex was admitted into the served chain (%d rules)",
			ep.Refused, len(ep.MetricRelabelings))
	}
	if ep.Port != "" || ep.MetricRelabelings != nil {
		t.Errorf("a refused endpoint still names a port or carries rules: %q, %d rules", ep.Port, len(ep.MetricRelabelings))
	}
	if !slices.Contains(ep.Ignored, relabelInvalidIgnored) {
		t.Errorf("the refusal is not reported as an invalid regex: %v", ep.Ignored)
	}
	// Refused alone says "metricRelabelings.regex", as for an oversize rule.
	if got := ep.RefusalReasons(); !slices.Equal(got, []string{relabelInvalidIgnored}) {
		t.Errorf("RefusalReasons = %v, want the invalid-regex verdict alone", got)
	}
}

// The door must compile the agent's anchored form (kubemeta.CompileRelabelRegex);
// checking the bare regex would refuse rules the agent applies.
func TestRelabelRegexIsValidatedInTheAgentsAnchoredForm(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "a)|(b"},
		map[string]any{"action": "keep", "sourceLabels": []any{"__name__"}}, // "" = Prometheus' (.*)
	}).Endpoints[0]
	if ep.Refused != "" || len(ep.MetricRelabelings) != 2 {
		t.Errorf("Refused = %q, %d rules: a regex the agent compiles was refused", ep.Refused, len(ep.MetricRelabelings))
	}
}

// Compiling rules past the ceilings, which are never applied, would make the
// parse cost the CR's size rather than the chain budget.
func TestUncompilableRegexPastTheChainCapDoesNotRefuse(t *testing.T) {
	var rules []any
	for i := range maxRelabelRules {
		rules = append(rules, map[string]any{
			"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "small" + strconv.Itoa(i),
		})
	}
	rules = append(rules, map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "("})
	ep := monitorWithRelabelings(t, rules).Endpoints[0]
	if ep.Refused != "" || len(ep.MetricRelabelings) != maxRelabelRules {
		t.Errorf("Refused = %q, %d rules: the capped prefix must be served", ep.Refused, len(ep.MetricRelabelings))
	}
}

// Prometheus runs the replace before the keep and kubescrape does not run it at
// all, so applying the keep would test a label that was never rewritten and could
// drop every series at up=1.
func TestKeepAfterUnsupportedReplaceRefusesTheEndpoint(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "replace", "sourceLabels": []any{"__name__"},
			"regex": "(.*)_total", "targetLabel": "base", "replacement": "$1"},
		map[string]any{"action": "keep", "sourceLabels": []any{"base"}, "regex": "http_requests"},
	}).Endpoints[0]
	if ep.Refused != relabelDependentField {
		t.Fatalf("Refused = %q, rules = %+v: a keep reading an unapplied replace's target was applied alone",
			ep.Refused, ep.MetricRelabelings)
	}
	if ep.Port != "" || ep.MetricRelabelings != nil {
		t.Errorf("a refused endpoint still names a port or carries rules: %q, %d rules", ep.Port, len(ep.MetricRelabelings))
	}
	if !slices.Contains(ep.Ignored, relabelDependentIgnored) || !slices.Contains(ep.Ignored, "metricRelabelings.action=replace") {
		t.Errorf("the refusal and its cause are not both reported: %v", ep.Ignored)
	}
	if got := ep.RefusalReasons(); !slices.Equal(got, []string{relabelDependentIgnored}) {
		t.Errorf("RefusalReasons = %v, want the dependency verdict alone", got)
	}
}

// Over-broad dependency tracking would refuse endpoints that do exactly what
// their CR says.
func TestRelabelDependencyIsTrackedPerLabel(t *testing.T) {
	cases := []struct {
		name      string
		mutate    map[string]any
		filterSrc []any
		dependent bool
	}{
		{"replace into another label, drop on __name__", map[string]any{"action": "replace", "targetLabel": "team"},
			[]any{"__name__"}, false},
		{"replace into __name__, drop on __name__", map[string]any{"action": "Replace", "targetLabel": "__name__"},
			[]any{"__name__"}, true},
		{"hashmod target read by the filter", map[string]any{"action": "hashmod", "targetLabel": "shard", "modulus": int64(4)},
			[]any{"shard"}, true},
		{"lowercase target among two sources", map[string]any{"action": "lowercase", "targetLabel": "env"},
			[]any{"__name__", "env"}, true},
		{"templated replace target", map[string]any{"action": "replace", "targetLabel": "${1}"},
			[]any{"__name__"}, true},
		{"labeldrop of an unrelated label", map[string]any{"action": "labeldrop", "regex": "tmp_.*"},
			[]any{"__name__"}, false},
		{"labeldrop of the filtered label", map[string]any{"action": "labeldrop", "regex": "tmp_.*"},
			[]any{"tmp_x"}, true},
		{"labelkeep that keeps the filtered label", map[string]any{"action": "LabelKeep", "regex": "__name__|job"},
			[]any{"job"}, false},
		{"labelkeep that removes the filtered label", map[string]any{"action": "labelkeep", "regex": "__name__|job"},
			[]any{"pod"}, true},
		{"labeldrop whose regex does not compile", map[string]any{"action": "labeldrop", "regex": "("},
			[]any{"__name__"}, true},
		{"labelmap writes names from the data", map[string]any{"action": "labelmap", "regex": "__meta_(.+)"},
			[]any{"__name__"}, true},
		{"a filter action kubescrape skips writes nothing", map[string]any{"action": "keepequal", "targetLabel": "job"},
			[]any{"job"}, false},
		{"a filter with no sourceLabels reads nothing", map[string]any{"action": "labelmap"}, nil, false},
		// No action at all is Prometheus' default, replace.
		{"action-less rule's target read by the filter", map[string]any{"sourceLabels": []any{"__name__"}, "targetLabel": "shard"},
			[]any{"shard"}, true},
		{"action-less rule into another label", map[string]any{"targetLabel": "team"},
			[]any{"__name__"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			filter := map[string]any{"action": "drop", "regex": "x"}
			if c.filterSrc != nil {
				filter["sourceLabels"] = c.filterSrc
			}
			ep := monitorWithRelabelings(t, []any{c.mutate, filter}).Endpoints[0]
			if got := ep.Refused == relabelDependentField; got != c.dependent {
				t.Errorf("refused as dependent = %v, want %v (Refused %q, %d rules, Ignored %v)",
					got, c.dependent, ep.Refused, len(ep.MetricRelabelings), ep.Ignored)
			}
			if !c.dependent && len(ep.MetricRelabelings) != 1 {
				t.Errorf("an independent filter was not applied: %d rules", len(ep.MetricRelabelings))
			}
		})
	}
}

// A mutating rule after the filter cannot have changed what the filter read.
func TestMutatingRuleAfterTheFilterIsNotADependency(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "keep", "sourceLabels": []any{"service"}, "regex": "api"},
		map[string]any{"action": "replace", "targetLabel": "service", "replacement": "renamed"},
	}).Endpoints[0]
	if ep.Refused != "" || len(ep.MetricRelabelings) != 1 {
		t.Errorf("Refused = %q, %d rules: a filter BEFORE the mutation depends on nothing", ep.Refused, len(ep.MetricRelabelings))
	}
}

// The report says "action=replace(default)" rather than echoing an empty value,
// which reads as a malformed rule.
func TestActionlessRuleIsTheDefaultReplace(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"sourceLabels": []any{"__name__"}, "targetLabel": "svc"},
		map[string]any{"action": "keep", "sourceLabels": []any{"svc"}, "regex": "api"},
	}).Endpoints[0]
	if ep.Refused != relabelDependentField {
		t.Fatalf("Refused = %q, %d rules: a keep reading an action-less replace's target was applied alone",
			ep.Refused, len(ep.MetricRelabelings))
	}
	if !slices.Contains(ep.Ignored, relabelDefaultActionIgnored) || slices.Contains(ep.Ignored, "metricRelabelings.action=") {
		t.Errorf("Ignored = %v, want the default replace named", ep.Ignored)
	}
}

// costlyRegex fits the per-rule byte ceiling, `__name__` source label included,
// but compiles to ~1.17M instructions, about 350 MB of allocation.
var costlyRegex = strings.Repeat("a{1000}", 1168)

// parseAlloc is how many bytes one Parse of rules allocates.
func parseAlloc(t *testing.T, rules []any) (*Monitor, uint64) {
	t.Helper()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	m := monitorWithRelabelings(t, rules)
	runtime.ReadMemStats(&after)
	return m, after.TotalAlloc - before.TotalAlloc
}

// An unapplied labeldrop's regex is compiled to learn which labels it removes, and
// the byte bound alone would admit gigabytes of programs. Over the cost budget it
// is not compiled and the dependent filter is refused.
func TestCostlyLabeldropPredicateIsRefusedWithoutBeingCompiled(t *testing.T) {
	rules := []any{}
	for range 3 {
		rules = append(rules, map[string]any{"action": "labeldrop", "regex": costlyRegex})
	}
	rules = append(rules, map[string]any{"action": "keep", "sourceLabels": []any{"__name__"}, "regex": "up"})
	m, alloc := parseAlloc(t, rules)
	ep := m.Endpoints[0]
	if ep.Refused != relabelDependentField {
		t.Errorf("Refused = %q, %d rules: a filter behind an unevaluable labeldrop must fail closed",
			ep.Refused, len(ep.MetricRelabelings))
	}
	if alloc > 16<<20 {
		t.Errorf("one Parse allocated %d MB: the labeldrop predicates were compiled", alloc>>20)
	}
}

// Individually admissible predicates must not add up past one budget.
func TestLabeldropPredicatesShareOneCostBudget(t *testing.T) {
	// Each ~10k: under the per-regex bound, over it in pairs.
	pred := "(?:abcdefghij){1000}"
	rules := []any{
		map[string]any{"action": "labeldrop", "regex": pred},
		map[string]any{"action": "labeldrop", "regex": "x" + pred},
		map[string]any{"action": "drop", "sourceLabels": []any{"unrelated"}, "regex": "x"},
	}
	var w relabelWrites
	for _, r := range rules[:2] {
		w.note("labeldrop", "", r.(map[string]any)["regex"].(string))
	}
	if !w.all || len(w.preds) != 1 {
		t.Errorf("all = %v with %d predicates held: the second must overflow the shared budget", w.all, len(w.preds))
	}
	if ep := monitorWithRelabelings(t, rules).Endpoints[0]; ep.Refused != relabelDependentField {
		t.Errorf("Refused = %q: a filter behind predicates over the shared budget must fail closed", ep.Refused)
	}
}

// A regex over the cost budget is refused as oversize from its measured cost;
// compiling it would stall the informer's goroutine. A refused endpoint is not
// served, so no agent compiles it either.
func TestAdmittedRegexOverTheCostBudgetRefusesTheEndpointWithoutCompiling(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	ep := map[string]any{"port": "http", "metricRelabelings": []any{
		map[string]any{"action": "keep", "sourceLabels": []any{"__name__"}, "regex": costlyRegex},
	}}
	m, err := Parse(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm", "namespace": "tenant"},
		"spec":     map[string]any{"selector": map[string]any{}, "endpoints": []any{ep, ep}},
	}})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if n := RelabelRuleBytes(costlyRegex, []string{"__name__"}); n > maxRelabelRuleBytes {
		t.Fatalf("the rule is %d bytes: the byte ceiling, not the cost bound, would refuse it", n)
	}
	for i, e := range m.Endpoints {
		if e.Refused != relabelRefusedField || e.Port != "" || e.MetricRelabelings != nil {
			t.Errorf("endpoint %d: Refused = %q, port %q, %d rules: an admitted regex over the cost budget was served",
				i, e.Refused, e.Port, len(e.MetricRelabelings))
		}
		if got := e.RefusalReasons(); !slices.Equal(got, []string{relabelOversizeIgnored}) {
			t.Errorf("endpoint %d: RefusalReasons = %v, want the oversize verdict", i, got)
		}
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Errorf("one Parse allocated %d MB: the admitted regexes were compiled", alloc>>20)
	}
}

// The aggregate cost ceiling keeps the prefix, as the byte budget does; only the
// per-rule one refuses the endpoint.
func TestChainCostOverflowKeepsThePrefix(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "(?:abcdefghij){1000}"},
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "(?:klmnopqrst){1000}"},
		map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "small"},
	}).Endpoints[0]
	if ep.Refused != "" || len(ep.MetricRelabelings) != 1 {
		t.Fatalf("Refused = %q, %d rules: want the one-rule prefix served", ep.Refused, len(ep.MetricRelabelings))
	}
	if !slices.Contains(ep.Ignored, relabelCappedIgnored) {
		t.Errorf("Ignored = %v: the capped tail is not reported", ep.Ignored)
	}
}
