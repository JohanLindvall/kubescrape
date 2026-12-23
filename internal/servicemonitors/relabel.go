// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"errors"
	"regexp"
	"slices"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Bounds on the metricRelabelings chain one monitor endpoint may impose. The
// chain is tenant-supplied, and a match-everything monitor attaches it to every
// Service in the cluster. It is copied into every target of every node-targets
// document, and the agent walks every rule for every sample.
//
// An excess is reported through Endpoint.Ignored, and which way it fails
// matters:
//
//   - The aggregate ceilings (maxRelabelRules, maxRelabelChainBytes,
//     maxRelabelChainCost over several rules) keep the chain's PREFIX. This
//     fails open for the refused tail: without a refused `keep`, the target
//     exports what it excluded.
//   - One rule over the whole chain budget, in bytes or cost, refuses the
//     ENDPOINT. The legitimate rule of that size is a `keep` allowlist, and
//     scraping without it would silently export everything.
//
// Cost is bounded separately because bytes do not predict it: 8 KiB of repeated
// `a{1000}` compiles to ~350 MB of allocations. Accepted residual: a
// 128-endpoint monitor spending this budget and relabelWrites' on every
// endpoint still costs ~0.5 s and ~550 MB, transiently, per upsert.
const (
	maxRelabelRules = 64
	// Equal to the chain budget, so that one long allowlist may spend all of
	// it.
	maxRelabelRuleBytes  = maxRelabelChainBytes
	maxRelabelChainBytes = 8 << 10
	maxRelabelChainCost  = kubemeta.MaxRelabelRegexCost
)

// The Ignored entries for refused rules.
const (
	relabelCappedIgnored = "metricRelabelings" + cappedSuffix
	// relabelRefusedField is the Refused name for an endpoint carrying a rule
	// whose regex is too large or does not compile.
	relabelRefusedField    = "metricRelabelings.regex"
	relabelOversizeIgnored = relabelRefusedField + oversizeSuffix
	relabelInvalidIgnored  = relabelRefusedField + invalidSuffix
	// relabelDependentField is the Refused name for an endpoint whose keep/drop
	// reads a label that an earlier, unapplied rule writes (see relabelWrites).
	relabelDependentField   = "metricRelabelings.action"
	relabelDependentIgnored = relabelDependentField + dependentSuffix
	// relabelDefaultActionIgnored reports a rule with no action, which is
	// Prometheus' default replace.
	relabelDefaultActionIgnored = "metricRelabelings.action=replace(default)"
	// See maxRelabelIgnored.
	relabelReportCappedIgnored = "metricRelabelings(unsupported-capped)"
)

// invalidSuffix marks a report entry for a regex that does not compile, and
// dependentSuffix one for a rule that depends on a clause kubescrape does not
// apply. Both refuse the endpoint, like oversizeSuffix.
const (
	invalidSuffix   = "(invalid)"
	dependentSuffix = "(dependent)"
)

// maxRelabelIgnored bounds the report entries that echo a tenant-chosen
// `action` or `separator`. Those rules are skipped, so the chain ceilings do
// not bound them, and the entries are retained in the index and logged.
//
// The remainder folds into one constant entry; a count would differ per
// endpoint and defeat IgnoredFields' dedupe. The verdicts (chain capped,
// endpoint refused) bypass the ceiling, so that echoes cannot hide them.
const maxRelabelIgnored = 8

// maxIgnoredValueBytes clips the tenant-chosen value a report entry echoes. The
// entry is logged, so never echo a secret-bearing field: report it by name only.
const maxIgnoredValueBytes = 48

func clipValue(s string) string { return clip.Marked(s, maxIgnoredValueBytes, "...") }

// relabelLabelBytes is what one sourceLabels entry costs beyond its characters
// (JSON framing, slice slot). Without it, 500,000 empty sourceLabels are nearly
// free to the ceilings but add 1.5 MB to every target.
const relabelLabelBytes = 3

// RelabelRuleBytes is one rule's size as charged against the chain ceilings,
// here and in internal/scrape's merge. Both must measure alike, or an
// endpoint's chain could arrive at the merge already over the limit.
func RelabelRuleBytes(regex string, sourceLabels []string) int {
	n := len(regex)
	for _, l := range sourceLabels {
		n += len(l) + relabelLabelBytes
	}
	return n
}

// relabelChain walks the endpoint's metricRelabelings and returns the rules
// kubescrape will apply, the report entries for those it will not, and, when
// the endpoint must be refused, the Refused field name. Three things refuse it,
// because the remaining chain would be a filter nobody wrote:
//
//   - A rule over the whole chain budget. Its bytes are measured wherever it
//     sits, its compile cost only if admitted, since measuring means parsing.
//   - An admitted regex that does not compile. The agent fails the scrape on
//     one, and scrape.MergeMonitorEndpoint would spread it to other monitors'
//     targets at the same URL.
//   - An admitted keep/drop reading a label that an earlier, unapplied rule
//     would have changed (see relabelWrites). A `keep` on an unrewritten label
//     can drop every series while the target reports up=1.
func (ep endpointSpec) relabelChain() (rules []CostedRule, ignored []string, refused string) {
	chainBytes, chainCost := 0, 0
	// report appends one tenant-echo entry under maxRelabelIgnored.
	echoes, reportCapped := 0, false
	report := func(entry string) {
		switch {
		case slices.Contains(ignored, entry):
		case echoes < maxRelabelIgnored:
			echoes++
			ignored = append(ignored, entry)
		case !reportCapped:
			reportCapped = true
			ignored = append(ignored, relabelReportCappedIgnored)
		}
	}
	refuse := func(entry, field string) ([]CostedRule, []string, string) {
		return nil, append(ignored, entry), field
	}
	// capped is set once an aggregate ceiling binds. The walk continues,
	// measuring only: an oversized rule must refuse the endpoint wherever it
	// sits, or an allowlist past the ceiling would be dropped silently.
	capped := false
	var writes relabelWrites
	for _, r := range ep.MetricRelabelings {
		if !isKeepDrop(r.Action) {
			if !capped {
				action, entry := strings.ToLower(r.Action), "metricRelabelings.action="+clipValue(r.Action)
				if action == "" {
					// An absent action is Prometheus' default, replace. Older
					// CRDs do not fill it in, and the write must still be
					// tracked.
					action, entry = "replace", relabelDefaultActionIgnored
				}
				report(entry)
				writes.note(action, r.TargetLabel, r.Regex)
			}
			continue
		}
		// The agent joins sourceLabels with ';', so a rule with another
		// separator would test its regex against the wrong string and could
		// turn a keep into drop-everything. Skipping it fails open, hence the
		// report. With fewer than two sourceLabels no separator is written and
		// the rule applies as is.
		if r.Separator != "" && r.Separator != ";" && len(r.SourceLabels) > 1 {
			if !capped {
				report("metricRelabelings.separator=" + clipValue(r.Separator))
			}
			continue
		}
		// Measured before the ceilings and on every rule; see capped.
		n := RelabelRuleBytes(r.Regex, r.SourceLabels)
		if n > maxRelabelRuleBytes {
			return refuse(relabelOversizeIgnored, relabelRefusedField)
		}
		if capped {
			continue
		}
		if len(rules) >= maxRelabelRules || chainBytes+n > maxRelabelChainBytes {
			ignored = append(ignored, relabelCappedIgnored)
			capped = true
			continue
		}
		if slices.ContainsFunc(r.SourceLabels, writes.touches) {
			return refuse(relabelDependentIgnored, relabelDependentField)
		}
		// This is the first half of the agent's own compile, so both agree on
		// what is valid and what is too large.
		rule, err := NewCostedRule(RelabelRule{
			// Normalized, so everything downstream compares one spelling.
			Action:       strings.ToLower(r.Action),
			SourceLabels: r.SourceLabels,
			Regex:        r.Regex,
		})
		switch {
		case errors.Is(err, kubemeta.ErrRelabelRegexTooLarge):
			return refuse(relabelOversizeIgnored, relabelRefusedField)
		case err != nil:
			return refuse(relabelInvalidIgnored, relabelRefusedField)
		case chainCost+rule.cost > maxRelabelChainCost:
			ignored = append(ignored, relabelCappedIgnored)
			capped = true
			continue
		}
		chainCost += rule.cost
		chainBytes += n
		rules = append(rules, rule)
	}
	return rules, ignored, ""
}

// maxTrackedWrites bounds how many mutating rules relabelWrites tracks, per
// list. They are unapplied, so the chain ceilings do not bound them, and each
// predicate holds a compiled regex for the whole walk; the predicates' summed
// cost is held to maxRelabelChainCost for the same reason. Past either bound
// every label counts as written, which refuses a later keep/drop: it fails
// closed.
const maxTrackedWrites = maxRelabelRules

// relabelWrites records which labels a chain's unapplied mutating rules would
// have changed. Prometheus runs a chain in order, so a later keep/drop on such
// a label would see a different value here.
//
// It is precise where it can be, so that an ordinary labeldrop followed by a
// drop on __name__ is not refused. What cannot be evaluated counts as writing
// every label: a labelmap, a `$` in a replace target, or a regex that is
// invalid or over budget.
type relabelWrites struct {
	all   bool
	names []string
	// preds are the labeldrop/labelkeep rules: a label is touched when "the
	// anchored regex matches its name" equals removes.
	preds []namePredicate
	// cost is the preds' summed kubemeta.RelabelRegexCost.
	cost int
}

type namePredicate struct {
	re      *regexp.Regexp
	removes bool
}

// note records one skipped rule; action must be lower-cased. Other actions
// write nothing, nor does a `replace` without a targetLabel, which Prometheus
// rejects.
func (w *relabelWrites) note(action, targetLabel, regex string) {
	if w.all {
		return
	}
	switch action {
	case "replace", "hashmod", "lowercase", "uppercase":
		switch {
		case targetLabel == "":
		case strings.Contains(targetLabel, "$") || len(w.names) >= maxTrackedWrites:
			w.all = true
		case !slices.Contains(w.names, targetLabel):
			w.names = append(w.names, targetLabel)
		}
	case "labeldrop", "labelkeep":
		if len(w.preds) >= maxTrackedWrites || len(regex) > maxRelabelRuleBytes {
			w.all = true
			return
		}
		// Measure before compiling: the compile is what the bound prevents.
		cost, err := kubemeta.RelabelRegexCost(regex)
		if err != nil || w.cost+cost > maxRelabelChainCost {
			w.all = true
			return
		}
		re, err := kubemeta.CompileRelabelRegex(regex)
		if err != nil {
			w.all = true
			return
		}
		w.cost += cost
		w.preds = append(w.preds, namePredicate{re: re, removes: action == "labeldrop"})
	case "labelmap":
		w.all = true
	}
}

// touches reports whether a skipped rule would have written or removed label.
func (w *relabelWrites) touches(label string) bool {
	if w.all || slices.Contains(w.names, label) {
		return true
	}
	for _, p := range w.preds {
		if p.re.MatchString(label) == p.removes {
			return true
		}
	}
	return false
}
