// SPDX-License-Identifier: MIT

package scrape

// Merging of monitor endpoints that resolve to one URL on one pod. Each URL is
// scraped once, because the exported series identity has no monitor component, so
// the target must honour every endpoint's declaration.
//
// Difference from prometheus-operator, which scrapes once per monitor: the merged
// relabel chain applies to the single scrape, so a series any monitor drops is
// dropped for all of them.

import (
	"slices"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/promdur"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// mergeClass says how the merge treats one servicemonitors.Endpoint field.
type mergeClass int

const (
	// inertClass fields need no merge logic: they only derive the URL, which both
	// endpoints already agree on, or are reporting metadata.
	inertClass mergeClass = iota
	// relabelClass: the endpoint's chain concatenates after the holder's.
	relabelClass
	// cadenceClass: interval/scrapeTimeout resolve through mergeCadence.
	cadenceClass
	// authClass: the auth/TLS group, compared and adopted whole.
	authClass
)

// endpointMergeClass classifies every Endpoint field for the merge;
// merge_guard_test.go holds the bare gate and the adopt logic to it. Without
// that, an endpoint carrying only a newly added field would read as bare and be
// dropped silently.
var endpointMergeClass = map[string]mergeClass{
	"Port":       inertClass,
	"TargetPort": inertClass,
	"Path":       inertClass,
	"Scheme":     inertClass,
	"Ignored":    inertClass,
	// A refused endpoint resolves to no URL, so it never reaches a merge.
	"Refused": inertClass,

	"MetricRelabelings": relabelClass,

	"Interval":      cadenceClass,
	"ScrapeTimeout": cadenceClass,

	"ScrapeAuth": authClass,
}

// MergeReport is what the caller of one fold must count, log or explain.
type MergeReport struct {
	// AuthAdopted reports that this endpoint's auth/TLS group was adopted because
	// the holder had none. The caller records it, so that a later conflict
	// warning names the monitor whose material is served.
	AuthAdopted bool
	// AuthConflict reports that both sides declare auth/TLS material and it
	// differs, so the holder's is served.
	AuthConflict bool
	// RelabelCapped reports that only a prefix of this endpoint's
	// metricRelabelings was folded in; the rest filter nothing.
	RelabelCapped bool
	// RelabelCost is the summed cost of the rules this fold appended. The
	// caller adds it to the heldCost it passes for the next fold.
	RelabelCost int
	// ContributorsCapped reports that the endpoint's configuration merged but its
	// monitor's name was refused from the contributor list.
	ContributorsCapped bool
	// Bytes is how much this fold grew the target, in TargetOwnBytes' accounting,
	// for the caller to charge to the pod's byte budget.
	Bytes int
}

// MergeMonitorEndpoint folds a monitor endpoint into the monitor-derived target
// already holding its URL:
//
//   - metricRelabelings: the endpoint's chain is appended to the holder's. For
//     keep/drop rules that is the union, and duplicates are harmless. A chain
//     identical to the holder's is skipped.
//   - interval/scrapeTimeout: an explicit interval beats an empty one, the finer
//     of two wins, and the timeout travels with its interval.
//   - auth/TLS: adopted whole when only the endpoint carries any. If both do and
//     they differ, the holder's is served and AuthConflict is set.
//
// A bare endpoint, the common case, must stay cheap: it returns before anything
// is measured or allocated.
//
// heldCost is the summed cost of the chain t already carries; the caller keeps it
// because the target, being the wire type, cannot.
//
// The caller must offer each endpoint to a URL at most once (internal/server's
// monitorOffers). This is a fold: a second offer appends the chain and reports
// the conflict again, and it cannot be detected here, because the target does
// not record which endpoints were folded in.
func MergeMonitorEndpoint(t *kubemeta.ScrapeTarget, monitor string, ep *servicemonitors.Endpoint, heldCost int) MergeReport {
	var rep MergeReport
	// One arm per mergeable class of endpointMergeClass: an endpoint carrying
	// only a field no arm reads would be dropped silently.
	if len(ep.MetricRelabelings) == 0 && ep.Interval == "" && ep.ScrapeTimeout == "" && ep.ScrapeAuth == (kubemeta.ScrapeAuth{}) {
		return rep
	}
	beforeBytes := TargetOwnBytes(t)
	contributed := false
	// stampEndpoint built t.MetricRelabelings as a fresh copy, so appending
	// never writes into the indexed monitor's own slice.
	if len(ep.MetricRelabelings) > 0 && !relabelChainsEqual(t.MetricRelabelings, ep.MetricRelabelings) {
		held := len(t.MetricRelabelings)
		rep.RelabelCost, rep.RelabelCapped = appendRelabelChain(t, ep, heldCost)
		if len(t.MetricRelabelings) > held {
			contributed = true
		}
	}
	if mergeCadence(t, ep) {
		contributed = true
	}
	// Compared and adopted whole: see kubemeta.ScrapeAuth for why two monitors'
	// material must not be mixed.
	if ep.ScrapeAuth != (kubemeta.ScrapeAuth{}) {
		switch t.ScrapeAuth {
		case kubemeta.ScrapeAuth{}:
			t.ScrapeAuth = ep.ScrapeAuth
			contributed = true
			rep.AuthAdopted = true
		case ep.ScrapeAuth:
			// The same material declared twice: served as-is, nothing lost.
		default:
			rep.AuthConflict = true // the holder's material is served
		}
	}
	if contributed {
		rep.ContributorsCapped = addContributor(t, monitor)
	}
	rep.Bytes = TargetOwnBytes(t) - beforeBytes
	return rep
}

// MaxRelabelChainRules, MaxRelabelChainBytes and MaxRelabelChainCost bound the
// metricRelabelings of one served target after every merge. servicemonitors
// bounds each endpoint's chain below these, but nothing bounds how many monitors
// a tenant can point at one URL, and the agent walks the merged chain per sample.
// The prefix that fits is served and the caller reports the excess.
const (
	MaxRelabelChainRules = 128
	MaxRelabelChainBytes = 16 << 10
	// In kubemeta.RelabelRegexCost units. A plain-text chain within the byte
	// limit costs about 17k, so only patterns that expand reach this.
	MaxRelabelChainCost = 2 * kubemeta.MaxRelabelRegexCost
)

// MaxContributorsPerTarget bounds a served target's contributor list
// (kubemeta.ScrapeTarget.Monitors). The relabel ceilings do not cover it: a
// monitor contributes with nothing but a finer interval, and a tenant can create
// any number of them for one URL.
//
// Only attribution is refused, never configuration: the endpoint has already
// merged when this binds. The caller still reports it, since the document does
// not show it.
const MaxContributorsPerTarget = 32

// appendRelabelChain folds an endpoint's chain into the target under the ceilings
// above, returning the cost of what it appended and whether anything was refused.
// Rules are sized as the parser sizes them (servicemonitors.RelabelRuleBytes).
// The held cost is passed in because summing it would mean parsing every regex.
func appendRelabelChain(t *kubemeta.ScrapeTarget, ep *servicemonitors.Endpoint, heldCost int) (added int, capped bool) {
	held := 0
	for i := range t.MetricRelabelings {
		r := &t.MetricRelabelings[i]
		held += servicemonitors.RelabelRuleBytes(r.Regex, r.SourceLabels)
	}
	for _, r := range ep.MetricRelabelings {
		if len(t.MetricRelabelings) >= MaxRelabelChainRules {
			return added, true
		}
		n := servicemonitors.RelabelRuleBytes(r.Regex, r.SourceLabels)
		if held+n > MaxRelabelChainBytes {
			return added, true
		}
		if heldCost+added+r.Cost() > MaxRelabelChainCost {
			return added, true
		}
		held += n
		added += r.Cost()
		t.MetricRelabelings = append(t.MetricRelabelings, r.RelabelRule)
	}
	return added, false
}

// mergeCadence resolves the interval/scrapeTimeout pair, reporting whether the
// endpoint's was adopted. The two always travel together, an empty timeout
// included: a timeout has no meaning apart from its interval.
func mergeCadence(t *kubemeta.ScrapeTarget, ep *servicemonitors.Endpoint) bool {
	switch {
	case ep.Interval == "" && t.Interval == "":
		// A lone timeout is still cadence. If both have one the holder's is kept, so
		// that the choice is deterministic.
		if t.ScrapeTimeout == "" && ep.ScrapeTimeout != "" {
			t.ScrapeTimeout = ep.ScrapeTimeout
			return true
		}
		return false
	case ep.Interval == "":
		return false // the holder's explicit interval beats the empty one
	case t.Interval == "":
		t.Interval, t.ScrapeTimeout = ep.Interval, ep.ScrapeTimeout
		return true
	}
	// The ordinary collision. Equal durations keep the holder's anyway, and this
	// avoids parsing both with a regexp.
	if t.Interval == ep.Interval {
		return false
	}
	// The finer wins. If either is unparseable the holder's is kept.
	held, hok := promDuration(t.Interval)
	asked, aok := promDuration(ep.Interval)
	if !hok || !aok || asked >= held {
		return false
	}
	t.Interval, t.ScrapeTimeout = ep.Interval, ep.ScrapeTimeout
	return true
}

// addContributor records a monitor whose configuration the target now carries,
// reporting whether the full list refused it.
//
// Monitors must stay absent while Monitor alone describes the target, including
// when the holder contributes through a second endpoint of its own. The caller's
// encounter order keeps the list, and so the response's ETag, deterministic.
func addContributor(t *kubemeta.ScrapeTarget, monitor string) (capped bool) {
	if len(t.Monitors) == 0 {
		if monitor == t.Monitor {
			return false
		}
		t.Monitors = append(t.Monitors, t.Monitor)
	}
	// Before the ceiling, so that a monitor already listed is never reported as
	// refused.
	if slices.Contains(t.Monitors, monitor) {
		return false
	}
	if len(t.Monitors) >= MaxContributorsPerTarget {
		return true
	}
	t.Monitors = append(t.Monitors, monitor)
	return false
}

// relabelChainsEqual is the identical-declaration test: such an endpoint is not a
// contributor. It must not be a subsequence test: a monitor whose rules merely
// appear inside the merged chain made its own declaration and must be listed.
func relabelChainsEqual(a []kubemeta.RelabelRule, b []servicemonitors.CostedRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Action != b[i].Action || a[i].Regex != b[i].Regex ||
			!slices.Equal(a[i].SourceLabels, b[i].SourceLabels) {
			return false
		}
	}
	return true
}

// promDuration parses an interval with the parser the agent schedules by, so the
// interval chosen as finer is the finer one when scraping. ok is false for a
// non-positive, overflowing or unparseable value.
func promDuration(s string) (time.Duration, bool) {
	return promdur.Interval(s)
}
