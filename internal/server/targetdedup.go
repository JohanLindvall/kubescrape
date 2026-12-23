// SPDX-License-Identifier: MIT

package server

import (
	"slices"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// targetDedup collapses the duplicate targets one pod can produce, in the order
// they are offered (see podSweep): one URL on one pod yields exactly one target.
//
//   - Pod and service annotations reaching one endpoint are one target described
//     twice. The first is kept, and a monitor target upgrades it: only the
//     monitor carries auth, TLS and relabeling, and without them the scrape
//     would 401 or export series a drop rule removes.
//
//   - Two monitors resolving to one URL are merged (scrape.MergeMonitorEndpoint).
//     The exported identity has no monitor component, so serving both would
//     export identical series twice. The first by encounter order names the
//     target: Services by name, then monitors by (namespace, name),
//     ServiceMonitors before PodMonitors. Only auth/TLS material the two declare
//     differently cannot be merged: the holder's is served and the loser is
//     counted and logged (obs.MonitorTargetShadowed).
type targetDedup struct {
	// out is the destination slice, re-pointed per pod. Dedup is per pod: two
	// hostNetwork pods legitimately share the node IP and every URL on it.
	out *[]kubemeta.ScrapeTarget
	// urlOwner indexes the entry currently holding a URL.
	urlOwner map[string]int
	// authOwner names the monitor whose auth/TLS a URL's target serves, when it
	// was adopted from a merged contributor and not declared by the URL's holder.
	// Allocated lazily.
	authOwner map[string]string
	// relabelCost is the summed cost of the relabel chain each URL's monitor
	// target carries, absent when zero. Allocated lazily.
	relabelCost map[string]int
	// base is where this pod's targets start in *out, which accumulates across
	// the node.
	base int
	// inst is the identity scan's scratch, one map per request.
	inst scrape.InstanceScan
	// capped counts this pod's targets refused by either per-pod ceiling. The
	// ceilings bind here because the annotation and monitor doors both feed add,
	// and no single door sees the total. /v1/explain reports it.
	capped int
	// cappedBySize is how many of capped the byte ceiling
	// (scrape.MaxTargetBytesPerPod) refused. Kept apart because its remedy
	// differs from too many ports.
	cappedBySize int
	// podBytes is scrape.PodDocBytes for the current pod, measured once because
	// every target of the pod embeds the same document. Zero means not measured
	// yet: PodDocBytes never returns 0.
	podBytes int
	// bytes is what this pod's accepted targets have charged against
	// scrape.MaxTargetBytesPerPod: the whole document for a new URL, and the
	// growth of a held target on a merge (charge) or swap (chargeSwap).
	bytes int
	// diagnostic marks a derivation run for /v1/explain, which must not move
	// obs.ScrapeTargetsCapped: a polled dashboard would inflate a rate operators
	// read as refusals per scrape cycle. Set before reset, which keeps it.
	diagnostic bool
	// contribCapReported holds the (kind, URL) pairs this pod already reported as
	// contributor-capped, so the log throttle's key is built once per URL and not
	// once per refused monitor. Allocated lazily; bounded by the pod's URL count.
	contribCapReported map[contribCapKey]struct{}
	// trimmed names this pod's targets whose Service view was reduced to its
	// identity to fit the byte budget (boundSwapView), one entry per URL. Each
	// carries its Service, so that replacing a trimmed view (untrimView) also
	// drops the Service the warning would name.
	trimmed []viewTrim
}

// viewTrim is one target whose Service view boundSwapView reduced to its
// identity: the target's URL and the identity view it now serves.
type viewTrim struct {
	url string
	svc *kubemeta.Service
}

// contribCapKey carries the kind because obs.MonitorContributorsCapped is
// labelled by it and both monitor kinds can reach one target.
type contribCapKey struct{ kind, url string }

// firstContribCap reports whether this pod's derivation has yet logged the
// contributor ceiling for (kind, url), recording it if not.
func (d *targetDedup) firstContribCap(kind, url string) bool {
	k := contribCapKey{kind: kind, url: url}
	if _, dup := d.contribCapReported[k]; dup {
		return false
	}
	if d.contribCapReported == nil {
		d.contribCapReported = make(map[contribCapKey]struct{}, 1)
	}
	d.contribCapReported[k] = struct{}{}
	return true
}

// reset points the dedup at a fresh pod, reusing the maps.
func (d *targetDedup) reset(out *[]kubemeta.ScrapeTarget) {
	d.out = out
	d.base = len(*out)
	d.capped = 0
	d.cappedBySize = 0
	d.podBytes = 0
	d.bytes = 0
	clear(d.trimmed)
	d.trimmed = d.trimmed[:0]
	if d.urlOwner == nil {
		d.urlOwner = make(map[string]int, 4)
	} else {
		clear(d.urlOwner)
	}
	clear(d.authOwner)
	clear(d.relabelCost)
	clear(d.contribCapReported)
}

// collisions reports this pod's served targets that share an exported
// (job, instance) at different URLs (see scrape/instance.go), using the same
// scan as the targets path. A collision with another pod is invisible here; only
// the targets path holds the node's whole list.
func (d *targetDedup) collisions() []scrape.InstanceCollision {
	return d.inst.Collisions((*d.out)[d.base:])
}

// adoptedAuth records who supplies a URL's served auth (see authOwner).
func (d *targetDedup) adoptedAuth(url, monitor string) {
	if d.authOwner == nil {
		d.authOwner = make(map[string]string, 1)
	}
	d.authOwner[url] = monitor
}

func (d *targetDedup) servingAuth(url, holder string) string {
	if m, ok := d.authOwner[url]; ok {
		return m
	}
	return holder
}

// mergeInto folds a monitor endpoint into the target already holding its URL and
// does all of the merge's accounting. Reporting is left to the caller, because
// /v1/explain must run every accounting step and none of the reporting.
func (d *targetDedup) mergeInto(held *kubemeta.ScrapeTarget, url, monitor string, ep *servicemonitors.Endpoint) scrape.MergeReport {
	rep := scrape.MergeMonitorEndpoint(held, monitor, ep, d.relabelCost[url])
	d.charge(rep.Bytes)
	d.chargeRelabelCost(url, rep.RelabelCost)
	if rep.AuthAdopted {
		d.adoptedAuth(url, monitor)
	}
	return rep
}

func (d *targetDedup) chargeRelabelCost(url string, cost int) {
	if cost == 0 {
		return
	}
	if d.relabelCost == nil {
		d.relabelCost = make(map[string]int, 1)
	}
	d.relabelCost[url] += cost
}

// monitorHolder returns the monitor-derived target already holding a URL, if
// any: an incoming monitor endpoint merges into it, so the caller need not build
// a target. A URL held by an annotation target is not a hit, because the monitor
// target replaces that one (see add) and must still be built.
func (d *targetDedup) monitorHolder(url string) (*kubemeta.ScrapeTarget, bool) {
	i, taken := d.urlOwner[url]
	if !taken {
		return nil, false
	}
	// A pointer into d.out: valid only until the next append.
	held := &(*d.out)[i]
	if !configuredTarget(held) {
		return nil, false
	}
	return held, true
}

// endpointOffer is what offering one monitor endpoint to a pod's accumulator
// did. nodeTargets and /v1/explain must take the same step, so the outcome is
// returned as data for each to report in its own way.
type endpointOffer struct {
	// url is the endpoint's scrape URL on this pod; empty when !resolved.
	url string
	// resolved reports that the endpoint resolves to a URL on this pod. For a
	// ServiceMonitor false is not yet the pod's verdict: a second Service
	// selecting the pod may carry the port (see unresolvedReports).
	resolved bool
	// repeat reports that this declaration was already offered to this URL
	// through an earlier Service, so the offer did nothing.
	repeat bool
	// merged reports that the endpoint folded into a monitor target already
	// holding the URL; held and rep describe that. held points into the
	// accumulator's slice and is valid only until the next add.
	merged bool
	held   *kubemeta.ScrapeTarget
	rep    scrape.MergeReport
	// refused is the last refusal add returned for this endpoint's targets, or
	// targetAccepted when there was none.
	refused targetVerdict
}

// offerServiceMonitor offers one ServiceMonitor endpoint, reached through the
// matched Service svc, to the pod's accumulator. offers must be the current
// pod's.
func (d *targetDedup) offerServiceMonitor(offers *monitorOffers, pod *kubemeta.Pod, svc *services.Service, sme monitorEndpoint) endpointOffer {
	// Resolve the URL first: an endpoint whose URL is already held then costs a
	// map lookup and not a whole target with its embedded pod document.
	url, ok := scrape.MonitorTargetURL(*pod, svc, *sme.endpoint)
	if !ok {
		return endpointOffer{}
	}
	if !offers.first(url, sme.endpoint) {
		return endpointOffer{url: url, resolved: true, repeat: true}
	}
	if held, taken := d.monitorHolder(url); taken {
		return endpointOffer{url: url, resolved: true, merged: true, held: held,
			rep: d.mergeInto(held, url, sme.monitor, sme.endpoint)}
	}
	return d.offerNew(url, sme.endpoint, scrape.MonitorTargets(*pod, svc, sme.monitor, *sme.endpoint))
}

// offerNew adds the targets of a monitor endpoint whose URL no monitor target
// holds yet.
func (d *targetDedup) offerNew(url string, ep *servicemonitors.Endpoint, targets []kubemeta.ScrapeTarget) endpointOffer {
	o := endpointOffer{url: url, resolved: true}
	for _, t := range targets {
		if v := d.add(t); !v.ok() {
			o.refused = v
			continue
		}
		d.chargeRelabelCost(url, ep.RelabelCost())
	}
	return o
}

// offerPodMonitor is offerServiceMonitor for a PodMonitor endpoint, which needs
// no declaration dedup: it is offered once per pod.
func (d *targetDedup) offerPodMonitor(pod *kubemeta.Pod, name string, ep *servicemonitors.Endpoint) endpointOffer {
	url, ok := scrape.PodMonitorTargetURL(*pod, *ep)
	if !ok {
		return endpointOffer{}
	}
	if held, taken := d.monitorHolder(url); taken {
		return endpointOffer{url: url, resolved: true, merged: true, held: held,
			rep: d.mergeInto(held, url, name, ep)}
	}
	return d.offerNew(url, ep, scrape.PodMonitorTargets(*pod, name, *ep))
}

// targetVerdict is add's answer: accepted, or which per-pod ceiling refused it,
// since the two have different remedies.
type targetVerdict int

const (
	targetAccepted targetVerdict = iota
	targetRefusedCount
	targetRefusedBytes
)

// ok reports whether the target was accepted into the served list.
func (v targetVerdict) ok() bool { return v == targetAccepted }

// note is the /v1/explain wording for this verdict against subject, empty when
// the target was accepted.
func (v targetVerdict) note(subject string, podBytes int) string {
	switch v {
	case targetRefusedCount:
		return scrape.CeilingNote(subject)
	case targetRefusedBytes:
		return scrape.SizeCeilingNote(subject, podBytes)
	}
	return ""
}

// add offers a target to the accumulator and reports whether it was accepted, or
// which ceiling refused it. The ceilings bind only here, so /v1/explain can name
// a refused port or endpoint only from this verdict.
func (d *targetDedup) add(t kubemeta.ScrapeTarget) targetVerdict {
	i, taken := d.urlOwner[t.URL]
	if !taken {
		// The ceilings apply to new URLs only: a target merging into a URL
		// already held adds no target, so 16 entries collapsing to 3 URLs
		// yield 3.
		if len(*d.out)-d.base >= scrape.MaxPortsPerPod {
			return d.refuse(targetRefusedCount)
		}
		if d.podBytes == 0 {
			d.podBytes = scrape.PodDocBytes(&t.Pod)
		}
		// The pod's first target is unconditional, so a pod with a large but
		// honest document is still scraped. Its cost is still charged.
		first := len(*d.out) == d.base
		// The pod document is the floor of any target's cost, so refuse
		// without walking the target: the cost of refusing a pile-up of URLs
		// must not scale with its size.
		if !first && d.bytes+d.podBytes > scrape.MaxTargetBytesPerPod {
			return d.refuse(targetRefusedBytes)
		}
		cost := scrape.TargetDocBytes(&t, d.podBytes)
		if !first && d.bytes+cost > scrape.MaxTargetBytesPerPod {
			return d.refuse(targetRefusedBytes)
		}
		d.bytes += cost
		d.urlOwner[t.URL] = len(*d.out)
		*d.out = append(*d.out, t)
		return targetAccepted
	}
	// pod source wins over service source, and a monitor wins over both.
	held := &(*d.out)[i]
	if configuredTarget(&t) && !configuredTarget(held) {
		before, svcBefore := scrape.TargetOwnBytes(held), held.Service
		carryForward(&t, held)
		// Configuration growth is charged but never refused: refusing it would
		// drop the monitor's declaration while the URL is served anyway. Only
		// the Service view can be refused (see boundSwapView).
		grown := d.boundSwapView(i, &t, svcBefore, scrape.TargetOwnBytes(&t)-before)
		*held = t
		d.chargeSwap(grown)
		return targetAccepted
	}
	// The holder keeps the URL but takes the Service view it lacks: without it a
	// pod-annotation target loses k8s.service.name and k8s.service.uid. The
	// first Service by name donates.
	if held.Service != nil || t.Service == nil {
		return targetAccepted
	}
	carryForward(held, &t)
	// The view is all this arm changes, so its size is the target's growth.
	d.chargeSwap(d.boundSwapView(i, held, nil, scrape.ServiceViewBytes(held.Service)))
	return targetAccepted
}

// boundSwapView keeps a swap from carrying a Service view past the pod's byte
// budget, and returns what the held target grew by, for chargeSwap. cand is what
// the target at index i becomes; svcBefore is its Service view before the swap,
// and grown is how many bytes the swap adds as offered.
//
// Only the view is refused. It is attribution, not configuration, and nothing
// but the Service object's own size bounds its labels, so charging alone would
// let one large Service be copied onto every target of the pod. A refused view
// keeps its identity (name, namespace, UID), so k8s.service.* still reaches
// every sample. The pod's first target is exempt, as it is in add.
func (d *targetDedup) boundSwapView(i int, cand *kubemeta.ScrapeTarget, svcBefore *kubemeta.Service, grown int) int {
	if cand.Service == svcBefore {
		// Carried forward unchanged: the decision already made for it stands.
		return grown
	}
	// An earlier refusal on this URL no longer describes what is served.
	d.untrimView(cand.URL)
	if i == d.base || cand.Service == nil || d.bytes+grown <= scrape.MaxTargetBytesPerPod {
		return grown
	}
	view := scrape.ServiceViewBytes(cand.Service)
	if view <= scrape.ServiceViewBytes(svcBefore) {
		return grown // the view is not what grows; the rest is charged, never refused
	}
	cand.Service = scrape.ServiceIdentityView(cand.Service)
	d.trimmed = append(d.trimmed, viewTrim{url: cand.URL, svc: cand.Service})
	return grown - view + scrape.ServiceViewBytes(cand.Service)
}

// untrimView forgets an earlier view refusal on url.
func (d *targetDedup) untrimView(url string) {
	if i := d.trimmedAt(url); i >= 0 {
		d.trimmed = slices.Delete(d.trimmed, i, i+1)
	}
}

// trimmedAt is url's index in trimmed, or -1. A URL appears at most once:
// boundSwapView untrims a URL before it can record it again.
func (d *targetDedup) trimmedAt(url string) int {
	for i := range d.trimmed {
		if d.trimmed[i].url == url {
			return i
		}
	}
	return -1
}

// charge spends n bytes of this pod's budget on a merge into a held target. It
// refuses nothing, since a refused merge would drop relabel rules and change
// what is exported; it keeps the budget accurate for the next new URL.
func (d *targetDedup) charge(n int) { d.bytes += n }

// chargeSwap spends what a held target grew by when it was replaced or enriched
// in place. Shrinking is not refunded: a shrink-then-grow sequence could
// otherwise spend more than the ceiling.
func (d *targetDedup) chargeSwap(grown int) {
	if grown > 0 {
		d.bytes += grown
	}
}

// refuse records one refusal by ceiling v and returns it.
func (d *targetDedup) refuse(v targetVerdict) targetVerdict {
	d.capped++
	if v == targetRefusedBytes {
		d.cappedBySize++
	}
	if !d.diagnostic {
		obs.ScrapeTargetsCapped.Inc()
	}
	return v
}

// carryForward gives the winner the Service it lacks. A PodMonitor or
// pod-annotation target carries none, so dropping the loser's would strip
// k8s.service.name and k8s.service.uid from every sample of the endpoint.
func carryForward(winner, loser *kubemeta.ScrapeTarget) {
	if winner.Service == nil {
		winner.Service = loser.Service
	}
}

// configuredTarget reports whether t is monitor-derived and so carries endpoint
// configuration (auth, TLS, relabeling, cadence) that must survive URL dedup.
func configuredTarget(t *kubemeta.ScrapeTarget) bool {
	// Not a list of the configuration fields: that would go stale whenever a new
	// endpoint field is interpreted.
	return t.Monitor != ""
}
