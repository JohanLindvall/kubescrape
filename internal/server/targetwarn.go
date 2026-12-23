// SPDX-License-Identifier: MIT

package server

// The target derivation's throttled warnings and their counters. Only the served
// derivation may raise them, never /v1/explain (see explain.go).

import (
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// reportMerge reports what a merge into a URL's holder could not honour, for
// both monitor kinds. The accounting is mergeInto's and has already run.
func (s *Server) reportMerge(d *targetDedup, kind, monitor, url string, held *kubemeta.ScrapeTarget, rep scrape.MergeReport) {
	if rep.AuthConflict {
		s.reportAuthConflict(kind, d.servingAuth(url, held.Monitor), monitor, url)
	}
	if rep.RelabelCapped {
		s.reportRelabelCapped(kind, monitor, url)
	}
	if rep.ContributorsCapped {
		s.reportContributorsCapped(kind, monitor, url, d.firstContribCap(kind, url))
	}
}

// shadowWarnEvery bounds how often one conflicting (winner, loser) pair may log.
// Like every warning in this file it reports a steady state that each target
// derivation re-decides on every node holding the pod, so an unthrottled line
// would flood in proportion to fleet size.
const shadowWarnEvery = 30 * time.Minute

// maxShadowedWarnPairs bounds the throttle table; its keys are bounded by the
// indexed monitors.
const maxShadowedWarnPairs = 1024

// reportAuthConflict records a monitor endpoint whose auth/TLS material differs
// from that of the target already holding its URL, so the holder's is served.
// winner may equal loser: one monitor's two endpoints can conflict.
func (s *Server) reportAuthConflict(kind, winner, loser, url string) {
	obs.MonitorTargetShadowed.WithLabelValues(kind).Inc()
	if !s.allowKeyed(s.warnShadowed, kind+"\x00"+winner+"\x00"+loser,
		"conflicting-monitor", "pairs", maxShadowedWarnPairs) {
		return
	}
	s.log().Warn("two monitor endpoints declare different auth/TLS for one scrape URL; the first monitor's is served",
		"kind", kind, "serving", winner, "conflicting", loser, "url", url,
		"note", "the conflicting endpoint's auth/TLS is NOT applied (its other configuration merges); "+
			"further warnings for this pair are suppressed for "+shadowWarnEvery.String())
}

// relabelCappedWarnEvery and maxRelabelCappedWarnKeys bound the merged-chain
// ceiling warning, keyed by monitor.
const (
	relabelCappedWarnEvery   = 30 * time.Minute
	maxRelabelCappedWarnKeys = 1024
)

// reportRelabelCapped records a monitor endpoint whose metricRelabelings were
// only partly folded in because the merged chain hit a ceiling. The refusal is
// otherwise invisible: no scrape fails, and the series a rule should drop simply
// arrive.
func (s *Server) reportRelabelCapped(kind, monitor, url string) {
	obs.MonitorRelabelChainCapped.WithLabelValues(kind).Inc()
	if !s.allowKeyed(s.warnRelabelCapped, kind+"\x00"+monitor,
		"relabel-ceiling", "monitors", maxRelabelCappedWarnKeys) {
		return
	}
	s.log().Warn("monitor metricRelabelings only partly applied: the merged chain for this scrape URL is at the per-target ceiling",
		"kind", kind, "monitor", monitor, "url", url,
		"rules", scrape.MaxRelabelChainRules, "bytes", scrape.MaxRelabelChainBytes, "costUnits", scrape.MaxRelabelChainCost,
		"note", "every monitor resolving to one URL on one pod is served as ONE scrape, so their chains "+
			"concatenate; the rules that fit are applied and the rest filter nothing. Either the chain is "+
			"enormous, its regexes are expensive, or several monitors target this URL — GET /v1/explain/<ns>/<pod> says which. Further "+
			"warnings for this monitor are suppressed for "+relabelCappedWarnEvery.String())
}

// contribCappedWarnEvery and maxContribCappedWarnKeys bound the contributor-list
// ceiling warning, keyed by URL and not by monitor: one pile-up would otherwise
// log a line per refused monitor, and a tenant can create any number of them.
const (
	contribCappedWarnEvery   = 30 * time.Minute
	maxContribCappedWarnKeys = 1024
)

// reportContributorsCapped records a monitor whose endpoint merged into the
// target holding its URL but is not listed among its contributors, that list
// being full. The scrape is unaffected; only the attribution is incomplete.
//
// The counter moves on every refusal. firstForPod
// (targetDedup.firstContribCap) keeps the throttle key from being built once per
// refused monitor.
func (s *Server) reportContributorsCapped(kind, monitor, url string, firstForPod bool) {
	obs.MonitorContributorsCapped.WithLabelValues(kind).Inc()
	if !firstForPod {
		return
	}
	if !s.allowKeyed(s.warnContribCapped, kind+"\x00"+url,
		"contributor-ceiling", "scrape URLs", maxContribCappedWarnKeys) {
		return
	}
	s.log().Warn("more monitors resolve to one scrape URL than its contributor list can carry; the rest merge unattributed",
		"kind", kind, "url", url, "monitors", scrape.MaxContributorsPerTarget, "example", monitor,
		"note", "the endpoints' metricRelabelings, interval and auth DO merge — only the attribution is "+
			"refused, so the scrape is unaffected. Every monitor resolving to one URL on one pod is served "+
			"as ONE scrape; GET /v1/explain/<ns>/<pod> lists every monitor and says which ones are not "+
			"contributors. Further warnings for this URL are suppressed for "+contribCappedWarnEvery.String())
}

// unresolvedWarnEvery and maxUnresolvedWarnKeys bound the unresolved-endpoint
// warning. Keys are (kind, monitor), never the port spelling: that is
// tenant-authored and unbounded, and a full table suppresses, so one monitor
// could silence the warning for everyone else's.
const (
	unresolvedWarnEvery   = 30 * time.Minute
	maxUnresolvedWarnKeys = 1024
)

// maxLoggedPortBytes bounds the port spelling on the line; only the CR's own
// size bounds it otherwise.
const maxLoggedPortBytes = 96

func clipPort(v string) string { return clip.Ellipsis(v, maxLoggedPortBytes) }

// reportUnresolvedEndpoint warns that a monitor endpoint names a port the
// matched pod does not declare, so the pod yields no target for it. Nothing else
// reports this common mistake: no scrape fails and no counter moves.
//
// Call it through noteUnresolved, which asks the throttle once per monitor.
func (s *Server) reportUnresolvedEndpoint(kind, monitor string, ep *servicemonitors.Endpoint, pod *kubemeta.Pod) {
	if !reportableUnresolved(ep) {
		return
	}
	port := endpointPortSpelling(ep)
	if !s.allowKeyed(s.warnUnresolved, kind+"\x00"+monitor,
		"unresolved-endpoint", "endpoints", maxUnresolvedWarnKeys) {
		return
	}
	s.log().Warn("monitor endpoint names a port the selected pod does not declare, so that pod yields no scrape target for it",
		"kind", kind, "monitor", monitor, "port", clipPort(port),
		"namespace", pod.Namespace, "pod", pod.Name,
		"note", "the pod is simply absent from this endpoint's targets — no scrape fails and nothing is exported for it. "+
			"GET /v1/explain/"+pod.Namespace+"/"+pod.Name+" lists the pod's declared ports beside this verdict. "+
			"A ServiceMonitor `port` names a SERVICE port (resolved to a pod port through its targetPort) on ANY of "+
			"the Services it selects in front of the pod; a PodMonitor `port` names a CONTAINER port. Further "+
			"warnings for this monitor are suppressed for "+unresolvedWarnEvery.String())
}

// reportableUnresolved excludes an endpoint naming neither port nor targetPort,
// which servicemonitors already reports as an ignored field. noteUnresolved must
// test this before claiming the monitor's slot, or such an endpoint would
// silence an unresolved sibling.
func reportableUnresolved(ep *servicemonitors.Endpoint) bool {
	return ep.Port != "" || ep.TargetPort != nil
}

// unresolvedReports is one derivation's bookkeeping for the unresolved-endpoint
// warning. All of it is allocated lazily.
//
// pending is per pod: the ServiceMonitor endpoints that failed on some matched
// Service. That is not a verdict on the pod, since another Service may resolve
// them; warning early would be false and would use up the monitor's throttle
// slot.
//
// asked is per request: the (kind, monitor) keys already put to the throttle.
// Its answer cannot change within a derivation, and each question costs a mutex
// and an allocation.
//
// offeredEPs is per pod: the endpoints that resolved to some URL, indexed from
// monitorOffers when first needed. Scanning the offers per pending endpoint
// would be quadratic in tenant-authored monitors.
type unresolvedReports struct {
	pending    []monitorEndpoint
	asked      map[unresolvedKey]struct{}
	offeredEPs map[*servicemonitors.Endpoint]struct{}
	collected  bool
}

// done reports whether this derivation has already put (kind, monitor) to the
// throttle.
func (u *unresolvedReports) done(kind, monitor string) bool {
	_, ok := u.asked[unresolvedKey{kind: kind, monitor: monitor}]
	return ok
}

// unresolvedKey is a struct so that a lookup allocates nothing.
type unresolvedKey struct{ kind, monitor string }

// resetPod starts a pod: pending and offeredEPs are per pod, asked is not.
func (u *unresolvedReports) resetPod() {
	u.pending = u.pending[:0]
	if u.collected {
		clear(u.offeredEPs)
		u.collected = false
	}
}

// resolved reports whether ep resolved to a URL for the current pod through at
// least one of its matched Services.
func (u *unresolvedReports) resolved(o *monitorOffers, ep *servicemonitors.Endpoint) bool {
	if !u.collected {
		if u.offeredEPs == nil {
			u.offeredEPs = make(map[*servicemonitors.Endpoint]struct{}, len(o.seen))
		}
		for k := range o.seen {
			u.offeredEPs[k.ep] = struct{}{}
		}
		u.collected = true
	}
	_, ok := u.offeredEPs[ep]
	return ok
}

// failed records a ServiceMonitor endpoint that did not resolve through one of
// the pod's matched Services.
func (u *unresolvedReports) failed(sme monitorEndpoint) { u.pending = append(u.pending, sme) }

// noteUnresolved reports an endpoint that resolved to nothing on this pod
// through every door it was offered, asking the throttle at most once per
// (kind, monitor) per derivation.
func (s *Server) noteUnresolved(u *unresolvedReports, kind, monitor string, ep *servicemonitors.Endpoint, pod *kubemeta.Pod) {
	if !reportableUnresolved(ep) {
		return
	}
	if u.done(kind, monitor) {
		return
	}
	k := unresolvedKey{kind: kind, monitor: monitor}
	if u.asked == nil {
		u.asked = make(map[unresolvedKey]struct{}, 1)
	}
	u.asked[k] = struct{}{}
	s.reportUnresolvedEndpoint(kind, monitor, ep, pod)
}

// endpointPortSpelling renders the port an endpoint names as its CR spells it.
func endpointPortSpelling(ep *servicemonitors.Endpoint) string {
	if ep.Port != "" {
		return ep.Port
	}
	if ep.TargetPort != nil {
		return "targetPort:" + ep.TargetPort.String()
	}
	return ""
}

// cappedWarnEvery and maxCappedWarnKeys bound the per-pod ceiling warning.
const (
	cappedWarnEvery   = 30 * time.Minute
	maxCappedWarnKeys = 1024
)

// cappedWarnKey identifies a refusal by workload, not pod: replicas share the
// cause, and a pod-name key would log again for each one on every rollout.
// attrs.ServiceName resolves the Deployment, not the per-revision ReplicaSet.
func cappedWarnKey(pod *kubemeta.Pod) string {
	return pod.Namespace + "\x00" + attrs.ServiceName(*pod)
}

// reportPodCapped warns that one pod produced more scrape targets than the
// per-pod ceilings admit. A refused endpoint looks like one never configured,
// and only this line names the pod to ask /v1/explain about.
func (s *Server) reportPodCapped(pod *kubemeta.Pod, d *targetDedup) {
	if !s.allowKeyed(s.warnPodCapped, cappedWarnKey(pod),
		"per-pod target-ceiling", "workloads", maxCappedWarnKeys) {
		return
	}
	// Both ceilings, because the byte one binds at an ordinary target count.
	// podBytes is a size only, never annotation content.
	s.log().Warn("pod produced more scrape targets than the per-pod ceilings admit; the excess endpoints are NOT scraped",
		"namespace", pod.Namespace, "pod", pod.Name, "dropped", d.capped,
		"droppedBySize", d.cappedBySize, "limit", scrape.MaxPortsPerPod,
		"podBytes", d.podBytes, "byteLimit", scrape.MaxTargetBytesPerPod,
		"note", "GET /v1/explain/"+pod.Namespace+"/"+pod.Name+" names the refused ports and endpoints; the "+
			"ceilings are per POD across every door (pod and Service annotations, ServiceMonitor and PodMonitor "+
			"endpoints), and they exist because every target embeds the whole pod document — so a pod contributes "+
			"at most 16 targets AND at most 256 KiB of them, whichever binds first. droppedBySize is how many the "+
			"BYTE ceiling refused: those are answered by shrinking the pod's labels and annotations (podBytes "+
			"measures them) or by splitting its ports across workloads, not by declaring fewer ports. The first "+
			"target of a pod is always served. Further warnings for "+
			"this workload are suppressed for "+cappedWarnEvery.String())
}

// viewTrimmedWarnEvery and maxViewTrimmedWarnKeys bound the trimmed-Service-view
// warning, keyed by the Service, whose size is the cause.
const (
	viewTrimmedWarnEvery   = 30 * time.Minute
	maxViewTrimmedWarnKeys = 1024
)

// reportViewsTrimmed warns that Service views were reduced to their identity to
// fit the pod's byte budget (targetDedup.boundSwapView): a resource-attribute
// template reading .Service.Labels finds nothing on those targets.
//
// One line per Service, counting only its own targets, because the throttle is
// keyed by Service.
func (s *Server) reportViewsTrimmed(pod *kubemeta.Pod, d *targetDedup) {
	for i, tr := range d.trimmed {
		if trimmedFor(d.trimmed[:i], tr.svc) > 0 {
			continue // reported with its first target
		}
		s.reportViewTrimmed(pod, tr.svc, trimmedFor(d.trimmed[i:], tr.svc))
	}
}

// trimmedFor counts the entries of trimmed that name the Service svc names.
func trimmedFor(trimmed []viewTrim, svc *kubemeta.Service) int {
	n := 0
	for _, tr := range trimmed {
		if tr.svc.Namespace == svc.Namespace && tr.svc.Name == svc.Name {
			n++
		}
	}
	return n
}

// reportViewTrimmed is reportViewsTrimmed's line for one Service, trimmed on n
// of the pod's targets.
func (s *Server) reportViewTrimmed(pod *kubemeta.Pod, svc *kubemeta.Service, n int) {
	if !s.allowKeyed(s.warnViewTrimmed, svc.Namespace+"\x00"+svc.Name,
		"trimmed-Service-view", "Services", maxViewTrimmedWarnKeys) {
		return
	}
	s.log().Warn("a Service view did not fit the pod's scrape-target byte budget; those targets carry the Service's name, namespace and UID only",
		"namespace", svc.Namespace, "service", svc.Name, "pod", pod.Name, "targets", n,
		"byteLimit", scrape.MaxTargetBytesPerPod,
		"note", "every target that reaches the pod through this Service carries a copy of the Service's labels and "+
			"annotations, and copying them onto these targets would have taken the pod's targets past the per-pod "+
			"budget (the first target of a pod always keeps the full copy). The targets are still scraped and still carry k8s.service.name and k8s.service.uid; only the labels and "+
			"annotations are left off, so a resource-attribute template reading .Service.Labels sees none there. "+
			"Shrinking the Service's labels restores them. GET /v1/explain/"+pod.Namespace+"/"+pod.Name+
			" marks the affected targets. Further warnings for this Service are suppressed for "+
			viewTrimmedWarnEvery.String())
}

// collisionWarnEvery bounds how often one colliding configuration may log.
const collisionWarnEvery = 30 * time.Minute

// maxCollisionWarnKeys bounds the throttle table; its keys are bounded by the
// cluster's configuration (see collisionWarnKey).
const maxCollisionWarnKeys = 1024

// collisionWarnKey identifies a collision by the configuration that produced it:
// the job, the port, and the set of colliding declarations (scheme, path, source,
// monitor). Pod names and IPs must stay out: they change on every rollout, so
// the table would grow and the warning would fire again.
//
// The declarations are sorted and deduplicated because identical hostNetwork
// replicas each contribute the same tuple, and the key must not depend on how
// many share a node. Two members of one pod never share a tuple.
func collisionWarnKey(c scrape.InstanceCollision) string {
	decls := make([][4]string, 0, len(c.Targets))
	for _, ct := range c.Targets {
		scheme, path := splitAtAddress(ct.URL, c.Address)
		decls = append(decls, [4]string{scheme, path, ct.Source, ct.Monitor})
	}
	slices.SortFunc(decls, func(a, b [4]string) int {
		for i := range a {
			if c := strings.Compare(a[i], b[i]); c != 0 {
				return c
			}
		}
		return 0
	})
	decls = slices.Compact(decls)
	var b strings.Builder
	b.WriteString(c.Job)
	b.WriteByte(0)
	b.WriteString(portOf(c.Address))
	for _, decl := range decls {
		for _, part := range decl {
			b.WriteByte(0)
			b.WriteString(part)
		}
	}
	return b.String()
}

// portOf is the port half of a host:port.
func portOf(address string) string {
	_, port, _ := strings.CutLast(address, ":")
	return port
}

// splitAtAddress cuts a member's URL around the group's shared address, leaving
// the scheme prefix and the path. A URL without the address is keyed whole.
func splitAtAddress(url, address string) (scheme, path string) {
	before, after, ok := strings.Cut(url, address)
	if !ok {
		return url, ""
	}
	return before, after
}

// reportInstanceCollision warns that served targets collapse onto one exported
// series identity. All are still served (see scrape/instance.go), and every
// other symptom (alternating `up`, false counter resets) names no pod.
func (s *Server) reportInstanceCollision(c scrape.InstanceCollision) {
	// Counted before the throttle, or the counter would move only once per
	// window.
	obs.TargetIdentityCollisions.Inc()
	if !s.allowKeyed(s.warnCollide, collisionWarnKey(c),
		"colliding-target", "collisions", maxCollisionWarnKeys) {
		return
	}
	// Bounded: a hostNetwork workload can put a member per replica per port into
	// one group, and the throttle bounds how often a line is written, not its size.
	const maxMembers = 2
	members := make([]string, 0, min(len(c.Targets), maxMembers))
	for _, ct := range c.Targets[:min(len(c.Targets), maxMembers)] {
		who := ct.Source
		if ct.Monitor != "" {
			who += " " + ct.Monitor
		}
		members = append(members, ct.URL+" ["+who+" on "+ct.Pod+"]")
	}
	if over := len(c.Targets) - len(members); over > 0 {
		members = append(members, "and "+strconv.Itoa(over)+" more targets on this identity")
	}
	s.log().Warn("two scrape targets export the same series identity; both are scraped and their samples collide",
		"job", c.Job, "instance", c.Address, "targets", strings.Join(members, ", "),
		"note", "the exported identity is the pod's workload plus host:port and does NOT include the path, so up, "+
			"scrape_duration_seconds and scrape_samples_scraped arrive once per target with one identity and one "+
			"timestamp, and any metric name the endpoints share becomes one series carrying both their values; "+
			"give the endpoints separate container ports, or drop one declaration — and where the two targets name "+
			"different pods, the two hostNetwork pods are annotated for one port on one node. Further warnings for "+
			"this configuration are suppressed for "+collisionWarnEvery.String())
}
