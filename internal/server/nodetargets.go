// SPDX-License-Identifier: MIT

package server

import (
	"net/http"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/labels"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// handleNodeTargets serves GET /v1/nodes/{node}/targets.
func (s *Server) handleNodeTargets(w http.ResponseWriter, r *http.Request) {
	if !s.requireReady(w, "") {
		return
	}
	node := r.PathValue("node")
	if s.nodeTargetsNotModified(w, r, node) {
		return
	}
	// With "memo_hit", this shows whether the memo reaches the fleet.
	obs.NodeTargetsBuilds.WithLabelValues("built").Inc()
	// Must be sampled before the derivation reads any source (targetsValidity).
	valid := s.targetsValidity(node)
	targets, built := s.nodeTargets(node)
	doc := kubemeta.NodeTargets{Node: node, Targets: targets}
	if s.cacheTTL <= 0 {
		s.writeCached(w, r, doc, false) // the plain uncached write
		return
	}
	body, etag, ok := s.encodeCached(w, doc, "node targets")
	if !ok {
		return
	}
	// Memoised before the response is written: the client may revalidate as soon
	// as it holds the ETag.
	if built {
		s.rememberNodeTargets(node, etag, valid)
	}
	s.writeCachedBody(w, r, body, etag, false)
}

// nodeTargets derives the scrape targets of every scrapeable pod on a node,
// deduped and in a deterministic order. built is false when the node has no
// pods, and such a node must not be memoised (maxNodeTargetETags).
func (s *Server) nodeTargets(node string) (targets []kubemeta.ScrapeTarget, built bool) {
	s.targetBuilds.Add(1)
	pods := s.store.PodsOnNode(node)
	targets = make([]kubemeta.ScrapeTarget, 0)
	if len(pods) == 0 { // an empty node cannot match any monitored service
		return targets, false
	}
	monitored := s.monitoredServices()
	// Taken once per request, not per pod.
	allPodMonitors := s.allPodMonitors()
	// One snapshot of the opt-in Services for the whole request: a per-pod
	// lookup would lock the index and walk the namespace's Services every time.
	optIn := optInServices(s.services.InNamespaces(podNamespaces(pods)), monitored)

	var sweep podSweep
	var matched []*services.Service
	var podMonitors []podMonitorRef
	var enr enrichCache
	var unresolved unresolvedReports
	var evals int64
	for _, np := range pods {
		if !scrape.Scrapeable(np.Pod) {
			continue // finished/deleted pods can never yield targets
		}
		// Decide before the per-pod enrichment whether anything opts the pod in.
		// matched holds only opt-in Services (optInServices).
		inNamespace := optIn[np.Pod.Namespace]
		evals += int64(len(inNamespace))
		matched = matchingServices(inNamespace, np.Pod.Labels, matched[:0])
		podAnnotated := scrape.OptedIn(np.Pod.Annotations)
		podMonitors = podMonitorsFor(np.Pod, allPodMonitors, podMonitors[:0])
		if !podAnnotated && len(matched) == 0 && len(podMonitors) == 0 {
			continue
		}
		s.enrichCached(&enr, &np.Pod, np.OwnerRefs)

		unresolved.resetPod()
		sweep.run(&targets, &np.Pod, matched, monitored, podMonitors, func(st sweepStep) {
			switch st.kind {
			case sweepServiceMonitor:
				switch {
				case !st.offer.resolved:
					// Not yet a verdict on the pod: another matched Service may
					// carry the port (a ClusterIP and a headless Service sharing
					// labels). Decided below, once every Service has offered.
					unresolved.failed(monitorEndpoint{monitor: st.monitor, endpoint: st.endpoint})
				case st.offer.merged:
					s.reportMerge(&sweep.d, "servicemonitor", st.monitor, st.offer.url, st.offer.held, st.offer.rep)
				}
			case sweepPodMonitor:
				switch {
				case !st.offer.resolved:
					// A PodMonitor selects the pod directly, so this is its verdict.
					s.noteUnresolved(&unresolved, "podmonitor", st.monitor, st.endpoint, &np.Pod)
				case st.offer.merged:
					s.reportMerge(&sweep.d, "podmonitor", st.monitor, st.offer.url, st.offer.held, st.offer.rep)
				}
			case sweepPodDoor, sweepServiceDoor:
				// A refused port is counted in targetDedup.refuse and reported per
				// pod below.
			}
		})
		// Only an endpoint that resolved through none of the matched Services leaves
		// the pod out of the list.
		for _, sme := range unresolved.pending {
			// done first: it is the cheaper test, and settles a monitor already
			// reported in this request.
			if unresolved.done("servicemonitor", sme.monitor) || unresolved.resolved(&sweep.offers, sme.endpoint) {
				continue
			}
			s.noteUnresolved(&unresolved, "servicemonitor", sme.monitor, sme.endpoint, &np.Pod)
		}
		// After every door has offered, because the ceiling binds across all of
		// them. Reported here and not in add, so /v1/explain stays read-only.
		if sweep.d.capped > 0 {
			s.reportPodCapped(&np.Pod, &sweep.d)
		}
		if len(sweep.d.trimmed) > 0 {
			s.reportViewsTrimmed(&np.Pod, &sweep.d)
		}
	}
	s.svcSelectorEvals.Add(evals)
	// PodsOnNode iterates a map and the ETag is a body hash, so an unstable
	// order would defeat every 304.
	sortTargets(targets)
	// After the sort, so one collision lists its members in the same order on
	// every request.
	for _, c := range sweep.d.inst.Collisions(targets) {
		s.reportInstanceCollision(c)
	}
	return targets, true
}

// sortTargets orders a node's target list by (URL, Monitor, Source, pod UID).
// The UID makes the order total: two hostNetwork pods can agree on the rest.
//
// It sorts an index permutation because a ScrapeTarget is over 600 bytes and
// embeds the pod document: sorting the elements directly costs a write-barriered
// move per swap, and slices.SortFunc would also copy them on every comparison.
func sortTargets(targets []kubemeta.ScrapeTarget) {
	if len(targets) < 2 {
		return
	}
	idx := make([]int32, len(targets))
	for i := range idx {
		idx[i] = int32(i)
	}
	slices.SortFunc(idx, func(a, b int32) int {
		x, y := &targets[a], &targets[b]
		if c := strings.Compare(x.URL, y.URL); c != 0 {
			return c
		}
		if c := strings.Compare(x.Monitor, y.Monitor); c != 0 {
			return c
		}
		if c := strings.Compare(x.Source, y.Source); c != 0 {
			return c
		}
		return strings.Compare(x.Pod.UID, y.Pod.UID)
	})
	permuteTargets(targets, idx)
}

// permuteTargets rewrites s so that s[i] becomes the element idx[i] named,
// following each cycle with one element of scratch. It consumes idx: visited
// slots are marked -1.
func permuteTargets(s []kubemeta.ScrapeTarget, idx []int32) {
	for i := range idx {
		if idx[i] < 0 {
			continue // already moved as part of an earlier cycle
		}
		j := int32(i)
		tmp := s[i]
		for {
			k := idx[j]
			idx[j] = -1
			if k == int32(i) {
				s[j] = tmp // the cycle closes on the element we lifted out
				break
			}
			s[j] = s[k]
			j = k
		}
	}
}

// podNamespaces lists the distinct namespaces of a node's pods.
func podNamespaces(pods []store.NodePod) []string {
	seen := make(map[string]struct{}, 8)
	out := make([]string, 0, 8)
	for _, np := range pods {
		if _, dup := seen[np.Pod.Namespace]; dup {
			continue
		}
		seen[np.Pod.Namespace] = struct{}{}
		out = append(out, np.Pod.Namespace)
	}
	return out
}

// optInServices narrows each namespace's Service snapshot to those that can opt
// a pod in: scrape-annotated, or selected by a ServiceMonitor. Without it every
// pod is matched against its namespace's whole Service population. It must
// preserve the snapshot's name order, which decides which monitor names a merged
// target and which Service donates its view.
//
// /v1/explain does not narrow: "this Service selects your pod and opts into
// nothing" is an answer it must give.
func optInServices(byNamespace map[string][]*services.Service, monitored map[string][]monitorEndpoint) map[string][]*services.Service {
	var out map[string][]*services.Service
	for ns, list := range byNamespace {
		var kept []*services.Service
		for _, svc := range list {
			if serviceOptsIn(svc, monitored) {
				kept = append(kept, svc)
			}
		}
		if len(kept) == 0 {
			continue
		}
		if out == nil {
			out = make(map[string][]*services.Service, len(byNamespace))
		}
		out[ns] = kept
	}
	return out
}

// serviceOptsIn reports whether a Service can opt a pod it selects into scraping:
// it is scrape-annotated, or a ServiceMonitor selects it.
func serviceOptsIn(svc *services.Service, monitored map[string][]monitorEndpoint) bool {
	return scrape.OptedIn(svc.Annotations) || len(monitored[svc.UID]) > 0
}

// matchingServices filters a namespace's Services down to those selecting a pod,
// appending to a caller-owned scratch slice. It keeps the snapshot's name order,
// which decides which Service a deduped target is attributed to.
func matchingServices(inNamespace []*services.Service, podLabels map[string]string, out []*services.Service) []*services.Service {
	for _, svc := range inNamespace {
		if svc.Selects(podLabels) {
			out = append(out, svc)
		}
	}
	return out
}

// serviceDoors memoises scrape.ServiceDoor per Service for one derivation. A
// pointer is a valid key because a request's Services are immutable.
type serviceDoors map[*services.Service]scrape.ServiceDoor

// targets derives the targets of pod behind svc, resolving the Service's half once.
func (m *serviceDoors) targets(pod kubemeta.Pod, svc *services.Service) []kubemeta.ScrapeTarget {
	door, ok := (*m)[svc]
	if !ok {
		door = scrape.NewServiceDoor(svc)
		if *m == nil {
			*m = make(serviceDoors, 4)
		}
		(*m)[svc] = door
	}
	return door.Targets(pod)
}

// monitorEndpoint pairs a ServiceMonitor endpoint with its monitor's name. The
// endpoint points into the immutable indexed monitor: the memo holds one pair
// per (monitor, Service, endpoint), so copies would cost tens of megabytes.
type monitorEndpoint struct {
	monitor  string
	endpoint *servicemonitors.Endpoint
}

// monitoredServices maps Service UIDs to the ServiceMonitor endpoints selecting
// them, rebuilt only when either index has changed. The result is shared and
// read-only.
func (s *Server) monitoredServices() map[string][]monitorEndpoint {
	if s.monitors == nil {
		return nil
	}
	// The tokens must be read before the build: a change landing during it then
	// causes a rebuild on the next call and is not lost.
	return s.monitoredServicesAt(s.monitors.Generation(), s.services.Generation())
}

// monitoredServicesAt is monitoredServices for a caller that sampled the two
// change tokens as monGen and svcGen; split out for tests.
func (s *Server) monitoredServicesAt(monGen, svcGen uint64) map[string][]monitorEndpoint {
	s.monMu.Lock()
	defer s.monMu.Unlock()
	// By order, not equality: tokens only advance, so a cache stamped at or past
	// the caller's sample already includes it. With equality, a caller that
	// queued behind a newer build would rebuild and stamp its older token,
	// forcing yet another rebuild.
	if !s.monValid || s.monGen < monGen || s.svcGen < svcGen {
		s.monCache = s.buildMonitoredServices()
		// Both the old stamp and this sample predate this build, so it includes
		// both. A stamp may never move backwards.
		s.monGen, s.svcGen, s.monValid = max(s.monGen, monGen), max(s.svcGen, svcGen), true
	}
	return s.monCache
}

// buildMonitoredServices resolves the monitor→services match from scratch.
//
// The Service snapshot is taken once per run of monitors sharing a namespace
// set, because services.All copies every Service and monMu is held throughout.
// A one-entry cache is enough: Index.All's (namespace, name) order puts such
// monitors next to each other in the common cases.
//
// Monitors must stay in that order: it is the order MergeMonitorEndpoint folds
// in, which decides which monitor names a merged target.
func (s *Server) buildMonitoredServices() map[string][]monitorEndpoint {
	s.monBuilds.Add(1)
	out := map[string][]monitorEndpoint{}
	var (
		runKey   []byte
		runSvcs  []*services.Service
		runValid bool
		key      []byte
	)
	for _, m := range s.monitors.All() {
		name := m.Namespace + "/" + m.Name
		namespaces := m.ServiceNamespaces()
		key = appendNamespaceSetKey(key[:0], namespaces)
		if !runValid || string(key) != string(runKey) {
			runSvcs = s.services.All(namespaces)
			runKey = append(runKey[:0], key...)
			runValid = true
		}
		for _, svc := range runSvcs {
			if !m.Selector.Matches(labels.Set(svc.Labels)) {
				continue
			}
			for i := range m.Endpoints {
				out[svc.UID] = append(out[svc.UID], monitorEndpoint{monitor: name, endpoint: &m.Endpoints[i]})
			}
		}
	}
	return out
}

// appendNamespaceSetKey renders a monitor's resolved namespace set into dst. nil
// means every namespace, so it gets its own marker: otherwise it would share a
// snapshot with a monitor that names none.
func appendNamespaceSetKey(dst []byte, namespaces []string) []byte {
	if namespaces == nil {
		return append(dst, 0x01)
	}
	dst = append(dst, 0x02)
	for _, ns := range namespaces {
		dst = append(dst, ns...)
		dst = append(dst, 0x00)
	}
	return dst
}

// podMonitorRef is one indexed PodMonitor with its "namespace/name" rendered
// once, not per (pod, monitor) pair.
type podMonitorRef struct {
	monitor *servicemonitors.PodMonitor
	name    string
	// namespaces is monitor.PodNamespaces(), resolved once because it can
	// allocate per call.
	namespaces []string
}

// allPodMonitors returns the indexed PodMonitors, rendered once per change of
// the monitor index. The result is shared and read-only.
func (s *Server) allPodMonitors() []podMonitorRef {
	if s.monitors == nil {
		return nil
	}
	// The token before the lock, as in monitoredServices.
	return s.allPodMonitorsAt(s.monitors.Generation())
}

// allPodMonitorsAt is allPodMonitors for a caller that sampled the monitor
// token as gen (see monitoredServicesAt).
func (s *Server) allPodMonitorsAt(gen uint64) []podMonitorRef {
	s.pmMu.Lock()
	defer s.pmMu.Unlock()
	// By order, as in monitoredServicesAt.
	if s.pmValid && s.pmGen >= gen {
		return s.pmCache
	}
	s.pmBuilds.Add(1)
	all := s.monitors.PodMonitors()
	out := make([]podMonitorRef, 0, len(all))
	for _, m := range all {
		out = append(out, podMonitorRef{monitor: m, name: m.Namespace + "/" + m.Name, namespaces: m.PodNamespaces()})
	}
	s.pmCache, s.pmGen, s.pmValid = out, max(s.pmGen, gen), true
	return out
}

// podMonitorsFor filters PodMonitors down to those selecting a pod, appending to
// a caller-owned scratch slice.
func podMonitorsFor(pod kubemeta.Pod, all []podMonitorRef, out []podMonitorRef) []podMonitorRef {
	for _, ref := range all {
		if ref.namespaces != nil && !slices.Contains(ref.namespaces, pod.Namespace) {
			continue
		}
		if !ref.monitor.Selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		out = append(out, ref)
	}
	return out
}
