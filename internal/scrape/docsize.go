// SPDX-License-Identifier: MIT

package scrape

import "github.com/JohanLindvall/kubescrape/pkg/kubemeta"

// MaxTargetBytesPerPod bounds the bytes one pod's scrape targets may add to the
// /v1/nodes/{node}/targets document. Every target embeds the whole pod document,
// so without it one pod with large labels and 16 ports makes this service
// marshal megabytes on every rebuild. It is enforced where targets accumulate
// (server.targetDedup.add), so it covers every source of targets. A new target field
// must be charged in TargetOwnBytes, or it escapes the budget.
//
// A pod's first target is unconditional: refusing it would stop scraping a
// workload with large but honest metadata. Merges into a held target are charged
// but not refused, except that an oversized Service view is reduced to its identity.
//
// A refused target is not scraped, so it must be counted (obs.ScrapeTargetsCapped)
// and named by /v1/explain (SizeCeilingNote).
const MaxTargetBytesPerPod = 256 << 10

// The other ceilings on this path remain necessary beside the byte budget:
//
//   - MaxPortsPerPod: a pod with a tiny document would otherwise fit hundreds of
//     targets in the budget, each a scrape the agent schedules.
//   - MaxTargetPathBytes and servicemonitors.enforceFieldBounds: they name the
//     offending field, and they bind on a pod's first target, which this budget
//     never refuses.
//   - The merged-chain bounds and MaxContributorsPerTarget: this budget charges a
//     merge's growth but cannot refuse it.
//
// Accepted residual: the response is at least one pod document per scrapeable
// pod. Annotations and owner count in it are bounded at the source
// (kubemeta.MaxAnnotationValueBytes, kubemeta.MaxAnnotationBytes,
// owners.MaxOwners), but labels are not: Service and PodMonitor selectors match
// on them, so refusing one could change what is scraped. A pod, owner or
// namespace can therefore still carry labels up to the API server's object size
// limit, and this budget only stops them being multiplied by the pod's targets.

// jsonMemberOverhead is what one JSON member costs beyond its key and value: two
// quote pairs, a colon and a comma.
const jsonMemberOverhead = 6

// The size of each document's input-independent parts: member names, timestamps,
// booleans and numbers. Each must over-estimate the empty document.
const (
	podFixedBytes       = 512
	containerFixedBytes = 288
	ownerFixedBytes     = 128
	portFixedBytes      = 64
	targetFixedBytes    = 448
	serviceFixedBytes   = 96
	relabelFixedBytes   = 64
)

// PodDocBytes estimates the marshalled size of one pod document, which
// MaxTargetBytesPerPod charges per target. It is an estimate because marshalling
// would allocate the whole document for every pod on every derivation.
//
// It over-estimates unless strings need JSON escaping, which can make the real
// size up to 6 times larger; the ceiling is that much looser there.
//
// Every string-bearing field of kubemeta.Pod must be charged here.
func PodDocBytes(p *kubemeta.Pod) int {
	n := podFixedBytes +
		len(p.Name) + len(p.Namespace) + len(p.UID) + len(p.NodeName) +
		len(p.PodIP) + len(p.HostIP) + len(p.Phase)
	for _, ip := range p.PodIPs {
		n += len(ip) + 3 // "ip",
	}
	n += stringMapBytes(p.Labels) + stringMapBytes(p.Annotations)
	// Covered by podFixedBytes. Named here for TestDocSizeChargesEveryField.
	_ = p.OwnersOmitted
	if m := p.NamespaceMetadata; m != nil {
		n += objectMetaBytes(m)
	}
	for i := range p.Owners {
		o := &p.Owners[i]
		n += ownerFixedBytes + len(o.APIVersion) + len(o.Kind) + len(o.Name) + len(o.UID) +
			stringMapBytes(o.Labels) + stringMapBytes(o.Annotations)
	}
	for i := range p.Containers {
		c := &p.Containers[i]
		n += containerFixedBytes + len(c.Name) + len(c.Type) + len(c.ID) + len(c.RuntimeID) +
			len(c.Image) + len(c.ImageID) + len(c.State) + len(c.WaitingReason)
		for j := range c.Ports {
			n += portFixedBytes + len(c.Ports[j].Name) + len(c.Ports[j].Protocol)
		}
	}
	return n
}

// TargetDocBytes estimates the marshalled size of one whole ScrapeTarget.
// podBytes is PodDocBytes for its pod, passed in so it is measured once per pod.
func TargetDocBytes(t *kubemeta.ScrapeTarget, podBytes int) int {
	return podBytes + TargetOwnBytes(t)
}

// TargetOwnBytes estimates the marshalled size of a ScrapeTarget without its
// embedded pod. Every string-bearing field must be charged here.
func TargetOwnBytes(t *kubemeta.ScrapeTarget) int {
	n := targetFixedBytes +
		len(t.URL) + len(t.Scheme) + len(t.Address) + len(t.Path) + len(t.Source) +
		len(t.Monitor) + len(t.AuthSecret) + len(t.BasicAuthUser) + len(t.BasicAuthPass) +
		len(t.AuthType) + len(t.AuthCredentials) + len(t.TLSCA) + len(t.TLSCert) +
		len(t.TLSKey) + len(t.TLSServerName) + len(t.Interval) + len(t.ScrapeTimeout)
	for _, m := range t.Monitors {
		n += len(m) + 3
	}
	for i := range t.MetricRelabelings {
		r := &t.MetricRelabelings[i]
		n += relabelFixedBytes + len(r.Action) + len(r.Regex)
		for _, l := range r.SourceLabels {
			n += len(l) + 3
		}
	}
	return n + ServiceViewBytes(t.Service)
}

// ServiceViewBytes estimates the marshalled size of a target's Service view, 0
// for none. The server needs it apart from the rest because the view's labels
// have no ceiling of their own.
func ServiceViewBytes(s *kubemeta.Service) int {
	if s == nil {
		return 0
	}
	return serviceFixedBytes + len(s.Name) + len(s.Namespace) + len(s.UID) +
		stringMapBytes(s.Labels) + stringMapBytes(s.Annotations)
}

// ServiceIdentityView reduces a Service view to name, namespace and UID, for a
// target whose full view does not fit the byte budget. That keeps
// k8s.service.name and k8s.service.uid; a resource-attribute template reading
// .Service.Labels sees none.
func ServiceIdentityView(s *kubemeta.Service) *kubemeta.Service {
	if s == nil {
		return nil
	}
	return &kubemeta.Service{Name: s.Name, Namespace: s.Namespace, UID: s.UID}
}

// objectMetaBytes is the namespace-metadata half of a pod document.
func objectMetaBytes(m *kubemeta.ObjectMeta) int {
	return jsonMemberOverhead + len("namespaceMetadata") + len(`{"uid":""}`) + len(m.UID) +
		stringMapBytes(m.Labels) + stringMapBytes(m.Annotations)
}

// stringMapBytes estimates the marshalled size of a labels/annotations map.
func stringMapBytes(m map[string]string) int {
	if len(m) == 0 {
		return 0
	}
	n := jsonMemberOverhead + len("annotations") + 2 // the member itself, and {}
	for k, v := range m {
		n += len(k) + len(v) + jsonMemberOverhead
	}
	return n
}
