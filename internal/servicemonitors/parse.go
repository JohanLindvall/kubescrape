// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"encoding/json"
	"fmt"
	"maps"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GVR is the ServiceMonitor resource.
var GVR = schema.GroupVersionResource{
	Group:    "monitoring.coreos.com",
	Version:  "v1",
	Resource: "servicemonitors",
}

// Monitor is one parsed ServiceMonitor: Selector selects SERVICES by label and
// an endpoint's Port names a Service port.
type Monitor struct{ monitorBase }

// ServiceNamespaces returns the namespaces the monitor selects Services in;
// nil means all.
func (m *Monitor) ServiceNamespaces() []string { return m.namespaces() }

// namespaceSelector is the CRD's namespaceSelector clause.
type namespaceSelector struct {
	Any        bool     `json:"any"`
	MatchNames []string `json:"matchNames"`
}

// resolve returns the namespaces the selector covers for a monitor living in
// ownNS: nil for all, else matchNames, else ownNS (the CRD default).
func (s namespaceSelector) resolve(ownNS string) []string {
	if s.Any {
		return nil
	}
	if len(s.MatchNames) > 0 {
		return s.MatchNames
	}
	return []string{ownNS}
}

// specLimits are the monitor-level fields kubescrape does not interpret, parsed
// only to be reported.
type specLimits struct {
	SampleLimit           *uint64         `json:"sampleLimit"`
	TargetLimit           *uint64         `json:"targetLimit"`
	LabelLimit            *uint64         `json:"labelLimit"`
	LabelNameLengthLimit  *uint64         `json:"labelNameLengthLimit"`
	LabelValueLengthLimit *uint64         `json:"labelValueLengthLimit"`
	KeepDroppedTargets    *uint64         `json:"keepDroppedTargets"`
	JobLabel              string          `json:"jobLabel"`
	TargetLabels          []string        `json:"targetLabels"`
	PodTargetLabels       []string        `json:"podTargetLabels"`
	BodySizeLimit         string          `json:"bodySizeLimit"`
	AttachMetadata        *map[string]any `json:"attachMetadata"`
	ScrapeClass           string          `json:"scrapeClass"`
	// The agent negotiates its own Accept header, so pinning a protocol here
	// has no effect.
	ScrapeProtocols                []string        `json:"scrapeProtocols"`
	FallbackScrapeProtocol         string          `json:"fallbackScrapeProtocol"`
	SelectorMechanism              string          `json:"selectorMechanism"`
	NativeHistogramBucketLimit     *uint64         `json:"nativeHistogramBucketLimit"`
	NativeHistogramMinBucketFactor json.RawMessage `json:"nativeHistogramMinBucketFactor"`
	ConvertClassicHistogramsToNHCB *bool           `json:"convertClassicHistogramsToNHCB"`
	ScrapeClassicHistograms        *bool           `json:"scrapeClassicHistograms"`
}

// ignored lists the monitor-level fields that are set but not interpreted.
func (s specLimits) ignored() []string {
	var out []string
	add := func(name string, set bool) {
		if set {
			out = append(out, name)
		}
	}
	add("sampleLimit", s.SampleLimit != nil)
	add("targetLimit", s.TargetLimit != nil)
	add("labelLimit", s.LabelLimit != nil)
	add("labelNameLengthLimit", s.LabelNameLengthLimit != nil)
	add("labelValueLengthLimit", s.LabelValueLengthLimit != nil)
	add("keepDroppedTargets", s.KeepDroppedTargets != nil)
	add("jobLabel", s.JobLabel != "")
	add("targetLabels", len(s.TargetLabels) > 0)
	add("podTargetLabels", len(s.PodTargetLabels) > 0)
	add("bodySizeLimit", s.BodySizeLimit != "")
	add("attachMetadata", s.AttachMetadata != nil)
	add("scrapeClass", s.ScrapeClass != "")
	add("scrapeProtocols", len(s.ScrapeProtocols) > 0)
	add("fallbackScrapeProtocol", s.FallbackScrapeProtocol != "")
	add("selectorMechanism", s.SelectorMechanism != "")
	add("nativeHistogramBucketLimit", s.NativeHistogramBucketLimit != nil)
	add("nativeHistogramMinBucketFactor", len(s.NativeHistogramMinBucketFactor) > 0)
	add("convertClassicHistogramsToNHCB", s.ConvertClassicHistogramsToNHCB != nil)
	add("scrapeClassicHistograms", s.ScrapeClassicHistograms != nil)
	return out
}

// smSpec mirrors the ServiceMonitor spec fields we interpret.
type smSpec struct {
	Selector          metav1.LabelSelector `json:"selector"`
	NamespaceSelector namespaceSelector    `json:"namespaceSelector"`
	Endpoints         []endpointSpec       `json:"endpoints"`
	specLimits        `json:",inline"`
}

func (s *smSpec) labelSelector() *metav1.LabelSelector { return &s.Selector }
func (s *smSpec) nsSelector() namespaceSelector        { return s.NamespaceSelector }
func (s *smSpec) endpointSpecs() []endpointSpec        { return s.Endpoints }
func (s *smSpec) endpointsField() string               { return "endpoints" }
func (s *smSpec) monitorIgnored() []string             { return s.ignored() }

// monitorSpec is what parseMonitorSpec needs from a kind's decoded spec.
type monitorSpec interface {
	labelSelector() *metav1.LabelSelector
	nsSelector() namespaceSelector
	endpointSpecs() []endpointSpec
	// endpointsField is the CRD's own name for that list, which the two kinds
	// spell differently.
	endpointsField() string
	monitorIgnored() []string
}

// monitorBase is the parsed record both kinds embed.
type monitorBase struct {
	Namespace string
	Name      string
	// Selector selects Services (ServiceMonitor) or pods (PodMonitor) by label.
	Selector  labels.Selector
	Endpoints []Endpoint
	nsSel     namespaceSelector
	// resourceVersion lets upsertMonitor tell a re-delivery from a real update.
	resourceVersion string
}

func (b *monitorBase) version() string { return b.resourceVersion }

// namespaces returns the namespaces the monitor selects in; nil means all.
func (b *monitorBase) namespaces() []string { return b.nsSel.resolve(b.Namespace) }

// key is the (namespace, name) pair sortedMonitors orders by.
func (b *monitorBase) key() (namespace, name string) { return b.Namespace, b.Name }

// maxEndpointsPerMonitor bounds the endpoint list, which any namespace-scoped
// tenant can write. The bounds on each endpoint do not bound the list: a CR
// within etcd's object limit can carry 100,000 endpoints. They are retained in
// the index (~38 MB), multiplied by every matched Service in the server's
// monitor→services memo, and walked per pod on each node-targets derivation,
// slowly enough to time out agents' targets polls.
//
// The prefix is kept and the tail refused and reported, because rejecting the
// CR would drop the targets of its earlier endpoints. The informer's cached
// copy of the whole CR is not bounded by this.
const maxEndpointsPerMonitor = 128

// Ceilings on a monitor's label selector and namespaceSelector. Both are
// tenant-authored, unbounded upstream, and matched per Service or per pod on
// hot paths: ~25,000 requirements cost ~0.7 ms per match.
//
// Over any ceiling the MONITOR is refused, never trimmed like the endpoint
// list: dropping a selector requirement widens what the monitor selects.
// apimachinery bounds the length of label keys and values but not of matchNames
// entries, hence maxSelectorNameBytes (a DNS-1123 label).
const (
	maxSelectorTerms      = 64
	maxSelectorValues     = 1024
	maxSelectorNamespaces = 1024
	maxSelectorNameBytes  = 63
)

// checkSelectorBounds refuses a spec whose selectors are over the ceilings. Run
// it BEFORE metav1.LabelSelectorAsSelector, which allocates and sorts per term.
func checkSelectorBounds(sel *metav1.LabelSelector, nss namespaceSelector) error {
	if n := len(sel.MatchLabels) + len(sel.MatchExpressions); n > maxSelectorTerms {
		return fmt.Errorf("selector has %d matchLabels+matchExpressions terms, over the limit of %d", n, maxSelectorTerms)
	}
	values := 0
	for _, e := range sel.MatchExpressions {
		values += len(e.Values)
	}
	if values > maxSelectorValues {
		return fmt.Errorf("selector.matchExpressions carry %d values, over the limit of %d", values, maxSelectorValues)
	}
	if n := len(nss.MatchNames); n > maxSelectorNamespaces {
		return fmt.Errorf("namespaceSelector.matchNames has %d entries, over the limit of %d", n, maxSelectorNamespaces)
	}
	for _, ns := range nss.MatchNames {
		if len(ns) > maxSelectorNameBytes {
			return fmt.Errorf("namespaceSelector.matchNames has a %d-byte entry, longer than any namespace name (%d)",
				len(ns), maxSelectorNameBytes)
		}
	}
	return nil
}

// parseMonitorSpec parses either monitor kind. Its namespaceSecretRefs call is
// a security boundary: it confines a monitor to secrets in its own namespace,
// and so bounds what /v1/scrape-auth serves.
func parseMonitorSpec(u *unstructured.Unstructured, kind string, spec monitorSpec) (monitorBase, error) {
	var b monitorBase
	specRaw, ok := u.Object["spec"].(map[string]any)
	if !ok {
		return b, fmt.Errorf("%s %s/%s: no spec", kind, u.GetNamespace(), u.GetName())
	}
	// Cut the list BEFORE the typed decode, which costs 37 MB per delivery for
	// a 100,000-endpoint CR. The map is the INFORMER's, so clone it rather than
	// write to it. The full slice expression matters: apimachinery sizes its
	// destination by cap.
	field := spec.endpointsField()
	capped := false
	if raw, ok := specRaw[field].([]any); ok && len(raw) > maxEndpointsPerMonitor {
		specRaw = maps.Clone(specRaw)
		specRaw[field] = raw[:maxEndpointsPerMonitor:maxEndpointsPerMonitor]
		capped = true
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(specRaw, spec); err != nil {
		return b, fmt.Errorf("%s %s/%s: %w", kind, u.GetNamespace(), u.GetName(), err)
	}
	nss := spec.nsSelector()
	if err := checkSelectorBounds(spec.labelSelector(), nss); err != nil {
		return b, fmt.Errorf("%s %s/%s: %w", kind, u.GetNamespace(), u.GetName(), err)
	}
	sel, err := metav1.LabelSelectorAsSelector(spec.labelSelector())
	if err != nil {
		return b, fmt.Errorf("%s %s/%s selector: %w", kind, u.GetNamespace(), u.GetName(), err)
	}
	b = monitorBase{
		Namespace:       u.GetNamespace(),
		Name:            u.GetName(),
		Selector:        sel,
		nsSel:           nss,
		resourceVersion: u.GetResourceVersion(),
	}
	specIgnored := spec.monitorIgnored()
	eps := spec.endpointSpecs()
	if len(eps) > maxEndpointsPerMonitor {
		// For a hand-built object whose list is not a []any.
		eps = eps[:maxEndpointsPerMonitor]
		capped = true
	}
	if capped {
		specIgnored = append(specIgnored, field+cappedSuffix)
	}
	for _, ep := range eps {
		e := ep.toEndpoint()
		// Monitor-level entries ride on every endpoint; IgnoredFields dedupes
		// them.
		e.Ignored = append(e.Ignored, specIgnored...)
		e.namespaceSecretRefs(b.Namespace)
		b.Endpoints = append(b.Endpoints, e)
	}
	return b, nil
}

// Parse converts an unstructured ServiceMonitor.
func Parse(u *unstructured.Unstructured) (*Monitor, error) {
	b, err := parseMonitorSpec(u, "servicemonitor", &smSpec{})
	if err != nil {
		return nil, err
	}
	return &Monitor{b}, nil
}
