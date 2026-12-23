// SPDX-License-Identifier: MIT

package promscrape

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// SplitterConfig re-attributes series of exposition-style targets whose
// samples describe OTHER objects — kube-state-metrics being the archetype:
// its series carry pod identity in labels (namespace/pod/uid/container), so
// they must be split into one OTLP resource per identified object instead of
// landing under the kube-state-metrics pod. Declared in the metrics config
// file:
//
//	splitters:
//	  - match:
//	      podLabels:
//	        app.kubernetes.io/name: kube-state-metrics
//	    rules:
//	      - metrics: 'kube_pod_.+'
//	        groupBy:
//	          namespace: k8s.namespace.name
//	          pod: k8s.pod.name
//	          uid: k8s.pod.uid
//	          container: k8s.container.name
//	        enrich: true
//	      - metrics: 'kube_.+_labels'
//	        groupBy:
//	          namespace: k8s.namespace.name
//
// Rules are evaluated in order per series (first metrics match wins); series
// matching no rule stay on the target's own resource. The groupBy labels move
// into the resource attributes under the mapped names; the remaining labels
// stay on the data points. datapointAttributes (default ["k8s.node.name"])
// lists resource attributes to emit on the data points instead of the resource
// — a described object's node is a property of the object, not the exporter's
// identity, so it must not become part of the resource / target_info; set it to
// [] to keep everything on the resource, or list more attributes to demote.
// With enrich, the resource is resolved through the metadata service (by
// container.id when mapped, else by k8s.namespace.name + k8s.pod.name,
// cross-checked against a mapped k8s.pod.uid) and carries the full metadata
// set; otherwise (or when resolution fails) the mapped label values are used
// as-is. A mapped container.id the store does not know yet keeps its OWN value:
// the pod is still resolved for the owner/label enrichment, but its current
// container is a DIFFERENT incarnation and is never adopted for it.
type SplitterConfig struct {
	Match SplitterMatch `json:"match"`
	Rules []SplitRule   `json:"rules"`
}

// SplitterMatch selects which scrape targets a splitter applies to. All set
// fields must match.
type SplitterMatch struct {
	// Namespace is an anchored regex on the target pod's namespace.
	Namespace string `json:"namespace,omitempty"`
	// PodName is an anchored regex on the target pod's name.
	PodName string `json:"podName,omitempty"`
	// PodLabels are exact-equality matchers on the target pod's labels.
	PodLabels map[string]string `json:"podLabels,omitempty"`
}

// SplitRule maps one family group onto per-object resources.
type SplitRule struct {
	// Metrics is an anchored regex on the series name; empty matches any.
	Metrics string `json:"metrics,omitempty"`
	// GroupBy maps series label names to resource attribute names.
	GroupBy map[string]string `json:"groupBy"`
	// DatapointAttributes lists resource attributes to emit on the data points
	// instead of the resource — a described object's node, for example, is a
	// property of the object, not the exporter's identity. nil defaults to
	// ["k8s.node.name"]; an explicit list (including []) overrides it.
	DatapointAttributes *[]string `json:"datapointAttributes,omitempty"`
	// InstancePrefix is prepended to each split resource's service.instance.id
	// (see attrs.PrefixInstance) so a described object's series don't collide
	// with its own self-scraped metrics. nil defaults to the describing
	// target's service.name (e.g. "kube-state-metrics"); "" disables it.
	// Applied after attrs.Builder.Build, so it layers on top of (rather than
	// replaces) a resourceAttributes instancePrefix the pipeline already
	// applied: "<ruleprefix>-<pipelineprefix>-<instance>".
	InstancePrefix *string `json:"instancePrefix,omitempty"`
	// DropLabels is an anchored regex on series label names; matching labels
	// are omitted from the data points (e.g. 'label_.+' to strip the object's
	// Kubernetes labels off kube_.+_labels series once grouped).
	DropLabels string `json:"dropLabels,omitempty"`
	// Attributes are set on the split resource only where absent — fallbacks
	// for what neither groupBy nor enrichment provided (e.g. a service.name
	// for label-derived resources).
	Attributes map[string]string `json:"attributes,omitempty"`
	// Enrich resolves the identified pod/container through the metadata
	// service.
	Enrich bool `json:"enrich,omitempty"`
}

// Splitter is a compiled SplitterConfig.
type Splitter struct {
	matchNS   *regexp.Regexp
	matchName *regexp.Regexp
	podLabels map[string]string
	rules     []compiledSplitRule
}

type compiledSplitRule struct {
	metrics *regexp.Regexp // nil matches any
	// keyPrefix is the rule's identity in the resource key; see appendRouteKey.
	keyPrefix string
	groupBy   []groupMapping // sorted by label for deterministic keys
	// slotAttrs names each distinct groupBy attribute by its slot (see
	// groupMapping.slot).
	slotAttrs      []string
	datapointAttr  []string          // resource attrs moved onto the data points
	instancePrefix *string           // nil = default to the target's service.name
	dropLabels     *regexp.Regexp    // data-point labels to omit; nil keeps all
	attributes     map[string]string // set-if-absent resource attributes
	enrich         bool
}

var defaultDatapointAttrs = []string{"k8s.node.name"}

type groupMapping struct {
	label, attr string
	// slot indexes the per-ATTRIBUTE value vector (splitBatcher.vals). Several
	// labels may map to one attribute (namespace and exported_namespace), so
	// keying on per-label values would give one object several identical
	// resources, i.e. duplicate series.
	slot int
	// normalize applies kubemeta.NormalizeContainerID before keying, so that
	// "containerd://<id>" and "<id>" share one resource.
	normalize bool
}

func NewSplitters(cfgs []SplitterConfig) ([]*Splitter, error) {
	var out []*Splitter
	for i, cfg := range cfgs {
		sp := &Splitter{podLabels: cfg.Match.PodLabels}
		var err error
		if cfg.Match.Namespace != "" {
			if sp.matchNS, err = compileAnchored(cfg.Match.Namespace); err != nil {
				return nil, fmt.Errorf("splitter %d namespace: %w", i, err)
			}
		}
		if cfg.Match.PodName != "" {
			if sp.matchName, err = compileAnchored(cfg.Match.PodName); err != nil {
				return nil, fmt.Errorf("splitter %d podName: %w", i, err)
			}
		}
		if sp.matchNS == nil && sp.matchName == nil && len(sp.podLabels) == 0 {
			return nil, fmt.Errorf("splitter %d: empty match would apply to every target", i)
		}
		if len(cfg.Rules) == 0 {
			return nil, fmt.Errorf("splitter %d: no rules", i)
		}
		for j, r := range cfg.Rules {
			cr := compiledSplitRule{keyPrefix: strconv.Itoa(j) + "\x00"}
			if r.Metrics != "" {
				if cr.metrics, err = compileAnchored(r.Metrics); err != nil {
					return nil, fmt.Errorf("splitter %d rule %d metrics: %w", i, j, err)
				}
			}
			if len(r.GroupBy) == 0 {
				return nil, fmt.Errorf("splitter %d rule %d: empty groupBy", i, j)
			}
			labels := make([]string, 0, len(r.GroupBy))
			for label := range r.GroupBy {
				labels = append(labels, label)
			}
			slices.Sort(labels)
			slotOf := make(map[string]int, len(labels))
			for _, label := range labels {
				attr := r.GroupBy[label]
				// putSplitLabels strips the grouped label from the points, so an
				// empty attribute name would lose its value. Refused here so that
				// -check-config catches the typo.
				if attr == "" {
					return nil, fmt.Errorf("splitter %d rule %d groupBy %q: empty attribute name", i, j, label)
				}
				slot, seen := slotOf[attr]
				if !seen {
					slot = len(slotOf)
					slotOf[attr] = slot
					cr.slotAttrs = append(cr.slotAttrs, attr)
				}
				cr.groupBy = append(cr.groupBy, groupMapping{
					label: label, attr: attr,
					slot: slot, normalize: attr == "container.id",
				})
			}
			cr.datapointAttr = defaultDatapointAttrs
			if r.DatapointAttributes != nil {
				cr.datapointAttr = *r.DatapointAttributes
			}
			cr.instancePrefix = r.InstancePrefix
			if r.DropLabels != "" {
				if cr.dropLabels, err = compileAnchored(r.DropLabels); err != nil {
					return nil, fmt.Errorf("splitter %d rule %d dropLabels: %w", i, j, err)
				}
			}
			cr.attributes = r.Attributes
			cr.enrich = r.Enrich
			sp.rules = append(sp.rules, cr)
		}
		out = append(out, sp)
	}
	return out, nil
}

func (sp *Splitter) matches(pod kubemeta.Pod) bool {
	if sp.matchNS != nil && !sp.matchNS.MatchString(pod.Namespace) {
		return false
	}
	if sp.matchName != nil && !sp.matchName.MatchString(pod.Name) {
		return false
	}
	for k, v := range sp.podLabels {
		// Selector semantics: the key must be present. A bare index would let
		// an empty value match every pod lacking the label.
		got, ok := pod.Labels[k]
		if !ok || got != v {
			return false
		}
	}
	return true
}

// ruleFor returns the first rule matching a series name, nil if none.
func (sp *Splitter) ruleFor(name string) *compiledSplitRule {
	for i := range sp.rules {
		if sp.rules[i].metrics == nil || sp.rules[i].metrics.MatchString(name) {
			return &sp.rules[i]
		}
	}
	return nil
}

// splitterFor returns the first configured splitter matching a target.
func (s *Scraper) splitterFor(pod kubemeta.Pod) *Splitter {
	for _, sp := range s.cfg.Splitters {
		if sp.matches(pod) {
			return sp
		}
	}
	return nil
}
