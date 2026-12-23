// SPDX-License-Identifier: MIT

package tailer

// Per-workload log configuration via a pod annotation, parsed once per file at
// resolve time.

import (
	"encoding/json"
	"fmt"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// LogAnnotation is the pod annotation carrying per-workload log config, one
// JSON object:
//
//	kubescrape.io/logs: |
//	  {"exclude": false, "multiline": true, "serviceName": "checkout",
//	   "attributes": {"team": "payments"},
//	   "rules": [{"action": "drop", "matchRegexp": ["level=debug"]}]}
const LogAnnotation = "kubescrape.io/logs"

// podLogConfig is the parsed annotation.
type podLogConfig struct {
	// Exclude skips this pod's log files entirely.
	Exclude bool `json:"exclude,omitempty"`
	// Multiline overrides the source's stack-trace joining for this pod.
	Multiline *bool `json:"multiline,omitempty"`
	// ServiceName overrides the derived service.name resource attribute.
	ServiceName string `json:"serviceName,omitempty"`
	// Attributes are additional resource attributes, overwriting others except
	// the reserved ones (reservedAttr).
	Attributes map[string]string `json:"attributes,omitempty"`
	// Rules are evaluated BEFORE the global logs.rules: a drop is final, a keep
	// still passes through the global chain.
	Rules []logline.LineRule `json:"rules,omitempty"`
}

// Bounds on what one pod may ask the agent to do per line. Any workload author
// controls the annotation, and its rules run on the SINGLE sweep goroutine that
// serves the whole node, so costly regexes would stall every other pod's logs.
const (
	maxPodRules         = 16
	maxPodSelectors     = 16
	maxPodPatternLength = 512
)

// parsePodLogConfig parses the annotation value and compiles its rules.
func parsePodLogConfig(raw string) (*podLogConfig, *logline.LineFilter, error) {
	var cfg podLogConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, nil, fmt.Errorf("parsing %s annotation: %w", LogAnnotation, err)
	}
	if n := len(cfg.Rules); n > maxPodRules {
		return nil, nil, fmt.Errorf("%s: %d rules exceeds the per-pod maximum of %d", LogAnnotation, n, maxPodRules)
	}
	for i, r := range cfg.Rules {
		if n := len(r.Match) + len(r.MatchRegexp); n > maxPodSelectors {
			return nil, nil, fmt.Errorf("%s: rule %d has %d selectors, exceeding the per-rule maximum of %d",
				LogAnnotation, i, n, maxPodSelectors)
		}
		for _, p := range r.MatchRegexp {
			if len(p) > maxPodPatternLength {
				return nil, nil, fmt.Errorf("%s: rule %d has a %d-byte regex, exceeding the maximum of %d",
					LogAnnotation, i, len(p), maxPodPatternLength)
			}
		}
	}
	var rules *logline.LineFilter
	if len(cfg.Rules) > 0 {
		var err error
		if rules, err = logline.NewLineFilter(cfg.Rules); err != nil {
			return nil, nil, fmt.Errorf("compiling %s rules: %w", LogAnnotation, err)
		}
	}
	return &cfg, rules, nil
}

// rejectPodConfig records a pod log annotation the file cannot honour. It is kept
// on the file for /debug/tailer, because the Warn lands on one node only.
func (t *Tailer) rejectPodConfig(f *file, err error) {
	f.podConfigErr = err.Error()
	obs.LogPodConfigInvalid.Inc()
	t.log.Warn("ignoring unusable pod log annotation", "path", f.path, "annotation", LogAnnotation, "error", err)
}

// applyPodConfig applies the pod's annotation to a freshly resolved file. An
// unusable annotation must not lose logs: it is reported and ignored.
func (t *Tailer) applyPodConfig(f *file, annotations map[string]string) {
	raw, ok := annotations[LogAnnotation]
	if !ok || raw == "" {
		if kubemeta.AnnotationWasOmitted(annotations, LogAnnotation) {
			// Omitted for size, which would otherwise read as "no log config" and
			// silently ignore the pod's opt-out and drop rules.
			t.rejectPodConfig(f, fmt.Errorf("the metadata service omitted the %s annotation for size "+
				"(a value over %d bytes, or the pod's %d-byte annotation budget spent; the pod's %s annotation names it)",
				LogAnnotation, kubemeta.MaxAnnotationValueBytes, kubemeta.MaxAnnotationBytes, kubemeta.OmittedAnnotation))
		}
		return
	}
	cfg, rules, err := parsePodLogConfig(raw)
	if err != nil {
		t.rejectPodConfig(f, err)
		return
	}
	f.podConfigErr = ""
	if cfg.Exclude {
		f.excluded = true
		t.log.Info("pod opted out of log collection", "path", f.path)
		return
	}
	f.podRules = rules
	if cfg.Multiline != nil && *cfg.Multiline != f.source.multiline {
		// The pipeline was built at discovery from the source default. Rebuilding
		// is safe because nothing is fed before resolution.
		f.multiline = cfg.Multiline
		t.newPipeline(f)
	}
	// Vet once, here, and keep only the result: buildResource re-applies it on
	// every render, where vetting would re-count and re-warn each time.
	f.podService = cfg.ServiceName
	f.podAttrs = nil
	for k, v := range cfg.Attributes {
		if reservedAttr(k) {
			obs.LogPodAttrsRefused.WithLabelValues(k).Inc()
			t.log.Warn("refusing a reserved pod-annotation attribute",
				"path", f.path, "key", k, "value", v, "annotation", LogAnnotation)
			continue
		}
		if f.podAttrs == nil {
			f.podAttrs = make(map[string]string, len(cfg.Attributes))
		}
		f.podAttrs[k] = v
	}
	f.applyPodResource(t.cfg.Attrs)
}

// applyPodResource stamps the pod annotation's vetted overrides onto the file's
// resource. They land last among the writers, but the operator's
// resourceAttributes filter runs after them: the annotation is TENANT-authored and
// must not export keys the operator drops.
func (f *file) applyPodResource(b *attrs.Builder) {
	if f.podService == "" && len(f.podAttrs) == 0 {
		return
	}
	a := f.resource.Attributes()
	if f.podService != "" {
		a.PutStr("service.name", f.podService)
	}
	for k, v := range f.podAttrs {
		a.PutStr(k, v)
	}
	b.FilterResource(f.resource)
}

// reservedAttr reports whether a pod annotation may NOT set this resource
// attribute. Both sets are security boundaries:
//
//   - attrs.ReservedIdentity: forging Kubernetes identity steers a pod's
//     telemetry to another tenant's route, or forges series identity.
//   - attrs.ReservedPlumbing: the router honours kubescrape's own route marker
//     before the namespace globs, so a copy steers logs to any route and its
//     tenant headers.
func reservedAttr(k string) bool {
	return attrs.ReservedIdentity(k) || attrs.ReservedPlumbing(k)
}
