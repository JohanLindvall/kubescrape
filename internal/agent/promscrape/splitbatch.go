// SPDX-License-Identifier: MIT

package promscrape

// The split batcher: the per-scrape runtime of a Splitter (split.go). Series a
// rule matches go to a resource for the object they DESCRIBE; the rest stay on
// the target's own resource.

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// splitBatcher implements chunker for a split target.
type splitBatcher struct {
	s        *Scraper
	ctx      context.Context
	target   kubemeta.ScrapeTarget
	sp       *Splitter
	startTS  pcommon.Timestamp
	scrapeTS pcommon.Timestamp

	// defaultPrefix is the describing target's own service.name, the split
	// resources' instance prefix unless a rule overrides it.
	defaultPrefix string

	md     pmetric.Metrics
	scopes map[string]splitDest
	byKey  map[string]pmetric.Metric
	points int
	bytes  int
	// keyBuf is the scratch buffer for keys; probe with map[string(keyBuf)],
	// which does not allocate. A kube-state-metrics exposition is family-major,
	// so the memos below miss on every row and this is the hot path.
	keyBuf []byte

	// Last-seen memos for consecutive samples of one object and family.
	vals        []string // route scratch: one effective groupBy value per attr slot
	lastVals    []string // previous sample's per-slot values
	lastRule    *compiledSplitRule
	lastDest    splitDest
	lastRouteOK bool
	lastMName   string
	lastM       pmetric.Metric
	lastMOK     bool

	// Per-scrape regex memos, pure mappings that survive reset(): the first
	// matching rule per family name, and the dropLabels verdict per rule and
	// label name.
	ruleMemo map[string]*compiledSplitRule
	dropMemo map[dropKey]bool
	// budget bounds the key text both memos retain (see maxMemoBytes).
	budget memoBudget
}

type dropKey struct {
	rule *compiledSplitRule
	name string
}

// splitDest is one resource's scope plus the attributes moved off that resource
// onto every one of its data points (rule.datapointAttr).
type splitDest struct {
	sm pmetric.ScopeMetrics
	// dp must be charged to the batch estimate (labelBytes) with every point it
	// is written onto: the resource is charged after removing these and the
	// per-point estimators only measure the sample's own labels.
	dp []Label
}

func newSplitBatcher(ctx context.Context, s *Scraper, t kubemeta.ScrapeTarget, sp *Splitter, scrape time.Time) *splitBatcher {
	b := &splitBatcher{
		s: s, ctx: ctx, target: t, sp: sp,
		defaultPrefix: attrs.ServiceName(t.Pod),
		startTS:       pcommon.NewTimestampFromTime(s.cfg.StartTime),
		scrapeTS:      pcommon.NewTimestampFromTime(scrape),
		ruleMemo:      make(map[string]*compiledSplitRule, 64),
		dropMemo:      make(map[dropKey]bool, 64),
	}
	b.reset()
	return b
}

func (b *splitBatcher) reset() {
	b.md = pmetric.NewMetrics()
	if b.scopes == nil {
		b.scopes = make(map[string]splitDest)
		b.byKey = make(map[string]pmetric.Metric)
	} else {
		clear(b.scopes)
		clear(b.byKey)
	}
	b.points = 0
	b.bytes = 0
	// The memoized handles point into the previous batch's payload.
	b.lastRouteOK = false
	b.lastMOK = false
}

func (b *splitBatcher) take() pmetric.Metrics {
	md := b.md
	b.reset()
	return md
}

func (b *splitBatcher) count() int { return b.points }
func (b *splitBatcher) size() int  { return b.bytes }

// appendRouteKey appends the current sample's resource key to buf, a scratch
// buffer: the rule's identity plus the groupBy values in b.vals. The rule is
// part of it so that two rules do not merge objects whose values collide
// (kube_pod_info{pod="x"} vs kube_node_info{node="x"}).
func (b *splitBatcher) appendRouteKey(buf []byte, rule *compiledSplitRule) []byte {
	if rule == nil {
		return append(buf, "self"...)
	}
	buf = append(buf, rule.keyPrefix...)
	for _, v := range b.vals {
		buf = appendLP(buf, v)
	}
	return buf
}

// route returns the destination and the rule for one series (rule nil for the
// target's own resource), and whether it is the same destination the previous
// call resolved.
func (b *splitBatcher) route(name string, labels []Label) (splitDest, *compiledSplitRule, bool) {
	rule, ok := b.ruleMemo[name]
	if !ok {
		rule = b.sp.ruleFor(name)
		if b.budget.admit(len(b.ruleMemo), maxTrackedFamilies, len(name)) {
			b.ruleMemo[name] = rule
		}
	}
	b.vals = b.vals[:0]
	if rule != nil {
		// One effective value per attribute slot: the last non-empty label in
		// sorted-label order. Coalesce only here: fillSplitResource renders this
		// same vector, so the key and the resource cannot disagree.
		for range rule.slotAttrs {
			b.vals = append(b.vals, "")
		}
		for _, g := range rule.groupBy {
			v := labelValue(labels, g.label)
			if g.normalize {
				v = kubemeta.NormalizeContainerID(v)
			}
			if v != "" {
				b.vals[g.slot] = v
			}
		}
	}
	if b.lastRouteOK && rule == b.lastRule && slices.Equal(b.vals, b.lastVals) {
		return b.lastDest, rule, true
	}

	b.keyBuf = b.appendRouteKey(b.keyBuf[:0], rule)
	dest, ok := b.scopes[string(b.keyBuf)] // no alloc: map read elides the copy
	if !ok {
		key := string(b.keyBuf)
		rm := b.md.ResourceMetrics().AppendEmpty()
		if rule == nil {
			b.fillSelfResource(rm.Resource())
		} else {
			// b.vals must still hold this sample's vector here.
			b.fillSplitResource(rm.Resource(), rule, b.vals)
			// Configured attributes (default k8s.node.name) are properties of the
			// described object, so they become series labels on the points rather
			// than part of its identity.
			for _, attr := range rule.datapointAttr {
				if v, ok := rm.Resource().Attributes().Get(attr); ok {
					dest.dp = append(dest.dp, Label{Name: attr, Value: v.AsString()})
					rm.Resource().Attributes().Remove(attr)
				}
			}
		}
		dest.sm = rm.ScopeMetrics().AppendEmpty()
		dest.sm.Scope().SetName(scopeName)
		dest.sm.Scope().SetVersion(obs.ScopeVersion)
		b.scopes[key] = dest
		b.bytes += resourceBytes(rm.Resource(), scopeName)
	}
	b.lastVals = append(b.lastVals[:0], b.vals...)
	b.lastRule, b.lastDest, b.lastRouteOK = rule, dest, true
	return dest, rule, false
}

func (b *splitBatcher) fillSelfResource(res pcommon.Resource) {
	b.s.fillTargetResource(res, b.target.URL, &b.target.Pod, b.target.Service)
}

// fillSplitResource builds the resource for one identified object from vals, the
// groupBy values route computed for its key.
func (b *splitBatcher) fillSplitResource(res pcommon.Resource, rule *compiledSplitRule, vals []string) {
	var namespace, pod, uid, container, containerID string
	for slot, attr := range rule.slotAttrs {
		switch attr {
		case "k8s.namespace.name":
			namespace = vals[slot]
		case "k8s.pod.name":
			pod = vals[slot]
		case "k8s.pod.uid":
			uid = vals[slot]
		case "k8s.container.name":
			container = vals[slot]
		case "container.id":
			containerID = vals[slot]
		}
	}

	var ctx attrs.Context
	resolved := false
	if rule.enrich {
		// The failure classification is unused: a split row is emitted with its
		// label identity either way.
		ctx, resolved, _ = b.s.objects.resolveContext(b.ctx, containerID, namespace, pod, uid, container)
	}
	// Always render the groupBy values, even when enrichment resolved:
	// putSplitLabels strips those labels from the points, so an attribute the
	// resolve does not produce (say `resource`: cpu/memory) would be lost and its
	// rows become duplicates. Build then overwrites whatever it did resolve.
	for slot, attr := range rule.slotAttrs {
		if v := vals[slot]; v != "" {
			res.Attributes().PutStr(attr, v)
		}
	}
	b.s.attrsFor(pipelineTargets).Build(res, ctx)
	// Keep the described object's instance distinct from its own self-scraped
	// metrics, which have the same service.name and namespace.
	prefix := b.defaultPrefix
	if rule.instancePrefix != nil {
		prefix = *rule.instancePrefix
	}
	attrs.PrefixInstance(res, prefix)
	// Rule fallbacks fill only what groupBy and enrichment left unset.
	for k, v := range rule.attributes {
		if _, ok := res.Attributes().Get(k); !ok {
			res.Attributes().PutStr(k, v)
		}
	}
	// Without service.name the series has no Prometheus `job`, and it would
	// change identity each time resolution fails or recovers. Fall back to the
	// pod name, as the cadvisor batcher does. After the rule's own attributes, so
	// an explicit service.name wins; only for enrich rules, since a label-only
	// rule has no resolution to lose.
	if rule.enrich && !resolved {
		a := res.Attributes()
		if _, ok := a.Get("service.name"); !ok {
			if v, ok := a.Get("k8s.pod.name"); ok && v.Str() != "" {
				a.PutStr("service.name", v.Str())
			}
		}
	}
	// The attributes set after Build have not been through the operator's
	// enable/disable lists, so apply the global filter again. Nil-safe.
	b.s.attrsFor(pipelineTargets).FilterResource(res)
}

// putSplitLabels writes a series' labels onto a data point, minus the grouped
// and dropped ones, plus the attributes moved off the split resource (dp).
func (b *splitBatcher) putSplitLabels(attrsMap pcommon.Map, rule *compiledSplitRule, labels []Label, dp []Label) {
	for _, l := range labels {
		grouped := false
		if rule != nil {
			if rule.dropLabels != nil && b.dropped(rule, l.Name) {
				continue
			}
			for _, g := range rule.groupBy {
				if g.label == l.Name {
					grouped = true
					break
				}
			}
		}
		if !grouped {
			attrsMap.PutStr(l.Name, l.Value)
		}
	}
	for _, a := range dp {
		attrsMap.PutStr(a.Name, a.Value)
	}
}

func (b *splitBatcher) dropped(rule *compiledSplitRule, name string) bool {
	key := dropKey{rule: rule, name: name}
	verdict, ok := b.dropMemo[key]
	if !ok {
		verdict = rule.dropLabels.MatchString(name)
		if b.budget.admit(len(b.dropMemo), maxInternedValues, len(name)) {
			b.dropMemo[key] = verdict
		}
	}
	return verdict
}

func (b *splitBatcher) metric(name string, meta metricMeta, labels []Label, shape func(pmetric.Metric)) (pmetric.Metric, *compiledSplitRule, []Label) {
	dest, rule, sameResource := b.route(name, labels)
	if b.lastMOK && sameResource && name == b.lastMName {
		return b.lastM, rule, dest.dp
	}
	b.keyBuf = b.appendRouteKey(b.keyBuf[:0], rule)
	b.keyBuf = append(b.keyBuf, 0)
	b.keyBuf = append(b.keyBuf, name...)
	m, ok := b.byKey[string(b.keyBuf)] // no alloc: map read elides the copy
	if !ok {
		key := string(b.keyBuf)
		m = dest.sm.Metrics().AppendEmpty()
		m.SetName(name)
		shape(m)
		b.byKey[key] = m
		b.bytes += chargeDescriptor(m, name, meta)
	}
	b.lastMName, b.lastM, b.lastMOK = name, m, true
	return m, rule, dest.dp
}

func (b *splitBatcher) addNumber(s Sample, monotonic bool) {
	m, rule, dpa := b.metric(s.Name, sampleMeta(s), s.Labels, func(m pmetric.Metric) {
		shapeNumber(m, monotonic)
	})

	dp, ok := numberDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetDoubleValue(s.Value)
	dp.SetTimestamp(pointTS(s.TimestampMs, b.scrapeTS))
	b.putSplitLabels(dp.Attributes(), rule, s.Labels, dpa)
	if s.Exemplar != nil {
		setExemplar(dp.Exemplars().AppendEmpty(), *s.Exemplar, b.scrapeTS)
	}
	b.points++
	b.bytes += numberBytes(s) + labelBytes(dpa)
}

func (b *splitBatcher) addHistogram(family string, acc *histAcc) {
	m, rule, dpa := b.metric(family, acc.meta, acc.labels, shapeHistogram)
	dp, ok := histogramDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, b.scrapeTS))
	fillHistogramPoint(dp, acc)
	b.putSplitLabels(dp.Attributes(), rule, acc.labels, dpa)
	for _, e := range acc.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, b.scrapeTS)
	}
	b.points++
	b.bytes += histBytes(acc) + labelBytes(dpa)
}

func (b *splitBatcher) addExponential(family string, p expPoint) {
	m, rule, dpa := b.metric(family, p.meta, p.labels, shapeExponentialHistogram)
	dp, ok := exponentialDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(p.ts, b.scrapeTS))
	fillExponentialPoint(dp, p)
	b.putSplitLabels(dp.Attributes(), rule, p.labels, dpa)
	for _, e := range p.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, b.scrapeTS)
	}
	b.points++
	b.bytes += expHistBytes(&p) + labelBytes(dpa)
}

func (b *splitBatcher) addSummary(family string, acc *summAcc) {
	m, rule, dpa := b.metric(family, acc.meta, acc.labels, shapeSummary)
	dp, ok := summaryDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, b.scrapeTS))
	fillSummaryPoint(dp, acc)
	b.putSplitLabels(dp.Attributes(), rule, acc.labels, dpa)
	b.points++
	b.bytes += summBytes(acc) + labelBytes(dpa)
}
