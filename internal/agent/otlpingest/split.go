// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"iter"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// splitAndEnrich regroups every data point by the object ID on its own
// attributes, producing one ResourceMetrics per (input resource, object).
// Points without a resolvable ID stay under a copy of their original resource,
// unenriched. Metric identity (name/type/unit) and scope are preserved.
//
// md is CONSUMED: every data point is moved into the output, leaving the
// input's metrics empty.
func (e *Enricher) splitAndEnrich(ctx context.Context, cache *reqCache, md pmetric.Metrics) pmetric.Metrics {
	out := pmetric.NewMetrics()
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		g := &metricGrouper{
			enricher:    e,
			ctx:         ctx,
			srcResource: rm.Resource(),
			srcSchema:   rm.SchemaUrl(),
			srcSize:     resourceCopySize(rm.Resource(), rm.SchemaUrl()),
			cache:       cache,
			out:         out,
			rmByID:      map[string]pmetric.ResourceMetrics{},
			smByID:      map[idScope]pmetric.ScopeMetrics{},
			metByID:     map[idMetric]pmetric.Metric{},
		}
		// Points without their own ID fall back to the resource-level one.
		g.resToken = e.resolvableToken(ctx, cache, rm.Resource().Attributes())
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			sm := sms.At(j)
			ms := sm.Metrics()
			for k := 0; k < ms.Len(); k++ {
				g.route(sm, j, ms.At(k), k)
			}
		}
	}
	return out
}

type idScope struct {
	id    string
	scope int
}

type idMetric struct {
	id     string
	scope  int
	metric int
}

// metricGrouper accumulates one input ResourceMetrics' points into per-ID
// output resources. The dedup maps are per input resource, but the budgets are
// the request's (reqCache): per-grouper budgets would let the payload's own
// structure choose its bound.
type metricGrouper struct {
	enricher    *Enricher
	ctx         context.Context
	srcResource pcommon.Resource
	srcSchema   string
	srcSize     int    // estimated bytes one copy of the source resource retains
	resToken    string // resource-level ID, the fallback for ID-less points
	cache       *reqCache
	out         pmetric.Metrics
	rmByID      map[string]pmetric.ResourceMetrics
	smByID      map[idScope]pmetric.ScopeMetrics
	metByID     map[idMetric]pmetric.Metric
	refused     map[string]struct{} // IDs already counted split_capped (lazily allocated)
	// alias maps a point-level id that names the SENDER's own object to
	// resToken, so its points join the sender's group (canonical). Lazily
	// allocated; only folding ids are entered.
	alias map[string]string
}

// route moves every data point of m into the output metric for its ID. Moved
// rather than copied, because a copy would be a second instance of every point
// that maxSplitCopyBytes does not charge.
func (g *metricGrouper) route(sm pmetric.ScopeMetrics, scopeIdx int, m pmetric.Metric, metricIdx int) {
	if otlpsplit.DataPointCount(m) == 0 {
		// The loops below would create no shell and drop the descriptor; resource
		// mode returns such a metric in place, so preserve it here too.
		g.metric(sm, scopeIdx, m, metricIdx, g.resToken)
		return
	}
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		dps := m.Gauge().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			dst := g.metricFor(sm, scopeIdx, m, metricIdx, dp.Attributes())
			dp.MoveTo(dst.Gauge().DataPoints().AppendEmpty())
		}
	case pmetric.MetricTypeSum:
		dps := m.Sum().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			dst := g.metricFor(sm, scopeIdx, m, metricIdx, dp.Attributes())
			dp.MoveTo(dst.Sum().DataPoints().AppendEmpty())
		}
	case pmetric.MetricTypeHistogram:
		dps := m.Histogram().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			dst := g.metricFor(sm, scopeIdx, m, metricIdx, dp.Attributes())
			dp.MoveTo(dst.Histogram().DataPoints().AppendEmpty())
		}
	case pmetric.MetricTypeExponentialHistogram:
		dps := m.ExponentialHistogram().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			dst := g.metricFor(sm, scopeIdx, m, metricIdx, dp.Attributes())
			dp.MoveTo(dst.ExponentialHistogram().DataPoints().AppendEmpty())
		}
	case pmetric.MetricTypeSummary:
		dps := m.Summary().DataPoints()
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			dst := g.metricFor(sm, scopeIdx, m, metricIdx, dp.Attributes())
			dp.MoveTo(dst.Summary().DataPoints().AppendEmpty())
		}
	}
}

// dataPointAttrs yields the attributes of each of m's data points, across all
// five metric types (none for MetricTypeEmpty). It must stay inlinable so that
// neither the iterator nor the loop body escapes
// (TestAutoDecisionWalkAllocationBudget).
func dataPointAttrs(m pmetric.Metric) iter.Seq[pcommon.Map] {
	return func(yield func(pcommon.Map) bool) {
		switch m.Type() {
		case pmetric.MetricTypeGauge:
			dps := m.Gauge().DataPoints()
			for i := 0; i < dps.Len(); i++ {
				if !yield(dps.At(i).Attributes()) {
					return
				}
			}
		case pmetric.MetricTypeSum:
			dps := m.Sum().DataPoints()
			for i := 0; i < dps.Len(); i++ {
				if !yield(dps.At(i).Attributes()) {
					return
				}
			}
		case pmetric.MetricTypeHistogram:
			dps := m.Histogram().DataPoints()
			for i := 0; i < dps.Len(); i++ {
				if !yield(dps.At(i).Attributes()) {
					return
				}
			}
		case pmetric.MetricTypeExponentialHistogram:
			dps := m.ExponentialHistogram().DataPoints()
			for i := 0; i < dps.Len(); i++ {
				if !yield(dps.At(i).Attributes()) {
					return
				}
			}
		case pmetric.MetricTypeSummary:
			dps := m.Summary().DataPoints()
			for i := 0; i < dps.Len(); i++ {
				if !yield(dps.At(i).Attributes()) {
					return
				}
			}
		}
	}
}

// metricFor resolves one data point's ID (falling back to the resource-level
// one) and returns its output metric.
func (g *metricGrouper) metricFor(sm pmetric.ScopeMetrics, scopeIdx int, m pmetric.Metric, metricIdx int, dpAttrs pcommon.Map) pmetric.Metric {
	token := g.enricher.resolvableToken(g.ctx, g.cache, dpAttrs)
	if token == "" {
		token = g.resToken
	} else if a, ok := g.alias[token]; ok {
		token = a
	}
	return g.metric(sm, scopeIdx, m, metricIdx, token)
}

// metric returns the output metric for the given ID, creating the resource,
// scope and metric shells on first use. It is the only entry to the creation
// chain, so the budget gate below covers every copy the splitter mints.
func (g *metricGrouper) metric(sm pmetric.ScopeMetrics, scopeIdx int, m pmetric.Metric, metricIdx int, id string) pmetric.Metric {
	mk := idMetric{id: id, scope: scopeIdx, metric: metricIdx}
	if dst, ok := g.metByID[mk]; ok {
		return dst
	}
	// The fallback ids must stay exempt from the budgets: a refused fallback
	// would fold into itself and recurse without bound, letting any sender crash
	// the agent. Their creations are bounded by the input.
	if !isFallbackID(id) && !g.admit(id) {
		return g.metric(sm, scopeIdx, m, metricIdx, g.foldTarget(id))
	}
	if canon := g.canonical(id); canon != id {
		return g.metric(sm, scopeIdx, m, metricIdx, canon)
	}
	scope := g.scope(sm, scopeIdx, id)
	dst := scope.Metrics().AppendEmpty()
	dst.SetName(m.Name())
	dst.SetDescription(m.Description())
	dst.SetUnit(m.Unit())
	m.Metadata().CopyTo(dst.Metadata())
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		dst.SetEmptyGauge()
	case pmetric.MetricTypeSum:
		s := dst.SetEmptySum()
		s.SetAggregationTemporality(m.Sum().AggregationTemporality())
		s.SetIsMonotonic(m.Sum().IsMonotonic())
	case pmetric.MetricTypeHistogram:
		dst.SetEmptyHistogram().SetAggregationTemporality(m.Histogram().AggregationTemporality())
	case pmetric.MetricTypeExponentialHistogram:
		dst.SetEmptyExponentialHistogram().SetAggregationTemporality(m.ExponentialHistogram().AggregationTemporality())
	case pmetric.MetricTypeSummary:
		dst.SetEmptySummary()
	}
	g.cache.splitCopied += metricShellSize(m)
	g.metByID[mk] = dst
	return dst
}

// overflowID keys the group a budget-refused id's points fall into. It is
// separate from the "" group because "" holds the sender's own points and keeps
// its identity, while a refused id's points describe other objects and must not
// carry it. The points keep their own id attributes, so a downstream consumer
// can still resolve them.
//
// It cannot collide with a real token: those are tokContainer/tokPodUID followed
// by a non-empty value.
const overflowID = "\x00overflow"

// isFallbackID reports whether id names one of the two per-input-resource
// fallback chains rather than a described object.
func isFallbackID(id string) bool { return id == "" || id == overflowID }

// foldTarget picks the chain a refused id folds into: the sender's own id keeps
// the sender's resource, anything else takes the stripped overflow group. The
// test is token equality, not sameObject, which would spend the lookups the
// budgets are refusing.
func (g *metricGrouper) foldTarget(id string) string {
	if id == g.resToken {
		return ""
	}
	return overflowID
}

// canonical is the group an admitted point-level id's points belong to: the
// sender's own (resToken) when the id names the sender's object at the same or a
// coarser grain, else the id's own. Without it a sender naming itself two ways
// (container.id on the resource, k8s.pod.uid on some points) is split across two
// resources.
//
// A point naming one container of the pod a pod-grain resource describes keeps
// its own group: that finer grain is what datapoint mode is for. Callers admit
// the id first, so no lookup is spent on a refused one.
func (g *metricGrouper) canonical(id string) string {
	if isFallbackID(id) || g.resToken == "" || id == g.resToken {
		return id
	}
	if a, ok := g.alias[id]; ok {
		return a
	}
	if _, grouped := g.rmByID[id]; grouped {
		return id
	}
	pt := g.enricher.attrsFor(g.ctx, g.cache, id)
	res := g.enricher.attrsFor(g.ctx, g.cache, g.resToken)
	if !sameResolved(pt, res) || (pt.container != "" && pt.container != res.container) {
		return id
	}
	if g.alias == nil {
		g.alias = map[string]string{}
	}
	g.alias[id] = g.resToken
	return g.resToken
}

// admit reports whether copies keyed by id may still be minted, against the
// push-wide budgets: the group count, and the copy bytes, which refuse even an
// existing group's new scope and metric shells. That group's existing shells
// keep taking points, so the object's series can end up split across its
// enriched resource and the overflow one.
//
// Existing groups must not be exempt from the byte gate: shell bytes are
// sender-controlled and multiply (groups x descriptors), so a 16 MiB payload
// could mint gigabytes.
func (g *metricGrouper) admit(id string) bool {
	_, grouped := g.rmByID[id]
	over := g.cache.splitCopied >= maxSplitCopyBytes ||
		(!grouped && g.cache.splitGroups >= maxSplitGroups)
	if !over {
		return true
	}
	// Counted once per refused object, per input resource, grouped or not: a
	// grouped id's further points lose their enrichment too.
	if _, seen := g.refused[id]; !seen {
		if g.refused == nil {
			g.refused = map[string]struct{}{}
		}
		g.refused[id] = struct{}{}
		obs.Ingested.WithLabelValues("split_capped").Inc()
		g.enricher.noteSplitCapped(grouped, g.cache)
	}
	return false
}

func (g *metricGrouper) scope(sm pmetric.ScopeMetrics, scopeIdx int, id string) pmetric.ScopeMetrics {
	sk := idScope{id: id, scope: scopeIdx}
	if dst, ok := g.smByID[sk]; ok {
		return dst
	}
	rm := g.resource(id)
	dst := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().CopyTo(dst.Scope())
	dst.SetSchemaUrl(sm.SchemaUrl())
	g.cache.splitCopied += scopeCopySize(sm)
	g.smByID[sk] = dst
	return dst
}

// senderIdentityAttrs are the resource attributes that name who a resource is,
// stripped from a split group because it describes a different object than the
// sender. The list must cover every fixed key the attrs builder can emit:
// overwriteAttrs replaces only what the builder emits for that object, so a
// missing key would survive from the exporter onto the described object.
//
// Accepted gap: the label attributes (k8s.pod.label.*, k8s.namespace.label.*)
// are keyed by data and not enumerable, so a sender's pod labels whose keys the
// described object lacks are not stripped.
var senderIdentityAttrs = attrs.SenderIdentityKeys()

// stripSenderIdentity removes every occurrence of each identity key: OTLP lists
// may repeat a key and overwriteAttrs writes only the first entry, so a survivor
// would leave the sender's identity beside the described object's.
func stripSenderIdentity(a pcommon.Map) {
	for _, k := range senderIdentityAttrs {
		removeAll(a, k)
	}
}

// maxSplitGroups bounds the per-object resources one push may inflate into,
// across every input ResourceMetrics. Each group copies the sender's resource,
// and a small payload can name many objects, so the ingest byte budget does not
// bound this memory. Points past the cap fold (foldTarget), forwarded and
// counted.
const maxSplitGroups = 2048

// maxSplitCopyBytes bounds the estimated bytes of the copies the splitter mints
// per push: resources, scopes and metric descriptor shells. The group cap alone
// does not bound output size, since every group repeats the sender's resource
// and descriptors: a few hundred KiB of attributes could become hundreds of MB.
const maxSplitCopyBytes = 16 << 20

func (g *metricGrouper) resource(id string) pmetric.ResourceMetrics {
	if rm, ok := g.rmByID[id]; ok {
		return rm
	}
	// metric() already admitted this id; here the creation is only charged.
	rm := g.out.ResourceMetrics().AppendEmpty()
	g.srcResource.CopyTo(rm.Resource())
	rm.SetSchemaUrl(g.srcSchema)
	g.cache.splitCopied += g.srcSize
	switch {
	case id == overflowID:
		// These points describe other objects, so the sender's identity must go:
		// an unenriched resource is a visible gap, a wrong one is not.
		g.stripIDAttrs(rm.Resource().Attributes())
		stripSenderIdentity(rm.Resource().Attributes())
	case id != "":
		g.cache.splitGroups++
		if id != g.resToken && !g.enricher.sameObject(g.ctx, g.cache, id, g.resToken) {
			// The group describes a different object than the copied resource, so
			// its ID attributes go and the resolved identity overwrites rather than
			// merges. Attributes the builder does not supply (cluster name, SDK
			// attrs, custom) stay the sender's.
			g.stripIDAttrs(rm.Resource().Attributes())
			r := g.enricher.builtAttrs(g.ctx, g.cache, id)
			if !r.resolved {
				// Keeping the copied resource would label a foreign object's points
				// with the sender's identity. Reduce it to the object's raw ID, so
				// downstream can still resolve it.
				rm.Resource().Attributes().Clear()
				g.putIDAttr(rm.Resource().Attributes(), id)
			} else {
				// overwriteAttrs replaces only keys the builder emits for this
				// object, so strip the sender's identity first.
				stripSenderIdentity(rm.Resource().Attributes())
				overwriteAttrs(r.built, rm.Resource().Attributes())
			}
			g.rmByID[id] = rm
			return rm
		}
		// The lookup keys are exempt from the resolved-wins overwrite only when
		// they are on this resource copy, i.e. the group is the sender's own
		// token. A group keyed by a point's id was not resolved by them, so they
		// are corrected like any other key.
		var by []string
		if id == g.resToken {
			by = g.enricher.lookupKeysOf(id)
		}
		g.enricher.mergeAttrs(g.enricher.builtAttrs(g.ctx, g.cache, id).built, rm.Resource().Attributes(), by)
	case g.resToken == "":
		// No ID anywhere: the opt-in peer-IP fallback attributes these points to
		// the pushing pod, and counts the outcome. The resToken guard keeps a push
		// whose resource resolved from being counted as an unresolved sender.
		if built, resolved := g.enricher.peerFallback(g.ctx, g.cache); resolved {
			g.enricher.mergeAttrs(built, rm.Resource().Attributes(), nil)
		}
	}
	g.rmByID[id] = rm
	return rm
}

// putIDAttr re-stamps the described object's raw ID under its canonical
// (first-configured) attribute key, so unresolved split points remain
// re-attributable downstream.
func (g *metricGrouper) putIDAttr(a pcommon.Map, token string) {
	_, id, ok := splitToken(token)
	if !ok || id == "" {
		return
	}
	if keys := g.enricher.lookupKeysOf(token); len(keys) > 0 {
		a.PutStr(keys[0], id)
	}
}

// stripIDAttrs removes every occurrence of the configured container-ID/pod-UID
// keys; putIDAttr may re-stamp the canonical one, and a survivor would name a
// second object.
func (g *metricGrouper) stripIDAttrs(a pcommon.Map) {
	for _, k := range g.enricher.containerIDKeys {
		removeAll(a, k)
	}
	for _, k := range g.enricher.podUIDKeys {
		removeAll(a, k)
	}
}

// resourceCopySize, scopeCopySize and metricShellSize estimate the heap one
// splitter-minted copy retains, charged against maxSplitCopyBytes. They are not
// wire-size estimators. CopyTo shares string bytes, but they are charged anyway:
// they are sender-controlled, and over-charging is the safe direction.
func resourceCopySize(res pcommon.Resource, schema string) int {
	return attrsSize(res.Attributes()) + len(schema) + 16
}

func scopeCopySize(sm pmetric.ScopeMetrics) int {
	sc := sm.Scope()
	return len(sc.Name()) + len(sc.Version()) + attrsSize(sc.Attributes()) + len(sm.SchemaUrl()) + 16
}

func metricShellSize(m pmetric.Metric) int {
	return len(m.Name()) + len(m.Description()) + len(m.Unit()) + attrsSize(m.Metadata()) + 16
}

// keyValueOverheadBytes is what one copied attribute costs regardless of its
// payload: its KeyValue slot plus the value's framing. Charging only the string
// payloads underestimates the copy more than fourfold
// (TestCopySizeEstimateBoundsRealMemory).
const keyValueOverheadBytes = 48

func attrsSize(m pcommon.Map) int {
	n := 0
	m.Range(func(k string, v pcommon.Value) bool {
		n += len(k) + valueSize(v) + keyValueOverheadBytes
		return true
	})
	return n
}

// valueSize recurses without a depth cap: any value it is handed has already
// been built at that depth.
func valueSize(v pcommon.Value) int {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return len(v.Str()) + 8
	case pcommon.ValueTypeBytes:
		return v.Bytes().Len() + 8
	case pcommon.ValueTypeMap:
		return attrsSize(v.Map()) + 16
	case pcommon.ValueTypeSlice:
		n := 16
		sl := v.Slice()
		for i := 0; i < sl.Len(); i++ {
			n += valueSize(sl.At(i))
		}
		return n
	default:
		return 8
	}
}

// noteSplitCapped warns, once per bound per window, that points past a split
// bound are forwarded unenriched. grouped marks an object that has a resource
// and is refused further descriptor copies, which only the byte cap does.
func (e *Enricher) noteSplitCapped(grouped bool, cache *reqCache) {
	reason := "groups"
	if grouped || cache.splitCopied >= maxSplitCopyBytes {
		reason = "copied_bytes"
	}
	if allow, _ := e.splitCapWarnGate.Allow(reason); !allow {
		return
	}
	e.log.Warn("ingest: a push describes more objects than one payload may split into, so the remainder's points "+
		"are forwarded without Kubernetes attribution, on one overflow resource stripped of the sender's identity "+
		"(each point keeps its own id attributes, so a downstream consumer can still re-resolve it). Have the "+
		"sender batch fewer objects per push",
		"reason", reason, "objects", cache.splitGroups, "maxObjects", maxSplitGroups,
		"bytes", cache.splitCopied, "maxBytes", maxSplitCopyBytes)
}
