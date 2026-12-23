// SPDX-License-Identifier: MIT

package otlpingest

// The auto metrics mode's decision (MetricsAuto).

import (
	"context"

	"go.opentelemetry.io/collector/pdata/pmetric"
)

// resourceModeSuffices reports whether enriching each ResourceMetrics from its
// own resource attributes attributes everything correctly: no data point names a
// different object than its resource, and no id-less resource has a point with an
// id.
//
// The points must be checked even when the resource has an id: SDK container
// detectors set container.id on exporters that describe other objects
// (kube-state-metrics), whose points would all get the exporter's identity.
//
// An id-less resource whose points carry no id either does not demote: the split
// would give the same answer at the cost of regrouping every point.
//
// The lookup-free pass runs first, so the second does not spend the request's
// lookup budget when an id-less resource alone decides.
func (e *Enricher) resourceModeSuffices(ctx context.Context, cache *reqCache, md pmetric.Metrics) bool {
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		if !e.hasID(rm.Resource().Attributes()) && e.anyPointHasID(rm) {
			return false
		}
	}
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		// The same token chooser enrichment uses, so the decision compares points
		// against the object enrichment then names. Its lookup is memoised.
		resID := e.resolvableToken(ctx, cache, rm.Resource().Attributes())
		if resID == "" {
			continue // id-less, and the first pass proved its points are too
		}
		// Foreign, not merely present: a point repeating the resource's own ID
		// describes the sender, and the split path would overwrite the sender's
		// service.name and k8s.* with derived ones.
		if e.anyForeignDataPointID(ctx, cache, rms, rm, resID) {
			return false
		}
	}
	return true
}

// anyPointHasID reports whether any data point in rm carries an id attribute. It
// issues no lookup.
func (e *Enricher) anyPointHasID(rm pmetric.ResourceMetrics) bool {
	sms := rm.ScopeMetrics()
	for i := 0; i < sms.Len(); i++ {
		ms := sms.At(i).Metrics()
		for j := 0; j < ms.Len(); j++ {
			for a := range dataPointAttrs(ms.At(j)) {
				if e.hasID(a) {
					return true
				}
			}
		}
	}
	return false
}

// anyForeignDataPointID reports whether any data point in rm, one of the push's
// rms, carries an ID attribute naming a DIFFERENT object than resID (one pass,
// first hit wins).
//
// A point repeating rm's own container id is the sender's, whether or not that
// id resolves and whatever pod uid sits beside it: splitting it would replace the
// sender's service.name. Datapoint mode differs deliberately and attributes such
// a point to whatever its ids resolve to.
func (e *Enricher) anyForeignDataPointID(ctx context.Context, cache *reqCache, rms pmetric.ResourceMetricsSlice, rm pmetric.ResourceMetrics, resID string) bool {
	ownContainer := e.containerID(rm.Resource().Attributes())
	sms := rm.ScopeMetrics()
	for i := 0; i < sms.Len(); i++ {
		ms := sms.At(i).Metrics()
		for j := 0; j < ms.Len(); j++ {
			for a := range dataPointAttrs(ms.At(j)) {
				if ownContainer != "" && e.containerID(a) == ownContainer {
					continue
				}
				if !cache.sendersResolved && e.hasBothIDs(a) {
					e.resolveSenders(ctx, cache, rms)
				}
				if tok := e.resolvableToken(ctx, cache, a); tok != "" && e.foreignID(ctx, cache, tok, resID) {
					return true
				}
			}
		}
	}
	return false
}

// resolveSenders attributes every resource of the push. Choosing between a
// point's two id kinds spends attribution lookups, so without this first, points
// naming invented pairs exhaust the budget and leave the senders unattributed.
func (e *Enricher) resolveSenders(ctx context.Context, cache *reqCache, rms pmetric.ResourceMetricsSlice) {
	cache.sendersResolved = true
	for i := 0; i < rms.Len(); i++ {
		if tok := e.resolvableToken(ctx, cache, rms.At(i).Resource().Attributes()); tok != "" {
			e.attrsFor(ctx, cache, tok)
		}
	}
}

// foreignID reports whether a data-point token names a different object than the
// resource's token. An unresolvable token does not count: the split path clears
// the copied resource of such a group, losing every attribute the sender set.
func (e *Enricher) foreignID(ctx context.Context, cache *reqCache, tok, resID string) bool {
	if tok == resID {
		return false
	}
	if !e.resolves(ctx, cache, tok) {
		return false
	}
	return !e.sameObject(ctx, cache, tok, resID)
}
