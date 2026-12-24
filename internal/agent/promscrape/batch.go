// SPDX-License-Identifier: MIT

package promscrape

// The plain batcher, and the interfaces every batcher is driven through. The
// point writers and size model they share are in otlppoint.go.

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// sink receives converted points; implemented by batcher (one resource per
// target), splitBatcher (one resource per described object) and
// cadvisorBatcher (one resource per pod/container).
type sink interface {
	addNumber(s Sample, monotonic bool)
	addHistogram(family string, acc *histAcc)
	addSummary(family string, acc *summAcc)
}

// expSink is a chunker that also takes exponential histogram points. The
// cadvisor batcher does not: the kubelet scrape stays on the text exposition.
type expSink interface {
	addExponential(family string, p expPoint)
}

// batch is the chunk lifecycle the shared BatchPoints/BatchBytes bound
// (Scraper.chunkFull) reads. It is separate from sink because the
// /stats/summary batcher receives no exposition Sample but must be bounded too.
type batch interface {
	take() pmetric.Metrics
	count() int
	size() int // estimated encoded size of the accumulated batch
}

// chunker is a sink that also manages batch lifecycles.
type chunker interface {
	sink
	batch
}

// batcher accumulates one source's samples under a single resource.
type batcher struct {
	fillResource func(pcommon.Resource)
	startTS      pcommon.Timestamp
	scrapeTS     pcommon.Timestamp
	md           pmetric.Metrics
	sm           pmetric.ScopeMetrics
	byName       map[string]pmetric.Metric
	// lastName/lastMetric short-circuit the byName probe: consecutive samples
	// almost always belong to the same family.
	lastName   string
	lastMetric pmetric.Metric
	lastOK     bool
	points     int
	bytes      int
}

func newBatcher(fillResource func(pcommon.Resource), start, scrape time.Time) *batcher {
	b := &batcher{
		fillResource: fillResource,
		startTS:      pcommon.NewTimestampFromTime(start),
		scrapeTS:     pcommon.NewTimestampFromTime(scrape),
	}
	b.reset()
	return b
}

func (b *batcher) reset() {
	b.md = pmetric.NewMetrics()
	rm := b.md.ResourceMetrics().AppendEmpty()
	b.fillResource(rm.Resource())
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(scopeName)
	sm.Scope().SetVersion(obs.ScopeVersion)
	b.sm = sm
	if b.byName == nil {
		b.byName = make(map[string]pmetric.Metric)
	} else {
		clear(b.byName)
	}
	b.lastOK = false
	b.points = 0
	b.bytes = resourceBytes(rm.Resource(), scopeName) // this chunk's single resource
}

// take returns the accumulated payload and starts a fresh batch.
func (b *batcher) take() pmetric.Metrics {
	md := b.md
	b.reset()
	return md
}

func (b *batcher) count() int { return b.points }
func (b *batcher) size() int  { return b.bytes }

func (b *batcher) metricByName(name string) (pmetric.Metric, bool) {
	if b.lastOK && name == b.lastName {
		return b.lastMetric, true
	}
	m, ok := b.byName[name]
	if ok {
		b.lastName, b.lastMetric, b.lastOK = name, m, true
	}
	return m, ok
}

// createMetric adds the metric for a family the batch does not hold yet and
// charges its descriptor to the size estimate. shape must not be retained (see
// the shape funcs).
func (b *batcher) createMetric(name string, meta metricMeta, shape func(pmetric.Metric)) pmetric.Metric {
	m := b.sm.Metrics().AppendEmpty()
	m.SetName(name)
	shape(m)
	b.bytes += chargeDescriptor(m, name, meta)
	b.byName[name] = m
	b.lastName, b.lastMetric, b.lastOK = name, m, true
	return m
}

func (b *batcher) addNumber(s Sample, monotonic bool) {
	m, ok := b.metricByName(s.Name)
	if !ok {
		m = b.createMetric(s.Name, sampleMeta(s), func(m pmetric.Metric) { shapeNumber(m, monotonic) })
	}

	dp, ok := numberDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetDoubleValue(s.Value)
	dp.SetTimestamp(pointTS(s.TimestampMs, b.scrapeTS))
	putLabels(dp.Attributes(), s.Labels)
	if s.Exemplar != nil {
		setExemplar(dp.Exemplars().AppendEmpty(), *s.Exemplar, b.scrapeTS)
	}
	b.points++
	b.bytes += numberBytes(s)
}

func (b *batcher) addHistogram(family string, acc *histAcc) {
	m, ok := b.metricByName(family)
	if !ok {
		m = b.createMetric(family, acc.meta, shapeHistogram)
	}
	dp, ok := histogramDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, b.scrapeTS))
	fillHistogramPoint(dp, acc)
	putLabels(dp.Attributes(), acc.labels)
	for _, e := range acc.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, b.scrapeTS)
	}
	b.points++
	b.bytes += histBytes(acc)
}

func (b *batcher) addExponential(family string, p expPoint) {
	m, ok := b.metricByName(family)
	if !ok {
		m = b.createMetric(family, p.meta, shapeExponentialHistogram)
	}
	dp, ok := exponentialDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(p.ts, b.scrapeTS))
	fillExponentialPoint(dp, p)
	putLabels(dp.Attributes(), p.labels)
	for _, e := range p.exemplars {
		setExemplar(dp.Exemplars().AppendEmpty(), e, b.scrapeTS)
	}
	b.points++
	b.bytes += expHistBytes(&p)
}

func (b *batcher) addSummary(family string, acc *summAcc) {
	m, ok := b.metricByName(family)
	if !ok {
		m = b.createMetric(family, acc.meta, shapeSummary)
	}
	dp, ok := summaryDataPoint(m, b.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, b.scrapeTS))
	fillSummaryPoint(dp, acc)
	putLabels(dp.Attributes(), acc.labels)
	b.points++
	b.bytes += summBytes(acc)
}
