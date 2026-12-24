// SPDX-License-Identifier: MIT

// Package otlpsplit splits OTLP payloads (logs, metrics, traces) into parts whose
// encoded protobuf size stays within a byte cap, preserving resource/scope
// grouping. A collector's gRPC receive limit applies to the decompressed message,
// so producers that batch by record count need this to keep oversized payloads from
// being rejected wholesale.
//
// Two invariants hold:
//
//   - A non-empty input never yields zero parts. A resource over the cap with
//     nothing to split by is sent whole, for the collector to reject, and never
//     silently reported delivered.
//   - The parts cost a bounded constant multiple of the input, whatever its shape:
//     at most 7x for logs and spans and 19x for metrics. Every part re-copies its
//     framing (resource, scope, metric identity), so when the framing leaves too
//     little room for content the split is abandoned and the content ships as a
//     single part, over the cap if need be (Report.Abandoned).
//
// Leaves keep their order within a scope. Scopes may be reordered within their
// resource: those that cannot be split ship last, so they do not cost the others.
package otlpsplit

import (
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// DefaultMaxBytes is a safe per-payload cap: comfortably under the OTLP
// collector's 4 MiB default gRPC receive limit, with margin for framing.
const DefaultMaxBytes = 4<<20 - 256<<10 // 3.75 MiB

// elemOverhead covers the per-element proto framing (tag + length prefix) that the
// *Size helpers exclude, so the summed estimate never undercounts.
const elemOverhead = 8

// minChunkRoomDiv is the floor on a chunk's usable room: a chunk whose re-copied
// framing leaves less than maxBytes/minChunkRoomDiv for content is not worth
// emitting. With framing B under a cap M the wire cost per content byte is M/(M-B),
// unbounded as B approaches M, so one push could become 100,000 parts.
//
// With divisor d the amplification is at most 1 + k(d-1), where k is how many chunks
// one room's worth of content can be spread over (amplification_bound_test.go):
//
//   - 2 for logs and spans, because packing is next-fit: 7x at d = 4;
//   - 6 for metrics, where elemOverhead over-charges tiny points and a data-point
//     split leaves two more part-filled chunks per metric: 19x.
//
// d = 4 rather than 2 so that it cannot fire on honest producers: Kubernetes
// metadata cannot approach 2.8 MiB of framing.
const minChunkRoomDiv = 4

// splitPaysOff reports whether a chunk whose re-copied framing is base bytes leaves
// enough room to be worth filling. When it does not, the caller abandons the split
// and ships the remainder as one over-cap part.
func splitPaysOff(base, maxBytes int) bool {
	return maxBytes-base >= maxBytes/minChunkRoomDiv
}

func countOver(rep *Report, abandoned bool) {
	if abandoned {
		rep.Abandoned++
	} else {
		rep.Oversize++
	}
}

// chunkBudget is the pdata-free half of every splitter below: the running size
// estimate, the abandon latch, the cut rules and the over-cap accounting. The pdata
// operations stay in the typed splitters.
type chunkBudget struct {
	max  int  // the cap every chunk is measured against
	cur  int  // the open chunk's estimated encoded size
	held int  // leaves in the open chunk, across its scopes
	open bool // a chunk is being filled
	// giveUp latches when the framing leaves too little room (splitPaysOff): the
	// cap checks are then skipped and everything still to pack goes into one part.
	giveUp bool
	rep    *Report
}

// abandonUnless latches giveUp when framing bytes would not pay off.
func (b *chunkBudget) abandonUnless(framing int) {
	if !splitPaysOff(framing, b.max) {
		b.giveUp = true
	}
}

// packScopes calls pack for each of a resource's n scopes: first those whose framing
// leaves room to split, then the others, latched, as one part. A part for each of
// the others would copy the resource framing once per scope, without bound.
func (b *chunkBudget) packScopes(n, resBase int, scopeSize func(i int) int, pack func(i, scopeBytes int), emit func()) {
	type sized struct{ i, scopeBytes int }
	var unsplittable []sized
	for i := range n {
		scopeBytes := scopeSize(i) + elemOverhead
		if !splitPaysOff(resBase+scopeBytes, b.max) {
			unsplittable = append(unsplittable, sized{i, scopeBytes})
			continue
		}
		pack(i, scopeBytes)
	}
	emit()
	if len(unsplittable) == 0 {
		return
	}
	b.giveUp = true
	for _, s := range unsplittable {
		pack(s.i, s.scopeBytes)
	}
	emit()
}

// reopen starts a fresh chunk whose fixed framing is base bytes.
func (b *chunkBudget) reopen(base int) {
	b.cur, b.held, b.open = base, 0, true
}

func (b *chunkBudget) add(leaf int) {
	b.cur += leaf
	b.held++
}

// cutBeforeScope reports whether the open chunk must be emitted before a scope
// costing scopeBytes is added. A chunk carries across scopes while they fit.
func (b *chunkBudget) cutBeforeScope(scopeBytes int) bool {
	return b.open && !b.giveUp && b.cur+scopeBytes > b.max
}

// cutBeforeItem reports whether the open chunk must be emitted before a leaf of
// item bytes, where base is the cost of a chunk holding only the current scope's
// identity. held > 0 alone is not enough: a chunk of leaf-less scopes' identities
// would take the leaf unchecked and go over the cap.
func (b *chunkBudget) cutBeforeItem(base, item int) bool {
	return !b.giveUp && (b.held > 0 || b.cur > base) && b.cur+item > b.max
}

// close ends the open chunk and reports whether there was one to emit. A chunk over
// the cap is counted only when its real encoded size is over too; size marshals, so
// it is asked only then.
func (b *chunkBudget) close(size func() int) bool {
	if !b.open {
		return false
	}
	b.open = false
	if b.cur > b.max && size() > b.max {
		countOver(b.rep, b.giveUp)
	}
	return true
}

// discard ends the open chunk without emitting it.
func (b *chunkBudget) discard() { b.open = false }

// Report accounts for what a split could not do: the two counts together are
// exactly the parts whose encoded size is over maxBytes. Both are zero for a payload
// that fits or splits cleanly. A collector is expected to reject the counted parts,
// so the caller should surface them.
type Report struct {
	// Oversize is the number of parts shipped over maxBytes because a single
	// leaf — one log record, span or data point, or a resource carrying no
	// scopes at all — is itself over the cap and nothing here can shrink it.
	Oversize int
	// Abandoned is the number of parts over the cap because a split was given up:
	// the framing of a resource's scopes, or of one metric, left too little room
	// for content. Such a part is not also counted in Oversize.
	Abandoned int
}

var (
	logMarshaler    plog.ProtoMarshaler
	metricMarshaler pmetric.ProtoMarshaler
	traceMarshaler  ptrace.ProtoMarshaler
)

// Logs partitions ld so each part's encoded size is <= maxBytes, preserving
// resource/scope grouping. A single record larger than maxBytes is emitted alone.
// maxBytes <= 0, or a payload already within the cap, returns ld unchanged.
func Logs(ld plog.Logs, maxBytes int) []plog.Logs {
	parts, _ := LogsWithReport(ld, maxBytes)
	return parts
}

// LogsWithReport is Logs plus the accounting of what the split could not do.
func LogsWithReport(ld plog.Logs, maxBytes int) ([]plog.Logs, Report) {
	var rep Report
	if maxBytes <= 0 || logMarshaler.LogsSize(ld) <= maxBytes {
		return []plog.Logs{ld}, rep
	}
	var out []plog.Logs
	cur := plog.NewLogs()
	curBytes := 0
	flush := func() {
		if cur.ResourceLogs().Len() > 0 {
			out = append(out, cur)
			cur = plog.NewLogs()
			curBytes = 0
		}
	}
	src := ld.ResourceLogs()
	for i := 0; i < src.Len(); i++ {
		rl := src.At(i)
		rlBytes := logMarshaler.ResourceLogsSize(rl) + elemOverhead
		if rlBytes <= maxBytes {
			if curBytes > 0 && curBytes+rlBytes > maxBytes {
				flush()
			}
			rl.CopyTo(cur.ResourceLogs().AppendEmpty())
			curBytes += rlBytes
			continue
		}
		flush()
		if rl.ScopeLogs().Len() == 0 {
			// No scopes to split by: send it whole, never silently dropped.
			part := plog.NewLogs()
			rl.CopyTo(part.ResourceLogs().AppendEmpty())
			out = append(out, part)
			if logMarshaler.LogsSize(part) > maxBytes { // see Report
				rep.Oversize++
			}
			continue
		}
		splitBigResourceLogs(rl, maxBytes, &out, &rep)
	}
	flush()
	// Backstop for the never-zero-parts invariant: zero parts would report the
	// export delivered while sending nothing.
	if len(out) == 0 && ld.ResourceLogs().Len() > 0 {
		rep.Oversize++
		return []plog.Logs{ld}, rep
	}
	return out, rep
}

// splitBigResourceLogs packs one over-large ResourceLogs' records into chunks, each
// carrying a copy of the resource and of the scopes it holds records for. A chunk
// carries across scopes: one per scope would turn an SDK payload with a scope per
// library into as many round trips.
func splitBigResourceLogs(rl plog.ResourceLogs, maxBytes int, out *[]plog.Logs, rep *Report) {
	// The resource only; each scope is added as the chunk takes it. Charging
	// every scope to every chunk could exceed the cap and give each record its
	// own part.
	resBase := logMarshaler.ResourceLogsSize(emptyScopesRL(rl)) + elemOverhead
	b := chunkBudget{max: maxBytes, rep: rep}
	var (
		ld   plog.Logs
		nrl  plog.ResourceLogs
		recs plog.LogRecordSlice
	)
	emit := func() {
		if b.close(func() int { return logMarshaler.LogsSize(ld) }) {
			*out = append(*out, ld)
		}
	}
	openChunk := func() {
		ld = plog.NewLogs()
		nrl = ld.ResourceLogs().AppendEmpty()
		rl.Resource().CopyTo(nrl.Resource())
		nrl.SetSchemaUrl(rl.SchemaUrl())
		b.reopen(resBase)
	}
	addScope := func(sl plog.ScopeLogs, scopeBytes int) {
		nsl := nrl.ScopeLogs().AppendEmpty()
		sl.Scope().CopyTo(nsl.Scope())
		nsl.SetSchemaUrl(sl.SchemaUrl())
		recs = nsl.LogRecords()
		b.cur += scopeBytes
	}
	sls := rl.ScopeLogs()
	scopeSize := func(i int) int { return logMarshaler.ScopeLogsSize(emptyRecordsSL(sls.At(i))) }
	b.packScopes(sls.Len(), resBase, scopeSize, func(i, scopeBytes int) {
		sl := sls.At(i)
		// An empty scope carries identity too, so it rides along in the chunk.
		if b.cutBeforeScope(scopeBytes) {
			emit()
		}
		if !b.open {
			openChunk()
		}
		addScope(sl, scopeBytes)
		lrs := sl.LogRecords()
		for j := 0; j < lrs.Len(); j++ {
			lr := lrs.At(j)
			recBytes := logMarshaler.LogRecordSize(lr) + elemOverhead
			if b.cutBeforeItem(resBase+scopeBytes, recBytes) {
				emit()
				openChunk()
				addScope(sl, scopeBytes)
			}
			lr.CopyTo(recs.AppendEmpty())
			b.add(recBytes)
		}
	}, emit)
}

// emptyScopesRL returns a copy of rl without scopes, for measuring.
func emptyScopesRL(rl plog.ResourceLogs) plog.ResourceLogs {
	tmp := plog.NewLogs()
	nrl := tmp.ResourceLogs().AppendEmpty()
	rl.Resource().CopyTo(nrl.Resource())
	nrl.SetSchemaUrl(rl.SchemaUrl())
	return nrl
}

// emptyRecordsSL returns a copy of sl without records, for measuring.
func emptyRecordsSL(sl plog.ScopeLogs) plog.ScopeLogs {
	nsl := plog.NewScopeLogs()
	sl.Scope().CopyTo(nsl.Scope())
	nsl.SetSchemaUrl(sl.SchemaUrl())
	return nsl
}

// Metrics partitions md so each part's encoded size is <= maxBytes, splitting an
// over-large resource by metric and an over-large metric by data point. A single
// data point over the cap is emitted alone. maxBytes <= 0, or a payload already
// within the cap, returns md unchanged.
func Metrics(md pmetric.Metrics, maxBytes int) []pmetric.Metrics {
	parts, _ := MetricsWithReport(md, maxBytes)
	return parts
}

// MetricsWithReport is Metrics plus the accounting of what the split could not do.
func MetricsWithReport(md pmetric.Metrics, maxBytes int) ([]pmetric.Metrics, Report) {
	var rep Report
	if maxBytes <= 0 || metricMarshaler.MetricsSize(md) <= maxBytes {
		return []pmetric.Metrics{md}, rep
	}
	var out []pmetric.Metrics
	cur := pmetric.NewMetrics()
	curBytes := 0
	flush := func() {
		if cur.ResourceMetrics().Len() > 0 {
			out = append(out, cur)
			cur = pmetric.NewMetrics()
			curBytes = 0
		}
	}
	src := md.ResourceMetrics()
	for i := 0; i < src.Len(); i++ {
		rm := src.At(i)
		rmBytes := metricMarshaler.ResourceMetricsSize(rm) + elemOverhead
		if rmBytes <= maxBytes {
			if curBytes > 0 && curBytes+rmBytes > maxBytes {
				flush()
			}
			rm.CopyTo(cur.ResourceMetrics().AppendEmpty())
			curBytes += rmBytes
			continue
		}
		flush()
		if rm.ScopeMetrics().Len() == 0 {
			// See Logs: a scope-less over-cap resource must still ship.
			part := pmetric.NewMetrics()
			rm.CopyTo(part.ResourceMetrics().AppendEmpty())
			out = append(out, part)
			if metricMarshaler.MetricsSize(part) > maxBytes { // see Report
				rep.Oversize++
			}
			continue
		}
		splitBigResourceMetrics(rm, maxBytes, &out, &rep)
	}
	flush()
	// A non-empty input must never yield zero parts (see Logs).
	if len(out) == 0 && md.ResourceMetrics().Len() > 0 {
		rep.Oversize++
		return []pmetric.Metrics{md}, rep
	}
	return out, rep
}

// splitBigResourceMetrics is splitBigResourceLogs for metrics.
func splitBigResourceMetrics(rm pmetric.ResourceMetrics, maxBytes int, out *[]pmetric.Metrics, rep *Report) {
	resBase := metricMarshaler.ResourceMetricsSize(emptyScopesRM(rm)) + elemOverhead
	b := chunkBudget{max: maxBytes, rep: rep}
	var (
		md     pmetric.Metrics
		nrm    pmetric.ResourceMetrics
		ms     pmetric.MetricSlice
		scopes int // scopes in the open chunk
	)
	emit := func() {
		if b.close(func() int { return metricMarshaler.MetricsSize(md) }) {
			*out = append(*out, md)
		}
	}
	openChunk := func() {
		md = pmetric.NewMetrics()
		nrm = md.ResourceMetrics().AppendEmpty()
		rm.Resource().CopyTo(nrm.Resource())
		nrm.SetSchemaUrl(rm.SchemaUrl())
		b.reopen(resBase)
		scopes = 0
	}
	addScope := func(sm pmetric.ScopeMetrics, scopeBytes int) {
		nsm := nrm.ScopeMetrics().AppendEmpty()
		sm.Scope().CopyTo(nsm.Scope())
		nsm.SetSchemaUrl(sm.SchemaUrl())
		ms = nsm.Metrics()
		b.cur += scopeBytes
		scopes++
	}
	sms := rm.ScopeMetrics()
	scopeSize := func(i int) int { return metricMarshaler.ScopeMetricsSize(emptyMetricsSM(sms.At(i))) }
	b.packScopes(sms.Len(), resBase, scopeSize, func(i, scopeBytes int) {
		sm := sms.At(i)
		base := resBase + scopeBytes // a chunk holding this scope alone
		if b.cutBeforeScope(scopeBytes) {
			emit()
		}
		if !b.open {
			openChunk()
		}
		addScope(sm, scopeBytes)
		metrics := sm.Metrics()
		for j := 0; j < metrics.Len(); j++ {
			if !b.open { // the data-point split below closed the chunk
				openChunk()
				addScope(sm, scopeBytes)
			}
			m := metrics.At(j)
			mBytes := metricMarshaler.MetricSize(m) + elemOverhead
			// A metric that cannot fit in a chunk of its own is split by data
			// point: a single family can be the whole payload.
			if !b.giveUp && base+mBytes > maxBytes && DataPointCount(m) > 1 {
				// Emit what is carried, unless it is only this scope's identity,
				// which the data-point chunks carry again.
				if b.held > 0 || scopes > 1 {
					emit()
				} else {
					b.discard()
				}
				splitBigMetric(m, base, maxBytes, rep, func() (pmetric.Metrics, pmetric.MetricSlice) {
					nmd := pmetric.NewMetrics()
					x := nmd.ResourceMetrics().AppendEmpty()
					rm.Resource().CopyTo(x.Resource())
					x.SetSchemaUrl(rm.SchemaUrl())
					nsm := x.ScopeMetrics().AppendEmpty()
					sm.Scope().CopyTo(nsm.Scope())
					nsm.SetSchemaUrl(sm.SchemaUrl())
					return nmd, nsm.Metrics()
				}, out)
				continue
			}
			if b.cutBeforeItem(base, mBytes) {
				emit()
				openChunk()
				addScope(sm, scopeBytes)
			}
			m.CopyTo(ms.AppendEmpty())
			b.add(mBytes)
		}
	}, emit)
}

// splitBigMetric packs one over-large metric's data points into chunks, each
// carrying a copy of the metric shell. base is the per-chunk cost of the
// resource/scope framing; newChunk yields an empty chunk carrying it.
func splitBigMetric(m pmetric.Metric, base, maxBytes int, rep *Report, newChunk func() (pmetric.Metrics, pmetric.MetricSlice), out *[]pmetric.Metrics) {
	shell := pmetric.NewMetric()
	CopyMetricShell(m, shell)
	metricBase := base + metricMarshaler.MetricSize(shell) + elemOverhead
	b := chunkBudget{max: maxBytes, rep: rep}
	// The shell is re-copied per chunk too, and its description is sender-chosen.
	b.abandonUnless(metricBase)
	var (
		md pmetric.Metrics
		nm pmetric.Metric
	)
	emit := func() {
		if b.close(func() int { return metricMarshaler.MetricsSize(md) }) {
			*out = append(*out, md)
		}
	}
	openChunk := func() {
		var ms pmetric.MetricSlice
		md, ms = newChunk()
		nm = ms.AppendEmpty()
		shell.CopyTo(nm)
		b.reopen(metricBase)
	}
	n, sizeOf, appendTo := pointAccessors(m)
	openChunk()
	for i := range n {
		dpBytes := sizeOf(i) + elemOverhead
		if b.cutBeforeItem(metricBase, dpBytes) {
			emit()
			openChunk()
		}
		appendTo(i, nm)
		b.add(dpBytes)
	}
	if b.held > 0 {
		emit()
	}
}

// CopyMetricShell copies everything of m except its data points into dst: name,
// description, unit, metadata, type, temporality and monotonicity. Append the points
// that belong under the shell to dst afterwards. m is not modified.
//
// Pass a new, empty dst. Data points it already holds are dropped, unless m is untyped
// (pmetric.MetricTypeEmpty): then dst keeps its own type and points.
func CopyMetricShell(m, dst pmetric.Metric) {
	dst.SetName(m.Name())
	dst.SetDescription(m.Description())
	dst.SetUnit(m.Unit())
	m.Metadata().CopyTo(dst.Metadata())
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		dst.SetEmptyGauge()
	case pmetric.MetricTypeSum:
		s := dst.SetEmptySum()
		s.SetIsMonotonic(m.Sum().IsMonotonic())
		s.SetAggregationTemporality(m.Sum().AggregationTemporality())
	case pmetric.MetricTypeHistogram:
		dst.SetEmptyHistogram().SetAggregationTemporality(m.Histogram().AggregationTemporality())
	case pmetric.MetricTypeExponentialHistogram:
		dst.SetEmptyExponentialHistogram().SetAggregationTemporality(m.ExponentialHistogram().AggregationTemporality())
	case pmetric.MetricTypeSummary:
		dst.SetEmptySummary()
	}
}

// DataPointCount is one metric's data-point count across all five metric types, and
// 0 for an untyped (pmetric.MetricTypeEmpty) metric.
func DataPointCount(m pmetric.Metric) int {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		return m.Gauge().DataPoints().Len()
	case pmetric.MetricTypeSum:
		return m.Sum().DataPoints().Len()
	case pmetric.MetricTypeHistogram:
		return m.Histogram().DataPoints().Len()
	case pmetric.MetricTypeExponentialHistogram:
		return m.ExponentialHistogram().DataPoints().Len()
	case pmetric.MetricTypeSummary:
		return m.Summary().DataPoints().Len()
	}
	return 0
}

// pointAccessors returns m's data-point count plus per-index size and copy helpers,
// uniform across the five metric types.
func pointAccessors(m pmetric.Metric) (n int, sizeOf func(int) int, appendTo func(int, pmetric.Metric)) {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		dps := m.Gauge().DataPoints()
		return dps.Len(),
			func(i int) int { return metricMarshaler.NumberDataPointSize(dps.At(i)) },
			func(i int, dst pmetric.Metric) { dps.At(i).CopyTo(dst.Gauge().DataPoints().AppendEmpty()) }
	case pmetric.MetricTypeSum:
		dps := m.Sum().DataPoints()
		return dps.Len(),
			func(i int) int { return metricMarshaler.NumberDataPointSize(dps.At(i)) },
			func(i int, dst pmetric.Metric) { dps.At(i).CopyTo(dst.Sum().DataPoints().AppendEmpty()) }
	case pmetric.MetricTypeHistogram:
		dps := m.Histogram().DataPoints()
		return dps.Len(),
			func(i int) int { return metricMarshaler.HistogramDataPointSize(dps.At(i)) },
			func(i int, dst pmetric.Metric) { dps.At(i).CopyTo(dst.Histogram().DataPoints().AppendEmpty()) }
	case pmetric.MetricTypeExponentialHistogram:
		dps := m.ExponentialHistogram().DataPoints()
		return dps.Len(),
			func(i int) int { return metricMarshaler.ExponentialHistogramDataPointSize(dps.At(i)) },
			func(i int, dst pmetric.Metric) {
				dps.At(i).CopyTo(dst.ExponentialHistogram().DataPoints().AppendEmpty())
			}
	case pmetric.MetricTypeSummary:
		dps := m.Summary().DataPoints()
		return dps.Len(),
			func(i int) int { return metricMarshaler.SummaryDataPointSize(dps.At(i)) },
			func(i int, dst pmetric.Metric) { dps.At(i).CopyTo(dst.Summary().DataPoints().AppendEmpty()) }
	}
	return 0, func(int) int { return 0 }, func(int, pmetric.Metric) {}
}

func emptyScopesRM(rm pmetric.ResourceMetrics) pmetric.ResourceMetrics {
	tmp := pmetric.NewMetrics()
	nrm := tmp.ResourceMetrics().AppendEmpty()
	rm.Resource().CopyTo(nrm.Resource())
	nrm.SetSchemaUrl(rm.SchemaUrl())
	return nrm
}

func emptyMetricsSM(sm pmetric.ScopeMetrics) pmetric.ScopeMetrics {
	nsm := pmetric.NewScopeMetrics()
	sm.Scope().CopyTo(nsm.Scope())
	nsm.SetSchemaUrl(sm.SchemaUrl())
	return nsm
}

// Traces partitions td so each part's encoded size is <= maxBytes, splitting an
// over-large resource by span. A single span over the cap is emitted alone.
// maxBytes <= 0, or a payload already within the cap, returns td unchanged.
func Traces(td ptrace.Traces, maxBytes int) []ptrace.Traces {
	parts, _ := TracesWithReport(td, maxBytes)
	return parts
}

// TracesWithReport is Traces plus the accounting of what the split could not do.
func TracesWithReport(td ptrace.Traces, maxBytes int) ([]ptrace.Traces, Report) {
	var rep Report
	if maxBytes <= 0 || traceMarshaler.TracesSize(td) <= maxBytes {
		return []ptrace.Traces{td}, rep
	}
	var out []ptrace.Traces
	cur := ptrace.NewTraces()
	curBytes := 0
	flush := func() {
		if cur.ResourceSpans().Len() > 0 {
			out = append(out, cur)
			cur = ptrace.NewTraces()
			curBytes = 0
		}
	}
	src := td.ResourceSpans()
	for i := 0; i < src.Len(); i++ {
		rs := src.At(i)
		rsBytes := traceMarshaler.ResourceSpansSize(rs) + elemOverhead
		if rsBytes <= maxBytes {
			if curBytes > 0 && curBytes+rsBytes > maxBytes {
				flush()
			}
			rs.CopyTo(cur.ResourceSpans().AppendEmpty())
			curBytes += rsBytes
			continue
		}
		flush()
		if rs.ScopeSpans().Len() == 0 {
			// See Logs: a scope-less over-cap resource must still ship.
			part := ptrace.NewTraces()
			rs.CopyTo(part.ResourceSpans().AppendEmpty())
			out = append(out, part)
			if traceMarshaler.TracesSize(part) > maxBytes { // see Report
				rep.Oversize++
			}
			continue
		}
		splitBigResourceSpans(rs, maxBytes, &out, &rep)
	}
	flush()
	// A non-empty input must never yield zero parts (see Logs).
	if len(out) == 0 && td.ResourceSpans().Len() > 0 {
		rep.Oversize++
		return []ptrace.Traces{td}, rep
	}
	return out, rep
}

// splitBigResourceSpans is splitBigResourceLogs for spans.
func splitBigResourceSpans(rs ptrace.ResourceSpans, maxBytes int, out *[]ptrace.Traces, rep *Report) {
	resBase := traceMarshaler.ResourceSpansSize(emptyScopesRS(rs)) + elemOverhead
	b := chunkBudget{max: maxBytes, rep: rep}
	var (
		td    ptrace.Traces
		nrs   ptrace.ResourceSpans
		spans ptrace.SpanSlice
	)
	emit := func() {
		if b.close(func() int { return traceMarshaler.TracesSize(td) }) {
			*out = append(*out, td)
		}
	}
	openChunk := func() {
		td = ptrace.NewTraces()
		nrs = td.ResourceSpans().AppendEmpty()
		rs.Resource().CopyTo(nrs.Resource())
		nrs.SetSchemaUrl(rs.SchemaUrl())
		b.reopen(resBase)
	}
	addScope := func(ss ptrace.ScopeSpans, scopeBytes int) {
		nss := nrs.ScopeSpans().AppendEmpty()
		ss.Scope().CopyTo(nss.Scope())
		nss.SetSchemaUrl(ss.SchemaUrl())
		spans = nss.Spans()
		b.cur += scopeBytes
	}
	sss := rs.ScopeSpans()
	scopeSize := func(i int) int { return traceMarshaler.ScopeSpansSize(emptySpansSS(sss.At(i))) }
	b.packScopes(sss.Len(), resBase, scopeSize, func(i, scopeBytes int) {
		ss := sss.At(i)
		if b.cutBeforeScope(scopeBytes) {
			emit()
		}
		if !b.open {
			openChunk()
		}
		addScope(ss, scopeBytes)
		src := ss.Spans()
		for j := 0; j < src.Len(); j++ {
			sp := src.At(j)
			spBytes := traceMarshaler.SpanSize(sp) + elemOverhead
			if b.cutBeforeItem(resBase+scopeBytes, spBytes) {
				emit()
				openChunk()
				addScope(ss, scopeBytes)
			}
			sp.CopyTo(spans.AppendEmpty())
			b.add(spBytes)
		}
	}, emit)
}

func emptyScopesRS(rs ptrace.ResourceSpans) ptrace.ResourceSpans {
	tmp := ptrace.NewTraces()
	nrs := tmp.ResourceSpans().AppendEmpty()
	rs.Resource().CopyTo(nrs.Resource())
	nrs.SetSchemaUrl(rs.SchemaUrl())
	return nrs
}

func emptySpansSS(ss ptrace.ScopeSpans) ptrace.ScopeSpans {
	nss := ptrace.NewScopeSpans()
	ss.Scope().CopyTo(nss.Scope())
	nss.SetSchemaUrl(ss.SchemaUrl())
	return nss
}
