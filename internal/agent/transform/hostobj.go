// SPDX-License-Identifier: MIT

package transform

// Lazy Starlark host objects over pdata. A script sees:
//
//	def transform(batch):
//	    for r in batch:            # records / spans / metrics
//	        if r.attributes["level"] == "debug": r.drop()
//	        r.resource["env"] = "prod"
//	        r.body = r.body.replace("secret", "*")   # logs
//
// Views alias the pdata, so mutations are in place. drop() marks the element; the
// engine prunes marked elements and emptied groups after the run.

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.starlark.net/starlark"

	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// DropMarker flags an element for post-run pruning. Logs, spans and data points carry
// it as an attribute; a metric carries it in the pdata Metadata map.
//
// Exported because the key is RESERVED: the prune cannot tell a script's mark from a
// sender's, so the ingest receivers must strip it at first receipt
// (otlpingest.ServerConfig.ReservedAttrs), or a sender's element would be deleted.
const DropMarker = "__kubescrape_drop__"

// --- attribute map view ---

// attrsView is a dict-like view over a pcommon.Map: get/set/delete of
// string/bool/int/float values.
type attrsView struct{ m pcommon.Map }

func (a attrsView) String() string        { return "attributes" }
func (a attrsView) Type() string          { return "attributes" }
func (a attrsView) Freeze()               {}
func (a attrsView) Truth() starlark.Bool  { return a.m.Len() > 0 }
func (a attrsView) Hash() (uint32, error) { return 0, errors.New("attributes are unhashable") }

func toStarlark(v pcommon.Value) starlark.Value {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return starlark.String(v.Str())
	case pcommon.ValueTypeBool:
		return starlark.Bool(v.Bool())
	case pcommon.ValueTypeInt:
		return starlark.MakeInt64(v.Int())
	case pcommon.ValueTypeDouble:
		return starlark.Float(v.Double())
	default:
		return starlark.String(v.AsString()) // maps/slices read as their JSON form
	}
}

func fromStarlark(dst pcommon.Value, v starlark.Value) error {
	switch x := v.(type) {
	case starlark.String:
		dst.SetStr(string(x))
	case starlark.Bool:
		dst.SetBool(bool(x))
	case starlark.Int:
		i, ok := x.Int64()
		if !ok {
			return errors.New("integer out of range")
		}
		dst.SetInt(i)
	case starlark.Float:
		dst.SetDouble(float64(x))
	default:
		return fmt.Errorf("unsupported attribute type %s", v.Type())
	}
	return nil
}

// Get implements attrs["k"]; missing keys return None (not an error).
func (a attrsView) Get(k starlark.Value) (starlark.Value, bool, error) {
	key, ok := starlark.AsString(k)
	if !ok {
		return nil, false, errors.New("attribute key must be a string")
	}
	v, found := a.m.Get(key)
	if !found {
		return starlark.None, true, nil
	}
	return toStarlark(v), true, nil
}

// Has implements `"k" in attrs`. It MUST exist: Starlark's IN operator otherwise falls
// back to Get, which reports found=true for a missing key, so `if "debug" in
// r.attributes: r.drop()` would drop EVERY record.
func (a attrsView) Has(k starlark.Value) (bool, error) {
	key, ok := starlark.AsString(k)
	if !ok {
		return false, errors.New("attribute key must be a string")
	}
	_, found := a.m.Get(key)
	return found, nil
}

// SetKey implements attrs["k"] = v; None deletes.
//
// Both act on EVERY occurrence of the key: a pushed payload may carry a key twice, and
// pdata's Remove and PutEmpty stop at the FIRST, so a sender could bypass a redaction
// by writing the attribute twice.
func (a attrsView) SetKey(k, v starlark.Value) error {
	key, ok := starlark.AsString(k)
	if !ok {
		return errors.New("attribute key must be a string")
	}
	if v == starlark.None {
		// Not Remove, which swaps the LAST entry into the hole.
		a.m.RemoveIf(func(k string, _ pcommon.Value) bool { return k == key })
		return nil
	}
	// Check convertibility BEFORE touching the map, so a failed assignment is a no-op.
	// PutEmpty overwrites first, so an error after it leaves an empty value behind, and
	// removing the key then would delete what was there.
	if err := convertible(v); err != nil {
		return err
	}
	// Drop only the LATER duplicates, so that the key keeps its position.
	seen := false
	a.m.RemoveIf(func(k string, _ pcommon.Value) bool {
		if k != key {
			return false
		}
		if !seen {
			seen = true
			return false
		}
		return true
	})
	return fromStarlark(a.m.PutEmpty(key), v)
}

// convertible reports whether fromStarlark would accept v. It must stay exhaustive
// against fromStarlark's switch.
func convertible(v starlark.Value) error {
	switch x := v.(type) {
	case starlark.String, starlark.Bool, starlark.Float:
		return nil
	case starlark.Int:
		if _, ok := x.Int64(); !ok {
			return errors.New("integer out of range")
		}
		return nil
	default:
		return fmt.Errorf("unsupported attribute type %s", v.Type())
	}
}

// --- shared element plumbing ---

type dropFn struct{ mark func() }

func (d dropFn) Name() string          { return "drop" }
func (d dropFn) String() string        { return "drop" }
func (d dropFn) Type() string          { return "builtin_function_or_method" }
func (d dropFn) Freeze()               {}
func (d dropFn) Truth() starlark.Bool  { return true }
func (d dropFn) Hash() (uint32, error) { return 0, errors.New("unhashable") }
func (d dropFn) CallInternal(*starlark.Thread, starlark.Tuple, []starlark.Tuple) (starlark.Value, error) {
	d.mark()
	return starlark.None, nil
}

// --- log batch ---

type logBatch struct {
	ld plog.Logs
	em MetricEmitter
}

func (b *logBatch) String() string        { return "log_batch" }
func (b *logBatch) Type() string          { return "log_batch" }
func (b *logBatch) Freeze()               {}
func (b *logBatch) Truth() starlark.Bool  { return true }
func (b *logBatch) Hash() (uint32, error) { return 0, errors.New("unhashable") }

// Iterate walks the batch's (resource, scope, record) positions lazily, so a script
// that breaks early pays only for what it visited.
//
// Each view is freshly allocated, never reused: a script may keep it past the iteration
// (`[r for r in batch if ...]`).
func (b *logBatch) Iterate() starlark.Iterator {
	return &logIter{rls: b.ld.ResourceLogs(), em: b.em}
}

type logIter struct {
	rls     plog.ResourceLogsSlice
	em      MetricEmitter
	i, j, k int
}

func (it *logIter) Next(v *starlark.Value) bool {
	for it.i < it.rls.Len() {
		rl := it.rls.At(it.i)
		sls := rl.ScopeLogs()
		if it.j >= sls.Len() {
			it.i, it.j, it.k = it.i+1, 0, 0
			continue
		}
		lrs := sls.At(it.j).LogRecords()
		if it.k >= lrs.Len() {
			it.j, it.k = it.j+1, 0
			continue
		}
		*v = &logRecord{lr: lrs.At(it.k), res: rl.Resource(), scope: sls.At(it.j).Scope(), em: it.em}
		it.k++
		return true
	}
	return false
}
func (it *logIter) Done() {}

type logRecord struct {
	lr    plog.LogRecord
	res   pcommon.Resource
	scope pcommon.InstrumentationScope
	em    MetricEmitter
}

func (r *logRecord) String() string        { return "log_record" }
func (r *logRecord) Type() string          { return "log_record" }
func (r *logRecord) Freeze()               {}
func (r *logRecord) Truth() starlark.Bool  { return true }
func (r *logRecord) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (r *logRecord) AttrNames() []string {
	return []string{
		"attributes", "body", "drop", "emit_metric", "observed_time_unix_nano",
		"resource", "route", "scope_name", "severity_number", "severity_text",
		"span_id", "time_unix_nano", "trace_id",
	}
}

func (r *logRecord) Attr(name string) (starlark.Value, error) {
	switch name {
	case "body":
		return starlark.String(r.lr.Body().AsString()), nil
	case "severity_text":
		return starlark.String(r.lr.SeverityText()), nil
	case "severity_number":
		return starlark.MakeInt(int(r.lr.SeverityNumber())), nil
	case "attributes":
		return attrsView{r.lr.Attributes()}, nil
	case "resource":
		return attrsView{r.res.Attributes()}, nil
	case "drop":
		return dropFn{mark: func() { r.lr.Attributes().PutBool(DropMarker, true) }}, nil
	case "route":
		return routeFn(r.res), nil
	case "emit_metric":
		return emitFn(r.res, r.em), nil
	case "time_unix_nano":
		return starlark.MakeInt64(int64(r.lr.Timestamp())), nil
	case "observed_time_unix_nano":
		return starlark.MakeInt64(int64(r.lr.ObservedTimestamp())), nil
	case "trace_id":
		return hexID(r.lr.TraceID().String(), r.lr.TraceID().IsEmpty()), nil
	case "span_id":
		return hexID(r.lr.SpanID().String(), r.lr.SpanID().IsEmpty()), nil
	case "scope_name":
		return starlark.String(r.scope.Name()), nil
	}
	return nil, nil
}

func (r *logRecord) SetField(name string, v starlark.Value) error {
	switch name {
	case "body":
		s, ok := starlark.AsString(v)
		if !ok {
			return errors.New("body must be a string")
		}
		r.lr.Body().SetStr(s)
		return nil
	case "severity_text":
		s, ok := starlark.AsString(v)
		if !ok {
			return errors.New("severity_text must be a string")
		}
		r.lr.SetSeverityText(s)
		return nil
	case "severity_number":
		n, ok := v.(starlark.Int)
		if !ok {
			return errors.New("severity_number must be an int")
		}
		i, _ := n.Int64()
		r.lr.SetSeverityNumber(plog.SeverityNumber(i))
		return nil
	case "time_unix_nano", "observed_time_unix_nano":
		n, ok := v.(starlark.Int)
		if !ok {
			return fmt.Errorf("%s must be an int (unix nanoseconds)", name)
		}
		i, ok := n.Int64()
		if !ok || i < 0 {
			return fmt.Errorf("%s out of range", name)
		}
		if name == "time_unix_nano" {
			r.lr.SetTimestamp(pcommon.Timestamp(i))
		} else {
			r.lr.SetObservedTimestamp(pcommon.Timestamp(i))
		}
		return nil
	}
	return fmt.Errorf("cannot set %s", name)
}

// hexID renders a trace/span id for scripts: the lowercase hex string, or None for the
// zero id.
func hexID(hex string, empty bool) starlark.Value {
	if empty {
		return starlark.None
	}
	return starlark.String(hex)
}

// --- trace batch ---

type traceBatch struct {
	td ptrace.Traces
	em MetricEmitter
}

func (b *traceBatch) String() string        { return "trace_batch" }
func (b *traceBatch) Type() string          { return "trace_batch" }
func (b *traceBatch) Freeze()               {}
func (b *traceBatch) Truth() starlark.Bool  { return true }
func (b *traceBatch) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (b *traceBatch) Iterate() starlark.Iterator {
	return &spanIter{rss: b.td.ResourceSpans(), em: b.em}
}

type spanIter struct {
	rss     ptrace.ResourceSpansSlice
	em      MetricEmitter
	i, j, k int
}

func (it *spanIter) Next(v *starlark.Value) bool {
	for it.i < it.rss.Len() {
		rs := it.rss.At(it.i)
		sss := rs.ScopeSpans()
		if it.j >= sss.Len() {
			it.i, it.j, it.k = it.i+1, 0, 0
			continue
		}
		sps := sss.At(it.j).Spans()
		if it.k >= sps.Len() {
			it.j, it.k = it.j+1, 0
			continue
		}
		*v = &spanObj{sp: sps.At(it.k), res: rs.Resource(), em: it.em}
		it.k++
		return true
	}
	return false
}
func (it *spanIter) Done() {}

type spanObj struct {
	sp  ptrace.Span
	res pcommon.Resource
	em  MetricEmitter
}

func (s *spanObj) String() string        { return "span" }
func (s *spanObj) Type() string          { return "span" }
func (s *spanObj) Freeze()               {}
func (s *spanObj) Truth() starlark.Bool  { return true }
func (s *spanObj) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (s *spanObj) AttrNames() []string { return slices.Clone(spanObjAttrNames) }

// spanReadFields are the READ-ONLY span fields spanReadAttr resolves, shared by the
// traces batch's spanObj and the sample hook's sampleSpanObj so that the two views
// cannot differ in what they read.
var spanReadFields = []string{"duration_ms", "kind", "name", "span_id", "status_code", "status_message", "trace_id"}

var (
	spanObjAttrNames    = spanAttrNames("attributes", "drop", "emit_metric", "resource", "route")
	sampleSpanAttrNames = spanAttrNames("attributes", "resource")
)

func spanAttrNames(extra ...string) []string {
	names := append(slices.Clone(spanReadFields), extra...)
	slices.Sort(names)
	return names
}

// spanReadAttr resolves one of spanReadFields on sp; ok is false for any other name.
func spanReadAttr(sp ptrace.Span, name string) (v starlark.Value, ok bool) {
	switch name {
	case "name":
		return starlark.String(sp.Name()), true
	case "kind":
		return starlark.String(spanKind(sp.Kind())), true
	case "status_code":
		return starlark.MakeInt(int(sp.Status().Code())), true
	case "status_message":
		return starlark.String(sp.Status().Message()), true
	case "duration_ms":
		return spanDurationMs(sp), true
	case "trace_id":
		return hexID(sp.TraceID().String(), sp.TraceID().IsEmpty()), true
	case "span_id":
		return hexID(sp.SpanID().String(), sp.SpanID().IsEmpty()), true
	}
	return nil, false
}

// spanKind names the kind for scripts, in the spanmetrics/OTLP spelling.
func spanKind(k ptrace.SpanKind) string {
	switch k {
	case ptrace.SpanKindInternal:
		return "internal"
	case ptrace.SpanKindServer:
		return "server"
	case ptrace.SpanKindClient:
		return "client"
	case ptrace.SpanKindProducer:
		return "producer"
	case ptrace.SpanKindConsumer:
		return "consumer"
	}
	return "unspecified"
}

func (s *spanObj) Attr(name string) (starlark.Value, error) {
	switch name {
	case "attributes":
		return attrsView{s.sp.Attributes()}, nil
	case "resource":
		return attrsView{s.res.Attributes()}, nil
	case "drop":
		return dropFn{mark: func() { s.sp.Attributes().PutBool(DropMarker, true) }}, nil
	case "route":
		return routeFn(s.res), nil
	case "emit_metric":
		return emitFn(s.res, s.em), nil
	}
	if v, ok := spanReadAttr(s.sp, name); ok {
		return v, nil
	}
	return nil, nil
}

// spanDurationMs is a span's duration in milliseconds. A span without a start
// or an end, or a clock-skewed one, reads as 0, the rule cumagg.SpanSeconds and tailsample's
// latency policy apply, not as a huge negative number.
func spanDurationMs(sp ptrace.Span) starlark.Float {
	start, end := sp.StartTimestamp(), sp.EndTimestamp()
	if start == 0 || end <= start {
		return 0
	}
	return starlark.Float(float64(end-start) / 1e6)
}

func (s *spanObj) SetField(name string, v starlark.Value) error {
	if name == "name" {
		str, ok := starlark.AsString(v)
		if !ok {
			return errors.New("name must be a string")
		}
		s.sp.SetName(str)
		return nil
	}
	return fmt.Errorf("cannot set %s", name)
}

// --- metric batch ---

type metricBatch struct {
	md pmetric.Metrics
	em MetricEmitter
}

func (b *metricBatch) String() string        { return "metric_batch" }
func (b *metricBatch) Type() string          { return "metric_batch" }
func (b *metricBatch) Freeze()               {}
func (b *metricBatch) Truth() starlark.Bool  { return true }
func (b *metricBatch) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (b *metricBatch) Iterate() starlark.Iterator {
	return &metricIter{rms: b.md.ResourceMetrics(), em: b.em}
}

type metricIter struct {
	rms     pmetric.ResourceMetricsSlice
	em      MetricEmitter
	i, j, k int
}

func (it *metricIter) Next(v *starlark.Value) bool {
	for it.i < it.rms.Len() {
		rm := it.rms.At(it.i)
		sms := rm.ScopeMetrics()
		if it.j >= sms.Len() {
			it.i, it.j, it.k = it.i+1, 0, 0
			continue
		}
		mets := sms.At(it.j).Metrics()
		if it.k >= mets.Len() {
			it.j, it.k = it.j+1, 0
			continue
		}
		*v = &metricObj{m: mets.At(it.k), res: rm.Resource(), em: it.em}
		it.k++
		return true
	}
	return false
}
func (it *metricIter) Done() {}

type metricObj struct {
	m   pmetric.Metric
	res pcommon.Resource
	em  MetricEmitter
}

func (m *metricObj) String() string        { return "metric" }
func (m *metricObj) Type() string          { return "metric" }
func (m *metricObj) Freeze()               {}
func (m *metricObj) Truth() starlark.Bool  { return true }
func (m *metricObj) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (m *metricObj) AttrNames() []string {
	return []string{"datapoints", "description", "drop", "emit_metric", "name", "resource", "route", "type", "unit"}
}

// metricType names the metric's data shape for scripts.
func metricType(m pmetric.Metric) string {
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		return "gauge"
	case pmetric.MetricTypeSum:
		return "sum"
	case pmetric.MetricTypeHistogram:
		return "histogram"
	case pmetric.MetricTypeExponentialHistogram:
		return "exponential_histogram"
	case pmetric.MetricTypeSummary:
		return "summary"
	}
	return "empty"
}

func (m *metricObj) Attr(name string) (starlark.Value, error) {
	switch name {
	case "name":
		return starlark.String(m.m.Name()), nil
	case "type":
		return starlark.String(metricType(m.m)), nil
	case "unit":
		return starlark.String(m.m.Unit()), nil
	case "description":
		return starlark.String(m.m.Description()), nil
	case "resource":
		return attrsView{m.res.Attributes()}, nil
	case "datapoints":
		return &datapoints{m: m.m}, nil
	case "route":
		return routeFn(m.res), nil
	case "emit_metric":
		return emitFn(m.res, m.em), nil
	case "drop":
		// Mark in the Metadata map, NOT the name: `m.drop(); m.name = "x"` would
		// un-drop the metric. A marked metric is pruned whole, so the marker never
		// reaches the wire.
		return dropFn{mark: func() { m.m.Metadata().PutBool(DropMarker, true) }}, nil
	}
	return nil, nil
}

func (m *metricObj) SetField(name string, v starlark.Value) error {
	s, ok := starlark.AsString(v)
	if !ok {
		return fmt.Errorf("%s must be a string", name)
	}
	switch name {
	case "name":
		m.m.SetName(s)
	case "unit":
		m.m.SetUnit(s)
	case "description":
		m.m.SetDescription(s)
	default:
		return fmt.Errorf("cannot set %s", name)
	}
	return nil
}

// datapoints is the iterable view of a metric's data points, across all five pdata
// types.
type datapoints struct{ m pmetric.Metric }

func (d *datapoints) String() string        { return "datapoints" }
func (d *datapoints) Type() string          { return "datapoints" }
func (d *datapoints) Freeze()               {}
func (d *datapoints) Truth() starlark.Bool  { return d.Len() > 0 }
func (d *datapoints) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (d *datapoints) Len() int { return otlpsplit.DataPointCount(d.m) }

func (d *datapoints) Iterate() starlark.Iterator {
	return &dpIter{m: d.m}
}

type dpIter struct {
	m pmetric.Metric
	i int
}

func (it *dpIter) Next(v *starlark.Value) bool {
	if it.i >= otlpsplit.DataPointCount(it.m) {
		return false
	}
	i := it.i
	it.i++
	switch it.m.Type() {
	case pmetric.MetricTypeGauge:
		p := it.m.Gauge().DataPoints().At(i)
		*v = &dpObj{attrs: p.Attributes(), num: p, scalar: true}
	case pmetric.MetricTypeSum:
		p := it.m.Sum().DataPoints().At(i)
		*v = &dpObj{attrs: p.Attributes(), num: p, scalar: true}
	case pmetric.MetricTypeHistogram:
		*v = &dpObj{attrs: it.m.Histogram().DataPoints().At(i).Attributes()}
	case pmetric.MetricTypeExponentialHistogram:
		*v = &dpObj{attrs: it.m.ExponentialHistogram().DataPoints().At(i).Attributes()}
	case pmetric.MetricTypeSummary:
		*v = &dpObj{attrs: it.m.Summary().DataPoints().At(i).Attributes()}
	default:
		return false
	}
	return true
}
func (it *dpIter) Done() {}

// dpObj is one data point. scalar is false for the bucketed kinds; num is then the zero
// value and is never read.
type dpObj struct {
	attrs  pcommon.Map
	num    pmetric.NumberDataPoint
	scalar bool
}

func (p *dpObj) String() string        { return "datapoint" }
func (p *dpObj) Type() string          { return "datapoint" }
func (p *dpObj) Freeze()               {}
func (p *dpObj) Truth() starlark.Bool  { return true }
func (p *dpObj) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (p *dpObj) AttrNames() []string { return []string{"attributes", "drop", "value"} }

func (p *dpObj) Attr(name string) (starlark.Value, error) {
	switch name {
	case "attributes":
		return attrsView{p.attrs}, nil
	case "value":
		if !p.scalar {
			return starlark.None, nil
		}
		if p.num.ValueType() == pmetric.NumberDataPointValueTypeInt {
			return starlark.MakeInt64(p.num.IntValue()), nil
		}
		return starlark.Float(p.num.DoubleValue()), nil
	case "drop":
		return dropFn{mark: func() { p.attrs.PutBool(DropMarker, true) }}, nil
	}
	return nil, nil
}

func (p *dpObj) SetField(name string, v starlark.Value) error {
	if name != "value" {
		return fmt.Errorf("cannot set %s", name)
	}
	if !p.scalar {
		return errors.New("cannot set value on a bucketed data point")
	}
	switch x := v.(type) {
	case starlark.Int:
		i, ok := x.Int64()
		if !ok {
			return errors.New("value out of int64 range")
		}
		p.num.SetIntValue(i)
	case starlark.Float:
		p.num.SetDoubleValue(float64(x))
	default:
		return errors.New("value must be a number")
	}
	return nil
}

// routeFn is the route("name") verb: it stamps the item's RESOURCE with
// route.ScriptMarker, which the router honors before its globs and strips. Routing is
// per resource, so routing one record routes its whole group.
func routeFn(res pcommon.Resource) starlark.Value {
	return starlark.NewBuiltin("route", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := budgetOf(th).overtime(); err != nil {
			return nil, positioned(th, err)
		}
		var name string
		if err := starlark.UnpackPositionalArgs(b.Name(), args, kwargs, 1, &name); err != nil {
			return nil, err
		}
		res.Attributes().PutStr(route.ScriptMarker, name)
		return starlark.None, nil
	})
}

// emitFn is the emit_metric(name, value, labels={}) verb: one observation into a metric
// DECLARED in the logMetrics config, grouped under this item's resource. An undeclared
// name is a script error.
//
// It counts once per script RUN, not per record: every retry that re-runs the script
// emits again. A count that must stay exact across outages needs a logMetrics rule
// instead.
func emitFn(res pcommon.Resource, em MetricEmitter) starlark.Value {
	return starlark.NewBuiltin("emit_metric", func(th *starlark.Thread, b *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		bud := budgetOf(th)
		if err := bud.overtime(); err != nil {
			return nil, positioned(th, err)
		}
		var name string
		var value starlark.Value
		var lblDict *starlark.Dict
		if err := starlark.UnpackArgs(b.Name(), args, kwargs, "name", &name, "value", &value, "labels?", &lblDict); err != nil {
			return nil, err
		}
		var f float64
		switch x := value.(type) {
		case starlark.Int:
			i, ok := x.Int64()
			if !ok {
				return nil, errors.New("emit_metric: value out of range")
			}
			f = float64(i)
		case starlark.Float:
			f = float64(x)
		default:
			return nil, errors.New("emit_metric: value must be a number")
		}
		lbls, err := emitLabels(th, lblDict)
		if err != nil {
			return nil, err
		}
		if em == nil {
			return nil, fmt.Errorf("emit_metric %q: no logMetrics section is configured", name)
		}
		attrs := res.Attributes()
		if n := attrs.Len(); n > maxEmitResourceAttrs {
			emitTooWide(name, n)
			return starlark.None, nil
		}
		if err := em.EmitDirect(name, f, lbls, attrs); err != nil {
			return nil, err
		}
		return starlark.None, nil
	})
}

// maxEmitResourceAttrs bounds the width of the resource an observation is grouped
// under. An ingested resource is as wide as its sender chose, and the store's identity
// for more than 64 attributes is a QUADRATIC fold (metrics/resource.go), paid inside
// one uninterruptible call and partly under the series lock: 40,000 attributes held an
// export for 7.7 s. 1024 costs ~5 ms.
const maxEmitResourceAttrs = 1024

// emitWideGate throttles emitTooWide's warning.
var emitWideGate logdedupe.Throttle

// emitTooWide counts an emit_metric call refused for its resource's width. A SKIP
// rather than a script error: an error fails the export and the producer retries it, so
// a width the SENDER controls would stop the whole signal.
func emitTooWide(name string, attrs int) {
	obs.TransformEmitSkipped.Inc()
	if emitWideGate.Allow(time.Minute) {
		slog.Warn("emit_metric skipped an observation: the item's resource is too wide to key a series on "+
			"(the data itself is still exported; drop or trim the sender's resource attributes)",
			"metric", name, "attributes", attrs, "limit", maxEmitResourceAttrs)
	}
}

// maxEmitLabels bounds the labels ONE emit_metric call may carry: building the set is
// quadratic in the count, inside one uninterruptible call (32Ki labels took 3.4 s). 64
// is twice Mimir's default limit per series.
const maxEmitLabels = 64

// emitLabels materialises emit_metric's labels dict, charged. The dict itself is
// unbounded, since setitem is an uncharged residual (limits.go).
func emitLabels(th *starlark.Thread, d *starlark.Dict) (map[string]string, error) {
	if d == nil {
		return nil, nil
	}
	bud := budgetOf(th)
	if d.Len() > maxEmitLabels {
		return nil, positioned(th, fmt.Errorf("emit_metric: %d labels is over the %d-label limit for one observation", d.Len(), maxEmitLabels))
	}
	if err := bud.project(satMul(int64(d.Len()), 2*bytesPerValue)); err != nil {
		return nil, positioned(th, err)
	}
	lbls := make(map[string]string, d.Len())
	cost := int64(0)
	iter := d.Iterate()
	defer iter.Done()
	var key starlark.Value
	for iter.Next(&key) {
		k, ok := starlark.AsString(key)
		if !ok {
			return nil, errors.New("emit_metric: label keys must be strings")
		}
		val, found, err := d.Get(key)
		if err != nil || !found {
			continue
		}
		// A string label costs only the map's two slots; a non-string one is RENDERED,
		// so it is projected first.
		v, ok := starlark.AsString(val)
		cost += 2 * bytesPerValue
		if !ok {
			// Projected against what is left AFTER the labels already built (cost).
			sz, deep := renderSize(val, bud.valueCeiling(cost))
			if err := bud.checkRender(sz, deep, cost); err != nil {
				return nil, positioned(th, fmt.Errorf("emit_metric: label %q: %w", k, err))
			}
			v = val.String()
			cost += int64(len(v))
		}
		lbls[k] = v
		// Refuse as the map fills: the projection above models only the slots.
		if err := bud.project(cost); err != nil {
			return nil, positioned(th, err)
		}
	}
	if err := bud.spend(cost); err != nil {
		return nil, positioned(th, err)
	}
	return lbls, nil
}
