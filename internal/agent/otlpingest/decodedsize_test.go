// SPDX-License-Identifier: MIT

package otlpingest

// The decoded-structure estimate (decodedsize.go) and the two doors that
// charge it. The estimate must cover what a decode retains for every repeated
// sub-message pdata materialises, and the charge must be taken before the
// decode, or it does not bound the peak.

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// The three OTLP Export methods, for pushing hand-built wire bytes (rawProto).
const (
	logsExportMethod    = "/opentelemetry.proto.collector.logs.v1.LogsService/Export"
	metricsExportMethod = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"
	tracesExportMethod  = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
)

// wf is one length-delimited field; wrep is n copies of it. Shapes are raw
// wire bytes because pdata's Map API dedupes keys and so cannot produce
// repeated empty KeyValues, the shape that amplifies most.
func wf(num int, payload []byte) []byte { return protoField(nil, num, payload) }

func wrep(num int, payload []byte, n int) []byte {
	one := wf(num, payload)
	out := make([]byte, 0, len(one)*n)
	for range n {
		out = append(out, one...)
	}
	return out
}

// nest wraps payload in one message per field number, outermost first, so payload
// sits at wire depth len(path).
func nest(path []int, payload []byte) []byte {
	for _, num := range slices.Backward(path) {
		payload = wf(num, payload)
	}
	return payload
}

// amplifierShape is one wire payload of a single repeated sub-message.
type amplifierShape struct {
	name   string
	signal string
	body   []byte
}

func (a amplifierShape) size() int64 {
	switch a.signal {
	case "metrics":
		return decodedMetricsSize(a.body)
	case "traces":
		return decodedTracesSize(a.body)
	}
	return decodedLogsSize(a.body)
}

// decode unmarshals the body the way the receiver does.
func (a amplifierShape) decode() (any, error) {
	switch a.signal {
	case "metrics":
		r := pmetricotlp.NewExportRequest()
		return r, r.UnmarshalProto(a.body)
	case "traces":
		r := ptraceotlp.NewExportRequest()
		return r, r.UnmarshalProto(a.body)
	}
	r := plogotlp.NewExportRequest()
	return r, r.UnmarshalProto(a.body)
}

func (a amplifierShape) method() string {
	switch a.signal {
	case "metrics":
		return metricsExportMethod
	case "traces":
		return tracesExportMethod
	}
	return logsExportMethod
}

func (a amplifierShape) path() string { return "/v1/" + a.signal }

// oldModelSize counts only resources, scopes and items. It stays tiny for the
// uncounted amplifier shapes, whose decode does not.
func (a amplifierShape) oldModelSize(t *testing.T) int64 {
	t.Helper()
	v, err := a.decode()
	if err != nil {
		t.Fatalf("%s: fixture does not decode: %v", a.name, err)
	}
	var res, scopes, items int
	switch r := v.(type) {
	case plogotlp.ExportRequest:
		ld := r.Logs()
		res = ld.ResourceLogs().Len()
		for i := 0; i < res; i++ {
			sls := ld.ResourceLogs().At(i).ScopeLogs()
			scopes += sls.Len()
			for j := 0; j < sls.Len(); j++ {
				items += sls.At(j).LogRecords().Len()
			}
		}
	case pmetricotlp.ExportRequest:
		md := r.Metrics()
		res = md.ResourceMetrics().Len()
		for i := 0; i < res; i++ {
			sms := md.ResourceMetrics().At(i).ScopeMetrics()
			scopes += sms.Len()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				items += ms.Len()
				for k := 0; k < ms.Len(); k++ {
					items += otlpsplit.DataPointCount(ms.At(k))
				}
			}
		}
	case ptraceotlp.ExportRequest:
		td := r.Traces()
		res = td.ResourceSpans().Len()
		for i := 0; i < res; i++ {
			sss := td.ResourceSpans().At(i).ScopeSpans()
			scopes += sss.Len()
			for j := 0; j < sss.Len(); j++ {
				items += sss.At(j).Spans().Len()
			}
		}
	}
	return int64(res*decodedResourceBytes + scopes*decodedScopeBytes + items*decodedItemBytes)
}

// amplifierShapes is every repeated sub-message the decode materialises, at n
// elements each, split by whether oldModelSize counts it.
func amplifierShapes(n int) (counted, uncounted []amplifierShape) {
	logs := func(name string, body []byte) amplifierShape { return amplifierShape{name, "logs", body} }
	metrics := func(name string, body []byte) amplifierShape { return amplifierShape{name, "metrics", body} }
	traces := func(name string, body []byte) amplifierShape { return amplifierShape{name, "traces", body} }

	// request -> resource_logs(1) -> scope_logs(2) -> log_records(2)
	record := func(rec []byte) []byte { return wf(1, wf(2, wf(2, rec))) }
	// request -> resource_metrics(1) -> scope_metrics(2) -> metrics(2)
	metric := func(m []byte) []byte { return wf(1, wf(2, wf(2, m))) }
	// request -> resource_spans(1) -> scope_spans(2) -> spans(2)
	span := func(s []byte) []byte { return wf(1, wf(2, wf(2, s))) }
	// body -> array_value(5) -> values(1), each holding v
	array := func(v []byte) []byte { return record(wf(5, wf(5, wrep(1, v, n)))) }
	fixed64 := func(num uint64) []byte { return append(wireTag(num, 1), make([]byte, 8)...) }

	counted = []amplifierShape{
		logs("resources", wrep(1, wf(2, wf(2, nil)), n)),
		logs("records", wf(1, wf(2, wrep(2, nil, n)))),
		logs("empty scopes", wf(1, wrep(2, nil, n))),
		logs("deprecated log scopes", wf(1, wrep(1000, nil, n))),
		metrics("deprecated metric scopes", wf(1, wrep(1000, nil, n))),
		traces("deprecated span scopes", wf(1, wrep(1000, nil, n))),
		metrics("empty metrics", wf(1, wf(2, wrep(2, nil, n)))),
		metrics("gauge points", metric(wf(5, wrep(1, nil, n)))),
		metrics("sum points", metric(wf(7, wrep(1, nil, n)))),
		metrics("histogram points", metric(wf(9, wrep(1, nil, n)))),
		metrics("exponential histogram points", metric(wf(10, wrep(1, nil, n)))),
		metrics("summary points", metric(wf(11, wrep(1, nil, n)))),
		traces("spans", wf(1, wf(2, wrep(2, nil, n)))),
	}
	uncounted = []amplifierShape{
		logs("record attributes", record(wrep(6, nil, n))),
		logs("resource attributes", wf(1, wf(1, wrep(1, nil, n)))),
		logs("scope attributes", wf(1, wf(2, wf(1, wrep(3, nil, n))))),
		logs("resource entity refs", wf(1, wf(1, wrep(3, nil, n)))),
		logs("entity id keys", wf(1, wf(1, wf(3, wrep(3, nil, n))))),
		logs("entity description keys", wf(1, wf(1, wf(3, wrep(4, nil, n))))),
		logs("array body elements", array(nil)),
		logs("string elements", array(wf(1, nil))),
		logs("bytes elements", array(wf(7, nil))),
		logs("bool elements", array([]byte{2 << 3, 0})),
		logs("int elements", array([]byte{3 << 3, 0})),
		logs("string-index elements", array([]byte{8 << 3, 0})),
		logs("double elements", array(fixed64(4))),
		logs("array elements", array(wf(5, nil))),
		logs("kvlist elements", array(wf(6, nil))),
		logs("kvlist body entries", record(wf(5, wf(6, wrep(1, nil, n))))),
		logs("string-valued attributes", record(wrep(6, wf(2, wf(1, nil)), n))),
		metrics("point attributes", metric(wf(5, wf(1, wrep(7, nil, n))))),
		metrics("exemplars", metric(wf(5, wf(1, wrep(5, nil, n))))),
		metrics("exemplar attributes", metric(wf(5, wf(1, wf(5, wrep(7, nil, n)))))),
		metrics("metric metadata", metric(wrep(12, nil, n))),
		metrics("histogram point attributes", metric(wf(9, wf(1, wrep(9, nil, n))))),
		metrics("histogram exemplars", metric(wf(9, wf(1, wrep(8, nil, n))))),
		metrics("exponential point attributes", metric(wf(10, wf(1, wrep(1, nil, n))))),
		metrics("exponential exemplars", metric(wf(10, wf(1, wrep(11, nil, n))))),
		metrics("exponential buckets", metric(wf(10, wf(1, wf(8, wf(2, make([]byte, n))))))),
		metrics("negative exponential buckets", metric(wf(10, wf(1, wf(9, wf(2, make([]byte, n))))))),
		metrics("unpacked exponential buckets", metric(wf(10, wf(1, wf(8, bytes.Repeat([]byte{2 << 3, 0}, n)))))),
		metrics("summary quantiles", metric(wf(11, wf(1, wrep(6, nil, n))))),
		metrics("summary point attributes", metric(wf(11, wf(1, wrep(7, nil, n))))),
		traces("span attributes", span(wrep(9, nil, n))),
		traces("span events", span(wrep(11, nil, n))),
		traces("span links", span(wrep(13, nil, n))),
		traces("span event attributes", span(wf(11, wrep(3, nil, n)))),
		traces("span link attributes", span(wf(13, wrep(4, nil, n)))),
	}
	return counted, uncounted
}

// liveHeapOf is the live-heap delta across a decode, with the result kept
// alive past the second measurement.
func liveHeapOf(t *testing.T, decode func() (any, error)) int64 {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	keep, err := decode()
	if err != nil {
		t.Fatalf("fixture does not decode: %v", err)
	}
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(keep)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

// The estimate must cover what the decode retains, shape by shape; this fails
// when a pdata upgrade grows a struct. The shapes are structure only (empty
// elements) because that is all the estimate charges: string content is the
// raw budget's.
func TestWireEstimateCoversTheDecodedHeap(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping shifts heap measurements")
	}
	const n = 1 << 15
	// Measured est/live bottoms out around 1.2. A list just past a doubling
	// retains up to 2x its elements, which is the one way a sender can push the
	// ratio down.
	const floor = 0.85
	counted, uncounted := amplifierShapes(n)
	for _, sh := range append(counted, uncounted...) {
		t.Run(sh.name, func(t *testing.T) {
			est := sh.size()
			live := liveHeapOf(t, sh.decode)
			if float64(est) < floor*float64(live) {
				t.Errorf("%d wire bytes decode to %d live bytes but are estimated at %d (%.2fx): "+
					"the decoded budget under-charges this shape", len(sh.body), live, est, float64(est)/float64(live))
			}
		})
	}
}

// Every field of every message, against literal byte counts: a field that is not
// walked, a charge that is lost and a field that is charged by mistake all fail.
func TestEstimateChargesEachFieldExactly(t *testing.T) {
	// The payload of every length-delimited field. Its fields 1 to 4 make the
	// estimate depend on which message the walk takes it for: a KeyValue costs 80,
	// an AnyValue 16, a Resource 176, a scope 64, an entity ref 176. As packed bucket
	// counts it is 11 varints in 12 bytes.
	probe := concatBytes(wf(1, nil), wf(2, wf(1, nil)), wf(3, nil), wf(4, []byte{0x80, 1}))
	nums := []int{999, 1000, 1001, 1<<29 - 1, 1 << 31}
	for num := range 40 {
		nums = append(nums, num+1)
	}
	const groupStart, groupEnd, fixed32 = 3, 4, 5 // the wire types decodedsize.go does not name
	scalarValues := map[uint64][]byte{wireVarint: {0}, wireI64: make([]byte, 8), fixed32: make([]byte, 4)}
	// What pdata skips and reads on past, so the estimate must too.
	skipped := map[string][]byte{
		"a group start":  wireTag(50, groupStart),
		"a group end":    wireTag(50, groupEnd),
		"unknown fields": wf(50, probe),
	}
	for wire, value := range scalarValues {
		skipped["unknown fields"] = concatBytes(skipped["unknown fields"], wireTag(50, wire), value)
	}

	type tag struct{ num, wire uint64 }
	type costs map[int]int64
	for _, m := range []struct {
		name    string
		signals string // "" for all three
		path    []int  // field numbers from the request down to the message
		empty   int64  // the estimate with nothing in the message
		fields  costs  // what the probe adds in a length-delimited field; 0 if absent
		scalars map[tag]int64
	}{
		{name: "request", fields: costs{1: 768}},
		{name: "resource container", path: []int{1}, empty: 512, fields: costs{1: 176, 2: 512, 1000: 512}},
		{name: "resource", path: []int{1, 1}, empty: 512, fields: costs{1: 80, 3: 176}},
		{name: "entity ref", path: []int{1, 1, 3}, empty: 624, fields: costs{3: 32, 4: 32}},
		{name: "scope container", path: []int{1, 2}, empty: 768, fields: costs{1: 64, 2: 256}},
		{name: "scope", path: []int{1, 2, 1}, empty: 768, fields: costs{3: 80}},

		{name: "log record", signals: "logs", path: []int{1, 2, 2}, empty: 1024, fields: costs{5: 16, 6: 80}},
		{name: "deprecated log record", signals: "logs", path: []int{1, 1000, 2}, empty: 1024, fields: costs{5: 16, 6: 80}},
		{name: "key value", signals: "logs", path: []int{1, 2, 2, 6}, empty: 1088, fields: costs{2: 16}},
		{name: "any value", signals: "logs", path: []int{1, 2, 2, 5}, empty: 1024,
			fields:  costs{1: 16, 5: 80, 6: 112, 7: 16},
			scalars: map[tag]int64{{2, wireVarint}: 16, {3, wireVarint}: 16, {8, wireVarint}: 16, {4, wireI64}: 16}},
		{name: "array value", signals: "logs", path: []int{1, 2, 2, 5, 5}, empty: 1072, fields: costs{1: 48}},
		{name: "kvlist value", signals: "logs", path: []int{1, 2, 2, 5, 6}, empty: 1072, fields: costs{1: 80}},

		{name: "metric", signals: "metrics", path: []int{1, 2, 2}, empty: 1024,
			fields: costs{5: 304, 7: 304, 9: 304, 10: 304, 11: 304, 12: 80}},
		{name: "deprecated metric", signals: "metrics", path: []int{1, 1000, 2}, empty: 1024,
			fields: costs{5: 304, 7: 304, 9: 304, 10: 304, 11: 304, 12: 80}},
		{name: "gauge", signals: "metrics", path: []int{1, 2, 2, 5}, empty: 1072, fields: costs{1: 256}},
		{name: "sum", signals: "metrics", path: []int{1, 2, 2, 7}, empty: 1072, fields: costs{1: 256}},
		{name: "histogram", signals: "metrics", path: []int{1, 2, 2, 9}, empty: 1072, fields: costs{1: 256}},
		{name: "exponential histogram", signals: "metrics", path: []int{1, 2, 2, 10}, empty: 1072, fields: costs{1: 320}},
		{name: "summary", signals: "metrics", path: []int{1, 2, 2, 11}, empty: 1072, fields: costs{1: 256}},
		{name: "gauge point", signals: "metrics", path: []int{1, 2, 2, 5, 1}, empty: 1328, fields: costs{5: 128, 7: 80}},
		{name: "sum point", signals: "metrics", path: []int{1, 2, 2, 7, 1}, empty: 1328, fields: costs{5: 128, 7: 80}},
		{name: "histogram point", signals: "metrics", path: []int{1, 2, 2, 9, 1}, empty: 1328, fields: costs{8: 128, 9: 80}},
		{name: "exponential point", signals: "metrics", path: []int{1, 2, 2, 10, 1}, empty: 1328,
			fields: costs{1: 80, 8: 32, 9: 32, 11: 128}},
		{name: "summary point", signals: "metrics", path: []int{1, 2, 2, 11, 1}, empty: 1328, fields: costs{6: 32, 7: 80}},
		{name: "point exemplar", signals: "metrics", path: []int{1, 2, 2, 5, 1, 5}, empty: 1456, fields: costs{7: 80}},
		{name: "histogram exemplar", signals: "metrics", path: []int{1, 2, 2, 9, 1, 8}, empty: 1456, fields: costs{7: 80}},
		{name: "exponential exemplar", signals: "metrics", path: []int{1, 2, 2, 10, 1, 11}, empty: 1456, fields: costs{7: 80}},
		{name: "positive buckets", signals: "metrics", path: []int{1, 2, 2, 10, 1, 8}, empty: 1328,
			fields: costs{2: 176}, scalars: map[tag]int64{{2, wireVarint}: 16}},
		{name: "negative buckets", signals: "metrics", path: []int{1, 2, 2, 10, 1, 9}, empty: 1328,
			fields: costs{2: 176}, scalars: map[tag]int64{{2, wireVarint}: 16}},

		{name: "span", signals: "traces", path: []int{1, 2, 2}, empty: 1024, fields: costs{9: 80, 11: 160, 13: 176}},
		{name: "deprecated span", signals: "traces", path: []int{1, 1000, 2}, empty: 1024, fields: costs{9: 80, 11: 160, 13: 176}},
		{name: "span event", signals: "traces", path: []int{1, 2, 2, 11}, empty: 1120, fields: costs{3: 80}},
		{name: "span link", signals: "traces", path: []int{1, 2, 2, 13}, empty: 1136, fields: costs{4: 80}},
	} {
		signals := []string{m.signals}
		if m.signals == "" {
			signals = []string{"logs", "metrics", "traces"}
		}
		for _, signal := range signals {
			t.Run(signal+" "+m.name, func(t *testing.T) {
				check := func(what string, payload []byte, want int64) {
					t.Helper()
					if got := (amplifierShape{m.name, signal, nest(m.path, payload)}).size(); got != want {
						t.Errorf("%s: estimated %d bytes, want %d", what, got, want)
					}
				}
				check("empty", nil, m.empty)
				for _, num := range nums {
					field := wf(num, probe)
					want := m.empty + m.fields[num]
					check(fmt.Sprintf("field %d", num), field, want)
					for what, before := range skipped {
						check(fmt.Sprintf("field %d after %s", num, what), concatBytes(before, field), want)
					}
					for wire, value := range scalarValues {
						check(fmt.Sprintf("field %d with wire type %d", num, wire),
							concatBytes(wireTag(uint64(num), wire), value), m.empty+m.scalars[tag{uint64(num), wire}])
					}
				}
			})
		}
	}
}

// A KeyValue or AnyValue at wire depth 100, the deepest the nesting guard admits, is
// charged like any other, and one at 101 costs more than any budget. Every route into
// attributes counts its own depth, so each is tested at both.
func TestEstimateSaturatesPastTheNestingBound(t *testing.T) {
	const limit, saturated = 100, 1 << 40
	for _, route := range []struct {
		name    string
		signals []string
		path    []int // field numbers from the request down to the first AnyValue
		empty   int64 // the estimate with nothing in that AnyValue
	}{
		{"resource attribute", []string{"logs", "metrics", "traces"}, []int{1, 1, 1, 2}, 576},
		{"scope attribute", []string{"logs", "metrics", "traces"}, []int{1, 2, 1, 3, 2}, 832},
		{"record body", []string{"logs"}, []int{1, 2, 2, 5}, 1024},
		{"record attribute", []string{"logs"}, []int{1, 2, 2, 6, 2}, 1088},
		{"metric metadata", []string{"metrics"}, []int{1, 2, 2, 12, 2}, 1088},
		{"gauge point attribute", []string{"metrics"}, []int{1, 2, 2, 5, 1, 7, 2}, 1392},
		{"sum point attribute", []string{"metrics"}, []int{1, 2, 2, 7, 1, 7, 2}, 1392},
		{"histogram point attribute", []string{"metrics"}, []int{1, 2, 2, 9, 1, 9, 2}, 1392},
		{"exponential point attribute", []string{"metrics"}, []int{1, 2, 2, 10, 1, 1, 2}, 1392},
		{"summary point attribute", []string{"metrics"}, []int{1, 2, 2, 11, 1, 7, 2}, 1392},
		{"gauge exemplar attribute", []string{"metrics"}, []int{1, 2, 2, 5, 1, 5, 7, 2}, 1520},
		{"sum exemplar attribute", []string{"metrics"}, []int{1, 2, 2, 7, 1, 5, 7, 2}, 1520},
		{"histogram exemplar attribute", []string{"metrics"}, []int{1, 2, 2, 9, 1, 8, 7, 2}, 1520},
		{"exponential exemplar attribute", []string{"metrics"}, []int{1, 2, 2, 10, 1, 11, 7, 2}, 1520},
		{"span attribute", []string{"traces"}, []int{1, 2, 2, 9, 2}, 1088},
		{"span event attribute", []string{"traces"}, []int{1, 2, 2, 11, 3, 2}, 1184},
		{"span link attribute", []string{"traces"}, []int{1, 2, 2, 13, 4, 2}, 1200},
	} {
		// An array level is two messages and a map level three, so up to two arrays
		// reach any depth exactly.
		chain := func(depth int) (path []int, cost int64) {
			path, cost = slices.Clone(route.path), route.empty
			for (depth-len(path))%3 != 0 {
				path, cost = append(path, 5, 1), cost+80 // array_value, values
			}
			for len(path) < depth {
				path, cost = append(path, 6, 1, 2), cost+112 // kvlist_value, values, value
			}
			return path, cost
		}
		for _, signal := range route.signals {
			for _, depth := range []int{limit, limit + 1} {
				anyPath, anyCost := chain(depth)
				kvPath, kvCost := chain(depth + 1)
				kvPath = kvPath[:depth] // without the last KeyValue's value, which costs nothing
				for _, tc := range []struct {
					last string
					path []int
					cost int64
				}{{"any value", anyPath, anyCost}, {"key value", kvPath, kvCost}} {
					t.Run(fmt.Sprintf("%s %s/%s at depth %d", signal, route.name, tc.last, depth), func(t *testing.T) {
						got := amplifierShape{route.name, signal, nest(tc.path, nil)}.size()
						if depth > limit {
							if got < saturated {
								t.Errorf("estimated %d bytes, want at least %d", got, int64(saturated))
							}
						} else if got != tc.cost {
							t.Errorf("estimated %d bytes, want %d", got, tc.cost)
						}
					})
				}
			}
		}
	}
}

// A charged field 14 would compile into the slot field 1000 uses, and never be charged.
func TestDeprecatedSlotIsReserved(t *testing.T) {
	for msg, edges := range wireSchema {
		var want wireEdge
		switch wireMsg(msg) {
		case msgResourceLogs, msgResourceMetrics, msgResourceSpans:
			want = edges[2]
		}
		if got := edges[slotDeprecated]; got != want {
			t.Errorf("message type %d: slot %d holds %+v, want %+v; raise slotDeprecated to charge a field %[2]d", msg, slotDeprecated, got, want)
		}
	}
}

// pdata truncates a field number to 32 bits, so a tag numbered 2^32+1 is field 1
// to the decoder. The estimate must read it the same way at every level.
func TestEstimateTruncatesFieldNumbersAsTheDecoderDoes(t *testing.T) {
	const n = 1000
	const wide = 1 << 32
	// request -> resource_logs(1) -> scope_logs(2) -> log_records(2) -> body(5) -> string(1)
	body := func(request, resource, scope, record, value int) amplifierShape {
		rec := wf(record+5, wf(value+1, nil))
		return amplifierShape{"records", "logs", wf(request+1, wf(resource+2, wrep(scope+2, rec, n)))}
	}
	want := body(0, 0, 0, 0, 0).size()
	for _, tc := range []struct {
		name string
		amplifierShape
	}{
		{"request", body(wide, 0, 0, 0, 0)},
		{"resource", body(0, wide, 0, 0, 0)},
		{"scope", body(0, 0, wide, 0, 0)},
		{"record", body(0, 0, 0, wide, 0)},
		{"value", body(0, 0, 0, 0, wide)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := tc.decode()
			if err != nil {
				t.Fatalf("pdata refuses the widened tag: %v", err)
			}
			records := v.(plogotlp.ExportRequest).Logs().ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
			if records.Len() != n || records.At(n-1).Body().Type() != pcommon.ValueTypeStr {
				t.Fatalf("decoded %d records with a %s body, want %d with a string", records.Len(), records.At(n-1).Body().Type(), n)
			}
			if got := tc.size(); got != want {
				t.Errorf("estimated %d bytes, want %d as for the plain field number", got, want)
			}
		})
	}
}

// A full-size push of ordinary shape must fit the production budget on its
// own, or its sender is answered 429 forever.
func TestDecodedEstimateAdmitsAnHonestFullSizePush(t *testing.T) {
	limit := NewServer(ServerConfig{}).decoded.limit

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	for _, k := range []string{"service.name", "k8s.pod.name", "k8s.namespace.name", "host.name"} {
		rm.Resource().Attributes().PutStr(k, "checkout-7f9c")
	}
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
	for i := 0; ; i++ {
		dp := dps.AppendEmpty()
		dp.SetIntValue(int64(i))
		for j := range 10 {
			dp.Attributes().PutStr(fmt.Sprintf("label_%d", j), fmt.Sprintf("value-%d", i%97))
		}
		if i%1024 == 0 && (&pmetric.ProtoMarshaler{}).MetricsSize(md) > maxIngestBody-(64<<10) {
			break
		}
	}
	mb, err := pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if got := decodedMetricsSize(mb); got > limit {
		t.Errorf("a %d-byte push of %d ten-label points estimates %d bytes, past the whole %d-byte "+
			"decoded budget: an honest full-size sender would never be admitted", len(mb), dps.Len(), got, limit)
	}

	ld := plog.NewLogs()
	lrs := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	body := string(bytes.Repeat([]byte("a"), 200))
	for i := 0; ; i++ {
		lr := lrs.AppendEmpty()
		lr.Body().SetStr(body)
		lr.Attributes().PutStr("http.method", "GET")
		lr.Attributes().PutStr("http.route", "/api/v1/things")
		lr.Attributes().PutInt("http.status_code", 200)
		lr.Attributes().PutStr("user_agent.original", "curl/8.0")
		if i%1024 == 0 && (&plog.ProtoMarshaler{}).LogsSize(ld) > maxIngestBody-(64<<10) {
			break
		}
	}
	lb, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if got := decodedLogsSize(lb); got > limit {
		t.Errorf("a %d-byte push of %d ordinary records estimates %d bytes, past the whole %d-byte "+
			"decoded budget", len(lb), lrs.Len(), got, limit)
	}
}

// ampServer is a Server for all three signals with a lowered decoded budget;
// forwards counts what got past the door.
func ampServer(t *testing.T, limit int64) (*Server, *atomic.Int64) {
	t.Helper()
	var forwards atomic.Int64
	count := func() error { forwards.Add(1); return nil }
	p := &countingSink{count: count}
	s := NewServer(ServerConfig{Enricher: newEnricher(newMeta(), MetricsAuto), Exporter: p, Traces: p})
	s.decoded.limit = limit
	return s, &forwards
}

type countingSink struct{ count func() error }

func (c *countingSink) ExportLogs(context.Context, plog.Logs) error          { return c.count() }
func (c *countingSink) ExportMetrics(context.Context, pmetric.Metrics) error { return c.count() }
func (c *countingSink) ExportTraces(context.Context, ptrace.Traces) error    { return c.count() }

// serveHTTP pushes a raw body through the signal's real handler.
func serveHTTP(s *Server, sh amplifierShape, body []byte, gzipped bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, sh.path(), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-protobuf")
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	rec := httptest.NewRecorder()
	switch sh.signal {
	case "metrics":
		s.handleHTTPMetrics(rec, req)
	case "traces":
		s.handleHTTPTraces(rec, req)
	default:
		s.handleHTTPLogs(rec, req)
	}
	return rec
}

// Every repeated sub-message below the item level is refused, retryably, on
// both doors, at a budget that a count of items alone would fit easily.
func TestDecodedBudgetRefusesEveryAmplifierShape(t *testing.T) {
	const n = 1 << 16
	const limit = 512 << 10
	_, uncounted := amplifierShapes(n)
	for _, sh := range uncounted {
		t.Run(sh.name, func(t *testing.T) {
			if old := sh.oldModelSize(t); old > limit/64 {
				t.Fatalf("fixture: the old model already charged %d bytes, so this shape proves nothing", old)
			}
			if est := sh.size(); est <= limit {
				t.Fatalf("fixture: estimate %d does not exceed the %d budget", est, limit)
			}

			t.Run("http", func(t *testing.T) {
				s, forwards := ampServer(t, limit)
				before := obs.IngestRejected.WithLabelValues(shedDecoded).Value()
				rec := serveHTTP(s, sh, sh.body, false)
				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("status = %d, want 429 (body %q)", rec.Code, rec.Body.String())
				}
				if rec.Header().Get("Retry-After") == "" {
					t.Error("the refusal carries no Retry-After, so the sender cannot tell it from a rejection")
				}
				if got := obs.IngestRejected.WithLabelValues(shedDecoded).Value() - before; got != 1 {
					t.Errorf("kubescrape_ingest_rejected_total{reason=decoded_bytes} moved %v, want 1", got)
				}
				if forwards.Load() != 0 {
					t.Error("a refused push was forwarded")
				}
				if used := s.decoded.used.Load(); used != 0 {
					t.Errorf("a refused push left %d bytes charged", used)
				}
			})

			t.Run("grpc", func(t *testing.T) {
				s, conn := grpcBudgetServer(t, &countingSink{count: func() error { return nil }},
					&countingSink{count: func() error { return nil }})
				s.decoded.limit = limit
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				err := conn.Invoke(ctx, sh.method(), &rawProto{b: sh.body}, &rawProto{})
				st, _ := status.FromError(err)
				if st.Code() != codes.ResourceExhausted || !otlpexport.RetryableStatus(st) {
					t.Fatalf("got %v, want a retryable ResourceExhausted", err)
				}
				if used := s.decoded.used.Load(); used != 0 {
					t.Errorf("a refused push left %d bytes charged", used)
				}
			})
		})
	}
}

// At the production budget: 16 MiB of empty attributes gzips to ~16 KB and
// decodes to hundreds of MiB, so it must be refused without being decoded.
func TestFullSizeEmptyAttributePushIsRefusedBeforeItIsDecoded(t *testing.T) {
	attrs := (maxIngestBody - 64) / 2
	sh := amplifierShape{"record attributes", "logs", wf(1, wf(2, wf(2, wrep(6, nil, attrs))))}
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write(sh.body); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	s, forwards := ampServer(t, 0)
	s.decoded.limit = NewServer(ServerConfig{}).decoded.limit // the production budget

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rec := serveHTTP(s, sh, gz.Bytes(), true)
	runtime.ReadMemStats(&after)

	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("a %d-byte body (%d gzipped) of %d empty attributes got %d, want 429 + Retry-After",
			len(sh.body), gz.Len(), attrs, rec.Code)
	}
	if forwards.Load() != 0 {
		t.Error("the push was forwarded")
	}
	// Reading the body is the raw budget's charge; nothing else of size may be
	// allocated. The decode alone allocates ~240 bytes per attribute.
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 4*maxIngestBody {
		t.Errorf("the refused push allocated %d bytes; a push refused before its decode allocates "+
			"little more than its %d-byte body", alloc, len(sh.body))
	}
}

// On gRPC the refusal cannot be a codec error, which grpc-go rewrites to a
// permanent Internal. The message is left undecoded and the interceptor
// collects the verdict.
func TestGRPCRefusedPushIsNeverDecoded(t *testing.T) {
	const n = 1 << 16
	s, _ := ampServer(t, 1<<10)
	c := newDepthGuardCodec(nil, s)
	body := wf(1, wf(2, wf(2, wrep(6, nil, n))))

	msg := reflect.New(grpcLogsRequest.Elem()).Interface()
	if err := c.Unmarshal(mem.BufferSlice{mem.SliceBuffer(body)}, msg); err != nil {
		t.Fatalf("a refused message must not be a codec error (grpc-go answers those Internal): %v", err)
	}
	if got := msg.(otelProtoMessage).SizeProto(); got != 0 {
		t.Errorf("the refused message was decoded anyway (%d bytes of it): the budget bounded "+
			"retention, not the peak", got)
	}
	if got := s.claims.take(msg); got != claimRefused {
		t.Errorf("claim = %d, want claimRefused for the interceptor to answer", got)
	}
	if used := s.decoded.used.Load(); used != 0 {
		t.Errorf("a refused message holds %d bytes of the budget", used)
	}
}

// The codec tells signals apart by these types. They must be exactly what
// grpc-go's generated handlers decode into, or every push is silently
// estimated through the fallback arm.
func TestGRPCRequestTypesAreResolved(t *testing.T) {
	want := map[string]reflect.Type{
		logsExportMethod:    grpcLogsRequest,
		metricsExportMethod: grpcMetricsRequest,
		tracesExportMethod:  grpcTracesRequest,
	}
	seen := map[reflect.Type]bool{}
	for m, typ := range want {
		if typ == nil {
			t.Fatalf("%s: the request type did not resolve from its public wrapper", m)
		}
		if seen[typ] {
			t.Fatalf("%s: two signals resolved to the same type %v", m, typ)
		}
		seen[typ] = true
	}

	got := map[string]reflect.Type{}
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &countingSink{count: func() error { return nil }},
		Traces:   &countingSink{count: func() error { return nil }},
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	record := make(chan [2]any, 3)
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		record <- [2]any{info.FullMethod, reflect.TypeOf(req)}
		return h(ctx, req)
	}))
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	pmetricotlp.RegisterGRPCServer(srv, &metricsGRPC{s: s})
	ptraceotlp.RegisterGRPCServer(srv, &tracesGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := plogotlp.NewGRPCClient(conn).Export(ctx, oneLog()); err != nil {
		t.Fatal(err)
	}
	if _, err := pmetricotlp.NewGRPCClient(conn).Export(ctx, pmetricotlp.NewExportRequestFromMetrics(manyResourceMetrics(1))); err != nil {
		t.Fatal(err)
	}
	if _, err := ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(manyResourceSpans(1))); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		r := <-record
		got[r[0].(string)] = r[1].(reflect.Type)
	}
	for m, typ := range want {
		if got[m] != typ {
			t.Errorf("%s: grpc-go decodes into %v, the codec expects %v", m, got[m], typ)
		}
	}
}

// Every claim the codec files is collected, however the push ends. A claim
// that outlived its push would hold decoded budget for good and grow the table
// without bound.
func TestGRPCDecodedClaimsNeverOutliveTheirPush(t *testing.T) {
	var failing atomic.Bool
	sink := &countingSink{count: func() error {
		if failing.Load() {
			return fmt.Errorf("collector down")
		}
		return nil
	}}
	s, conn := grpcBudgetServer(t, sink, sink)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	push := func(body []byte) error {
		return conn.Invoke(ctx, logsExportMethod, &rawProto{b: body}, &rawProto{})
	}
	ordinary, err := plogotlp.NewExportRequestFromLogs(manyResources(4)).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	big := wf(1, wf(2, wf(2, wrep(6, nil, 1<<14))))

	check := func(outcome string, err error, wantCode codes.Code) {
		t.Helper()
		if got := status.Code(err); got != wantCode {
			t.Errorf("%s: code = %v, want %v (%v)", outcome, got, wantCode, err)
		}
		s.claims.mu.Lock()
		left := len(s.claims.m)
		s.claims.mu.Unlock()
		if left != 0 {
			t.Errorf("%s: %d claims outlived their push", outcome, left)
		}
		if used := s.decoded.used.Load(); used != 0 {
			t.Errorf("%s: the decoded budget still holds %d bytes", outcome, used)
		}
	}

	check("admitted", push(ordinary), codes.OK)
	check("empty push", push(nil), codes.OK)

	failing.Store(true)
	check("forward failed", push(ordinary), codes.Unavailable)
	failing.Store(false)

	s.decoded.limit = 1 << 10
	check("refused by the decoded budget", push(big), codes.ResourceExhausted)
	s.decoded.limit = 1 << 30

	for range cap(s.inFlight) {
		s.inFlight <- struct{}{}
	}
	check("shed by the in-flight count", push(ordinary), codes.ResourceExhausted)
	for range cap(s.inFlight) {
		<-s.inFlight
	}

	// One resource, so a claim is filed, but its payload claims five bytes it
	// does not carry.
	malformed := wf(1, []byte{1<<3 | 2, 5})
	if decodedLogsSize(malformed) == 0 {
		t.Fatal("fixture: the malformed push must still file a claim")
	}
	check("malformed", push(malformed), codes.Internal)

	check("admitted after all of the above", push(ordinary), codes.OK)
}

// After the message grpc-go's RecvMsg probes for end-of-stream. A peer that
// cancels or sends a second message fails that probe, so the handler returns
// before the interceptor that collects the claim. A leaked claim sheds both
// transports until restart. conn.Invoke always half-closes, so only a client
// stream on the unary method gets here.
func TestGRPCDecodedClaimsDoNotOutliveAnAbortedUnaryStream(t *testing.T) {
	ordinary, err := plogotlp.NewExportRequestFromLogs(manyResources(4)).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	big := wf(1, wf(2, wf(2, wrep(6, nil, 1<<14))))
	// Refuses big, admits ordinary — twice over, for the second-message cases.
	const refusingLimit = 256 << 10
	if o, b := decodedLogsSize(ordinary), decodedLogsSize(big); 2*o > refusingLimit || b <= refusingLimit {
		t.Fatalf("fixture: ordinary estimates %d and big %d bytes against a %d limit", o, b, refusingLimit)
	}

	claims := func(s *Server) int {
		s.claims.mu.Lock()
		defer s.claims.mu.Unlock()
		return len(s.claims.m)
	}
	waitFor := func(t *testing.T, what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !cond(); {
			if time.Now().After(deadline) {
				t.Fatalf("never %s", what)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}

	for _, tc := range []struct {
		name  string
		limit int64  // the decoded budget; 0 keeps the default
		first []byte // the message whose claim must be filed before the abort
		abort func(t *testing.T, cs grpc.ClientStream, cancel context.CancelFunc)
		setup func(s *Server)
	}{
		{name: "cancelled after its message", first: ordinary,
			abort: func(_ *testing.T, _ grpc.ClientStream, cancel context.CancelFunc) { cancel() }},
		{name: "cancelled after a refused message", limit: refusingLimit, first: big,
			abort: func(_ *testing.T, _ grpc.ClientStream, cancel context.CancelFunc) { cancel() }},
		{name: "held open until the decode window reaps it", first: ordinary,
			setup: func(s *Server) { s.reserveWindow = 300 * time.Millisecond },
			abort: func(*testing.T, grpc.ClientStream, context.CancelFunc) {}},
		{name: "a second message", first: ordinary, abort: secondMessage(ordinary)},
		{name: "a second message after a refused one", limit: refusingLimit, first: big, abort: secondMessage(ordinary)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, conn := grpcBudgetServer(t, &countingSink{count: func() error { return nil }}, nil)
			if tc.limit > 0 {
				s.decoded.limit = tc.limit
			}
			if tc.setup != nil {
				tc.setup(s)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cs, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, logsExportMethod)
			if err != nil {
				t.Fatal(err)
			}
			if err := cs.SendMsg(&rawProto{b: tc.first}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "filed a claim for the first message", func() bool { return claims(s) == 1 })
			tc.abort(t, cs, cancel)
			waitFor(t, "returned the aborted stream's claim and charge", func() bool {
				return claims(s) == 0 && s.decoded.used.Load() == 0
			})

			// The receiver still serves the next honest push.
			ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel2()
			if err := conn.Invoke(ctx2, logsExportMethod, &rawProto{b: ordinary}, &rawProto{}); err != nil {
				t.Fatalf("an honest push after the aborted stream: %v", err)
			}
			if n, used := claims(s), s.decoded.used.Load(); n != 0 || used != 0 {
				t.Errorf("after an honest push: %d claims, %d decoded bytes held", n, used)
			}
		})
	}
}

// secondMessage sends msg as a second message on a unary stream and asserts
// grpc-go answers the cardinality violation. On that path the codec decodes
// into a request whose claim is already filed.
func secondMessage(msg []byte) func(t *testing.T, cs grpc.ClientStream, _ context.CancelFunc) {
	return func(t *testing.T, cs grpc.ClientStream, _ context.CancelFunc) {
		t.Helper()
		if err := cs.SendMsg(&rawProto{b: msg}); err != nil {
			t.Fatal(err)
		}
		if err := cs.CloseSend(); err != nil {
			t.Fatal(err)
		}
		if err := cs.RecvMsg(&rawProto{}); status.Code(err) != codes.Internal {
			t.Fatalf("two messages on a unary method: %v, want grpc-go's Internal cardinality violation", err)
		}
	}
}
