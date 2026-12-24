// SPDX-License-Identifier: MIT

package otlpingest

// Receive-path benchmarks on the payload shapes real senders produce, since
// the guards are paid on every ordinary push. BenchmarkNestingWalkFlatBody
// (depth_test.go) covers the hostile end.

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// sdkResourceAttrs is a typical set for an OpenTelemetry-Operator-instrumented
// pod: the SDK's own, the operator's Kubernetes injection, and a couple the
// application sets.
func sdkResourceAttrs(a pcommon.Map, i int) {
	a.PutStr("service.name", fmt.Sprintf("checkout-%d", i%7))
	a.PutStr("service.version", "1.14.2")
	a.PutStr("service.instance.id", fmt.Sprintf("checkout-%d-7f9c4b8d5-abcde", i%7))
	a.PutStr("telemetry.sdk.name", "opentelemetry")
	a.PutStr("telemetry.sdk.language", "go")
	a.PutStr("telemetry.sdk.version", "1.38.0")
	a.PutStr("telemetry.distro.name", "opentelemetry-operator")
	a.PutStr("k8s.namespace.name", "shop")
	a.PutStr("k8s.pod.name", fmt.Sprintf("checkout-%d-7f9c4b8d5-abcde", i%7))
	a.PutStr("k8s.pod.uid", "pod-uid-1")
	a.PutStr("k8s.container.name", "app")
	a.PutStr("k8s.node.name", "node1")
	a.PutStr("container.id", "cafe01")
	a.PutStr("host.name", "node1")
	a.PutStr("deployment.environment", "production")
}

const sdkLogBody = `level=info ts=2026-08-18T09:31:07.442Z caller=handler.go:214 msg="request completed" method=GET path=/api/v2/cart status=200 duration_ms=17.4 user_agent="Mozilla/5.0"`

// sdkLogs is a batch as an SDK's BatchLogRecordProcessor emits it: a scope per
// instrumentation library, and up to 512 records.
func sdkLogs(resources, scopes, records int) plog.Logs {
	ld := plog.NewLogs()
	for r := range resources {
		rl := ld.ResourceLogs().AppendEmpty()
		sdkResourceAttrs(rl.Resource().Attributes(), r)
		for s := range scopes {
			sl := rl.ScopeLogs().AppendEmpty()
			sl.Scope().SetName(fmt.Sprintf("github.com/acme/shop/internal/lib%d", s))
			sl.Scope().SetVersion("0.4.1")
			for i := range records {
				lr := sl.LogRecords().AppendEmpty()
				lr.Body().SetStr(sdkLogBody)
				lr.SetSeverityNumber(plog.SeverityNumberInfo)
				lr.SetSeverityText("INFO")
				lr.SetTimestamp(pcommon.Timestamp(1755500000000000000 + int64(i)))
				lr.SetObservedTimestamp(pcommon.Timestamp(1755500000000000000 + int64(i)))
				a := lr.Attributes()
				a.PutStr("http.request.method", "GET")
				a.PutStr("url.path", "/api/v2/cart")
				a.PutInt("http.response.status_code", 200)
				a.PutStr("thread.name", "worker-3")
			}
		}
	}
	return ld
}

// sdkMetrics is a periodic-reader export; 50 metrics x 20 points is typical.
func sdkMetrics(resources, metricsN, points int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for r := range resources {
		rm := md.ResourceMetrics().AppendEmpty()
		sdkResourceAttrs(rm.Resource().Attributes(), r)
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName("github.com/acme/shop/internal/metrics")
		for m := range metricsN {
			me := sm.Metrics().AppendEmpty()
			me.SetName(fmt.Sprintf("http.server.request.duration.%d", m))
			me.SetUnit("s")
			me.SetDescription("Duration of inbound HTTP requests")
			dps := me.SetEmptySum().DataPoints()
			for p := range points {
				dp := dps.AppendEmpty()
				dp.SetDoubleValue(float64(p))
				dp.SetTimestamp(pcommon.Timestamp(1755500000000000000))
				a := dp.Attributes()
				a.PutStr("http.route", fmt.Sprintf("/api/v2/item/%d", p))
				a.PutStr("http.request.method", "GET")
				a.PutInt("http.response.status_code", 200)
			}
		}
	}
	return md
}

func sdkTraces(resources, spans int) ptrace.Traces {
	td := ptrace.NewTraces()
	for r := range resources {
		rs := td.ResourceSpans().AppendEmpty()
		sdkResourceAttrs(rs.Resource().Attributes(), r)
		ss := rs.ScopeSpans().AppendEmpty()
		for i := range spans {
			sp := ss.Spans().AppendEmpty()
			sp.SetName("GET /api/v2/cart")
			sp.SetKind(ptrace.SpanKindServer)
			sp.SetTraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, byte(i)})
			sp.SetSpanID([8]byte{1, 2, 3, 4, 5, 6, 7, byte(i)})
			a := sp.Attributes()
			a.PutStr("http.request.method", "GET")
			a.PutStr("url.path", "/api/v2/cart")
			a.PutInt("http.response.status_code", 200)
		}
	}
	return td
}

// benchServer is the DaemonSet receiver's default config: the reserved lists
// main.go builds, no rules and no log-metrics.
func benchServer(tb testing.TB) *Server {
	tb.Helper()
	enr := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto})
	return NewServer(ServerConfig{
		Enricher: enr,
		ReservedAttrs: ReservedAttrs{
			Resource: []string{"kubescrape.route"},
			Element:  []string{"kubescrape.drop"},
			Identity: enr.SenderIdentityStrip(),
		},
	})
}

func BenchmarkNestingWalkRealBody(b *testing.B) {
	for _, c := range []struct {
		name string
		body []byte
	}{
		{"logs-1x1x512", marshalLogs(sdkLogs(1, 1, 512))},
		{"logs-4x8x256", marshalLogs(sdkLogs(4, 8, 256))},
		{"metrics-1x50x20", marshalMetrics(sdkMetrics(1, 50, 20))},
	} {
		b.Run(fmt.Sprintf("%s/%dKiB", c.name, len(c.body)>>10), func(b *testing.B) {
			b.SetBytes(int64(len(c.body)))
			for b.Loop() {
				if err := checkNesting(c.body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The walk's prune cannot skip a string over 2*(max-depth) bytes: it is
// descended into as if it were a message. Ordinary log lines are that long.
func BenchmarkNestingWalkLongLines(b *testing.B) {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	sdkResourceAttrs(rl.Resource().Attributes(), 0)
	sl := rl.ScopeLogs().AppendEmpty()
	line := strings.Repeat(sdkLogBody+" ", 8) // ~1.4 KiB, well past the prune
	for range 512 {
		sl.LogRecords().AppendEmpty().Body().SetStr(line)
	}
	body := marshalLogs(ld)
	b.SetBytes(int64(len(body)))
	b.ReportMetric(float64(len(body))/1024, "KiB")
	for b.Loop() {
		if err := checkNesting(body); err != nil {
			b.Fatal(err)
		}
	}
}

func marshalLogs(ld plog.Logs) []byte {
	buf, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		panic(err)
	}
	return buf
}

func marshalMetrics(md pmetric.Metrics) []byte {
	buf, err := pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
	if err != nil {
		panic(err)
	}
	return buf
}

func BenchmarkSanitizeLogs(b *testing.B) {
	s := benchServer(b)
	for b.Loop() {
		b.StopTimer()
		ld := sdkLogs(1, 4, 256)
		b.StartTimer()
		s.sanitizeLogs(ld)
	}
}

// The steady state for the per-element half: every record is probed on every
// push, whether or not it carries anything.
func BenchmarkSanitizeLogsClean(b *testing.B) {
	s := benchServer(b)
	ld := sdkLogs(1, 4, 256)
	s.sanitizeLogs(ld)
	b.ReportAllocs()
	for b.Loop() {
		s.sanitizeLogs(ld)
	}
}

func BenchmarkSanitizeMetricsClean(b *testing.B) {
	s := benchServer(b)
	md := sdkMetrics(1, 50, 20)
	s.sanitizeMetrics(md)
	b.ReportAllocs()
	for b.Loop() {
		s.sanitizeMetrics(md)
	}
}

func BenchmarkSanitizeTracesClean(b *testing.B) {
	s := benchServer(b)
	td := sdkTraces(1, 512)
	s.sanitizeTraces(td)
	b.ReportAllocs()
	for b.Loop() {
		s.sanitizeTraces(td)
	}
}

func BenchmarkDecodedSize(b *testing.B) {
	lb, _ := plogotlp.NewExportRequestFromLogs(sdkLogs(4, 8, 256)).MarshalProto()
	mb, _ := pmetricotlp.NewExportRequestFromMetrics(sdkMetrics(4, 50, 20)).MarshalProto()
	tb, _ := ptraceotlp.NewExportRequestFromTraces(sdkTraces(4, 512)).MarshalProto()
	b.Run("logs", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(lb)))
		for b.Loop() {
			_ = decodedLogsSize(lb)
		}
	})
	b.Run("metrics", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(mb)))
		for b.Loop() {
			_ = decodedMetricsSize(mb)
		}
	})
	b.Run("traces", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(tb)))
		for b.Loop() {
			_ = decodedTracesSize(tb)
		}
	})
}

func BenchmarkEnrichLogs(b *testing.B) {
	e := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		ld := sdkLogs(4, 8, 32)
		b.StartTimer()
		e.EnrichLogs(ctx, ld)
	}
}

// An exporter describing one pod per data point, so every point needs a metric
// shell of its own.
func BenchmarkEnrichMetricsByPoint(b *testing.B) {
	const pods = 20
	meta := newMeta()
	for p := range pods {
		uid := fmt.Sprintf("pod-uid-%d", p)
		meta.pods[uid] = &kubemeta.Pod{Name: "web", Namespace: "default", UID: uid, NodeName: "node1"}
	}
	src := sdkMetrics(1, 50, pods)
	ms := src.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for m := range ms.Len() {
		dps := ms.At(m).Sum().DataPoints()
		for p := range dps.Len() {
			dps.At(p).Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("pod-uid-%d", p))
		}
	}
	e := newEnricher(meta, MetricsDatapoint)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		md := pmetric.NewMetrics()
		src.CopyTo(md)
		b.StartTimer()
		if out := e.EnrichMetrics(ctx, md); out.MetricCount() != 50*pods {
			b.Fatalf("got %d metrics, want one per metric and pod", out.MetricCount())
		}
	}
}

func BenchmarkApplyLogChainOff(b *testing.B) {
	s := benchServer(b)
	ld := sdkLogs(1, 4, 256)
	b.ReportAllocs()
	for b.Loop() {
		if _, fwd := s.applyLogChain(ld); !fwd {
			b.Fatal("payload emptied")
		}
	}
}

// BenchmarkDecodeVsNestingWalk compares the wire-shape walk with pdata's own
// decode of the same ordinary payload.
func BenchmarkDecodeVsNestingWalk(b *testing.B) {
	body := marshalLogs(sdkLogs(4, 8, 256))
	b.Run("walk", func(b *testing.B) {
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			if err := checkNesting(body); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode", func(b *testing.B) {
		b.SetBytes(int64(len(body)))
		b.ReportAllocs()
		for b.Loop() {
			req := plogotlp.NewExportRequest()
			if err := req.UnmarshalProto(body); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// The per-resource half of the strip, which removes about half of these
// attributes.
func BenchmarkStripIdentityResource(b *testing.B) {
	s := benchServer(b)
	keys := s.cfg.ReservedAttrs.Identity
	src := pcommon.NewMap()
	sdkResourceAttrs(src, 0)
	m := pcommon.NewMap()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		src.CopyTo(m)
		b.StartTimer()
		s.stripIdentity(m, keys)
	}
}

// repeatedKeyAttrs is an attribute map width entries wide over keys distinct
// keys, which repeat in order when there are fewer keys than entries. It is
// decoded from OTLP/JSON because every pcommon.Map setter overwrites an existing
// key.
func repeatedKeyAttrs(tb testing.TB, width, keys int) pcommon.Map {
	tb.Helper()
	pairs := make([][2]string, width)
	for i := range pairs {
		pairs[i] = [2]string{fmt.Sprintf("app.attribute.%d", i%keys), fmt.Sprintf("value-%d", i)}
	}
	var um plog.JSONUnmarshaler
	ld, err := um.UnmarshalLogs([]byte(`{"resourceLogs":[{"resource":{"attributes":[` + jsonAttrList(pairs) + `]}}]}`))
	if err != nil {
		tb.Fatal(err)
	}
	m := ld.ResourceLogs().At(0).Resource().Attributes()
	if m.Len() != width {
		tb.Fatalf("fixture has %d attributes, want %d", m.Len(), width)
	}
	return m
}

// One operation dedupes 64 resources, so that restoring the repeated keys with
// the timer stopped does not dominate the run.
func BenchmarkDedupeResourceKeys(b *testing.B) {
	for _, width := range []int{16, 128, 1024} {
		for _, bc := range []struct {
			name string
			keys int
		}{{"unique", width}, {"repeated", width / 2}} {
			b.Run(fmt.Sprintf("%s/width=%d", bc.name, width), func(b *testing.B) {
				src := repeatedKeyAttrs(b, width, bc.keys)
				batch := make([]pcommon.Map, 64)
				for i := range batch {
					batch[i] = pcommon.NewMap()
					src.CopyTo(batch[i])
				}
				b.ReportAllocs()
				for b.Loop() {
					if bc.keys < width {
						b.StopTimer()
						for _, m := range batch {
							src.CopyTo(m)
						}
						b.StartTimer()
					}
					for _, m := range batch {
						dedupeResourceKeys(m)
					}
				}
				if got := batch[0].Len(); got != bc.keys {
					b.Fatalf("%d attributes left, want %d", got, bc.keys)
				}
			})
		}
	}
}

// The default log path: -enrich renders each body once and runs logenrich over
// it.
func BenchmarkApplyLogChainEnrich(b *testing.B) {
	enr := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto})
	s := NewServer(ServerConfig{Enricher: enr, EnrichLines: true})
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		ld := sdkLogs(1, 4, 256)
		b.StartTimer()
		if _, fwd := s.applyLogChain(ld); !fwd {
			b.Fatal("payload emptied")
		}
	}
}

// chainBody runs on every record. A string body must be free; a structured one
// is estimated without rendering it.
func BenchmarkChainBody(b *testing.B) {
	str := plog.NewLogRecord()
	str.Body().SetStr(sdkLogBody)

	structured := plog.NewLogRecord()
	m := structured.Body().SetEmptyMap()
	m.PutStr("msg", "request completed")
	m.PutStr("method", "GET")
	m.PutStr("path", "/api/v2/cart")
	m.PutInt("status", 200)
	m.PutDouble("duration_ms", 17.4)
	nested := m.PutEmptyMap("http")
	nested.PutStr("user_agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36")
	nested.PutStr("remote_addr", "10.1.2.3")

	b.Run("string", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := chainBody(str); !ok {
				b.Fatal("rejected")
			}
		}
	})
	b.Run("map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := chainBody(structured); !ok {
				b.Fatal("rejected")
			}
		}
	})
	b.Run("map/estimate-only", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rem := maxChainBodyBytes
			if renderedSizeOver(structured.Body(), &rem, 0) {
				b.Fatal("over budget")
			}
		}
	})
}
