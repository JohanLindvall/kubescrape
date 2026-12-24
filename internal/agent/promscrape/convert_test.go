// SPDX-License-Identifier: MIT

// Tests for exposition-to-OTLP conversion (convert.go).
package promscrape

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/promparse"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// convertExposition runs an exposition through the parser and a fresh converter
// into a batcher, returning the converter (for its counts) and the exported
// metrics by name.
func convertExposition(t *testing.T, body string) (*converter, map[string]pmetric.Metric) {
	t.Helper()
	bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	conv := newConverter(bt, nil)
	p := promparse.New(promparse.Options{MaxLineBytes: 1 << 20})
	if _, err := p.Parse(strings.NewReader(body), func(s Sample) error {
		return conv.add(s)
	}); err != nil {
		t.Fatal(err)
	}
	if err := conv.finish(); err != nil {
		t.Fatal(err)
	}
	byName := map[string]pmetric.Metric{}
	if bt.count() == 0 {
		return conv, byName
	}
	metrics := bt.take().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := 0; i < metrics.Len(); i++ {
		byName[metrics.At(i).Name()] = metrics.At(i)
	}
	return conv, byName
}

// A bare sample named after a histogram FAMILY must not claim the family's OTLP name: it is
// refused and counted malformed, and the histogram and the rest of the scrape survive. Here
// it arrives after the family flushed; TestBareHistogramFamilyNameInsideItsRunIsRefused
// covers the other order.
func TestNumberSampleOnHistogramFamilySkipped(t *testing.T) {
	// The switch to ok_total flushes the histogram family before "lat 42".
	body := `# TYPE lat histogram
lat_bucket{le="1"} 5
lat_bucket{le="+Inf"} 7
lat_sum 3.5
lat_count 7
# TYPE ok counter
ok_total 1
lat 42
`
	before := obs.ScrapeCollisions.Value()
	conv, byName := convertExposition(t, body)
	if got := obs.ScrapeCollisions.Value() - before; got != 0 {
		t.Fatalf("collision delta = %v, want 0: the bare sample must be refused before it reaches a batcher", got)
	}
	if conv.malformed != 1 {
		t.Fatalf("malformed = %d, want 1 (the bare lat sample)", conv.malformed)
	}
	if m, ok := byName["lat"]; !ok || m.Type() != pmetric.MetricTypeHistogram {
		t.Fatalf("lat = %v, want the Histogram (the number sample must not claim it)", byName["lat"])
	}
	if m, ok := byName["ok_total"]; !ok || m.Type() != pmetric.MetricTypeSum {
		t.Fatalf("rest of the scrape lost: %v", byName)
	}
}

// numberDataPoint's default arm guards a name reused across incompatible shapes: here a
// family REDECLARED as a gauge after its histogram flushed.
func TestNumberSampleOnRedeclaredHistogramNameCollides(t *testing.T) {
	// ok_total flushes the histogram first, so the Histogram-shaped metric owns the name
	// when the gauge sample arrives.
	body := `# TYPE lat histogram
lat_bucket{le="+Inf"} 7
lat_count 7
# TYPE ok counter
ok_total 1
# TYPE lat gauge
lat 42
`
	before := obs.ScrapeCollisions.Value()
	conv, byName := convertExposition(t, body)
	if got := obs.ScrapeCollisions.Value() - before; got != 1 {
		t.Fatalf("collision delta = %v, want 1 (the gauge sample)", got)
	}
	if conv.malformed != 0 {
		t.Fatalf("malformed = %d, want 0: a declared gauge is not malformed", conv.malformed)
	}
	if m, ok := byName["lat"]; !ok || m.Type() != pmetric.MetricTypeHistogram {
		t.Fatalf("lat = %v, want the Histogram that claimed the name first", byName["lat"])
	}
}

// histPoints renders a Histogram metric's points as attribute string ->
// (count, bucket counts), for comparing two conversions of one family.
func histPoints(t *testing.T, m pmetric.Metric) map[string]string {
	t.Helper()
	if m.Type() != pmetric.MetricTypeHistogram {
		t.Fatalf("%s is %v, want a Histogram", m.Name(), m.Type())
	}
	out := map[string]string{}
	dps := m.Histogram().DataPoints()
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		out[fmt.Sprint(dp.Attributes().AsRaw())] = fmt.Sprint(dp.Count(), dp.BucketCounts().AsRaw())
	}
	return out
}

// Inside the family's run, a bare sample taken as a GAUGE would claim the OTLP name and
// drop every histogram point as a collision; one carrying `le`, taken as a BUCKET, would
// rewrite real counts. Each shape must leave the histogram untouched and count one
// malformed line.
func TestBareHistogramFamilyNameInsideItsRunIsRefused(t *testing.T) {
	const head = "# TYPE lat histogram\n" +
		"lat_bucket{path=\"/a\",le=\"1\"} 1\n" +
		"lat_bucket{path=\"/a\",le=\"+Inf\"} 2\n" +
		"lat_count{path=\"/a\"} 2\n"
	const tail = "lat_bucket{path=\"/b\",le=\"1\"} 3\n" +
		"lat_bucket{path=\"/b\",le=\"+Inf\"} 4\n" +
		"lat_count{path=\"/b\"} 4\n"
	_, clean := convertExposition(t, head+tail)
	want := histPoints(t, clean["lat"])
	if len(want) != 2 {
		t.Fatalf("baseline has %d points, want 2: %v", len(want), want)
	}
	for _, stray := range []string{
		"lat 42\n",
		"lat{le=\"1\"} 42\n",
		"lat{path=\"/a\",le=\"1\"} 42\n",
	} {
		t.Run(strings.TrimSpace(stray), func(t *testing.T) {
			before := obs.ScrapeCollisions.Value()
			conv, got := convertExposition(t, head+stray+tail)
			if d := obs.ScrapeCollisions.Value() - before; d != 0 {
				t.Errorf("collision delta = %v, want 0", d)
			}
			if conv.malformed != 1 {
				t.Errorf("malformed = %d, want 1 (the stray line)", conv.malformed)
			}
			m, ok := got["lat"]
			if !ok {
				t.Fatalf("the histogram was lost: %v", got)
			}
			if pts := histPoints(t, m); fmt.Sprint(pts) != fmt.Sprint(want) {
				t.Errorf("points = %v, want %v unchanged by the stray line", pts, want)
			}
		})
	}
}

// Negative or NaN cumulative counts would wrap uint64 to ~9.2e18, so they are counted
// malformed and not exported.
func TestNegativeCountCountedMalformed(t *testing.T) {
	body := `# TYPE rpc summary
rpc_sum 8000
rpc_count -1
# TYPE lat histogram
lat_bucket{le="1"} -5
lat_bucket{le="+Inf"} 7
lat_count NaN
lat_sum 1
# TYPE inf summary
inf_sum 1
inf_count +Inf
# TYPE huge summary
huge_sum 1
huge_count 1e300
`
	bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	conv := newConverter(bt, nil)
	p := promparse.New(promparse.Options{MaxLineBytes: 1 << 20})
	if _, err := p.Parse(strings.NewReader(body), func(s Sample) error {
		return conv.add(s)
	}); err != nil {
		t.Fatal(err)
	}
	if err := conv.finish(); err != nil {
		t.Fatal(err)
	}
	if conv.malformed != 5 { // rpc_count, lat_bucket{le=1}, lat_count, inf_count, huge_count
		t.Fatalf("malformed = %d, want 5", conv.malformed)
	}
	// Nothing exported a wrapped ~9.2e18 count.
	md := bt.take()
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		ms := rms.At(i).ScopeMetrics().At(0).Metrics()
		for j := 0; j < ms.Len(); j++ {
			m := ms.At(j)
			switch m.Type() {
			case pmetric.MetricTypeSummary:
				for k := 0; k < m.Summary().DataPoints().Len(); k++ {
					if m.Summary().DataPoints().At(k).Count() > 1<<40 {
						t.Fatalf("summary count wrapped: %d", m.Summary().DataPoints().At(k).Count())
					}
				}
			case pmetric.MetricTypeHistogram:
				for k := 0; k < m.Histogram().DataPoints().Len(); k++ {
					if m.Histogram().DataPoints().At(k).Count() > 1<<40 {
						t.Fatalf("histogram count wrapped: %d", m.Histogram().DataPoints().At(k).Count())
					}
				}
			}
		}
	}
}

// helpUnitBody exercises every family shape with a "# HELP"/"# UNIT" pair.
const helpUnitBody = `# TYPE http_requests counter
# HELP http_requests Total requests handled.
# UNIT http_requests requests
http_requests_total{code="200"} 5
# TYPE rpc_latency_seconds histogram
# HELP rpc_latency_seconds RPC latency.
# UNIT rpc_latency_seconds seconds
rpc_latency_seconds_bucket{le="0.5"} 1
rpc_latency_seconds_bucket{le="+Inf"} 2
rpc_latency_seconds_sum 0.4
rpc_latency_seconds_count 2
# TYPE rpc_size_bytes summary
# HELP rpc_size_bytes Payload size.
# UNIT rpc_size_bytes bytes
rpc_size_bytes{quantile="0.5"} 3
rpc_size_bytes_sum 6
rpc_size_bytes_count 2
# TYPE mem_bytes gauge
# HELP mem_bytes Resident memory.
mem_bytes 42
# TYPE undocumented gauge
undocumented 1
# EOF
`

// descriptions collects name -> "description|unit" across every resource of a
// payload.
func descriptions(md pmetric.Metrics) map[string]string {
	out := map[string]string{}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				m := ms.At(k)
				out[m.Name()] = m.Description() + "|" + m.Unit()
			}
		}
	}
	return out
}

// convertBody runs an exposition through the converter into cb.
func convertBody(t *testing.T, cb chunker, body string, openMetrics bool) {
	t.Helper()
	conv := newConverter(cb, nil)
	p := promparse.New(promparse.Options{MaxLineBytes: 1 << 20, OpenMetrics: openMetrics})
	if _, err := p.Parse(strings.NewReader(body), func(s Sample) error { return conv.add(s) }); err != nil {
		t.Fatal(err)
	}
	if err := conv.finish(); err != nil {
		t.Fatal(err)
	}
}

// HELP and UNIT map to Description and Unit, on every family shape and every batcher.
func TestHelpAndUnitOnExportedMetrics(t *testing.T) {
	bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	convertBody(t, bt, helpUnitBody, true)
	got := descriptions(bt.take())
	want := map[string]string{
		"http_requests_total": "Total requests handled.|requests",
		"rpc_latency_seconds": "RPC latency.|seconds",
		"rpc_size_bytes":      "Payload size.|bytes",
		"mem_bytes":           "Resident memory.|",
		"undocumented":        "|",
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s = %q, want %q", name, got[name], w)
		}
	}
}

// The split and cadvisor batchers emit one resource per DESCRIBED object, each with its own
// copy of the descriptor; the description must be on all of them.
func TestHelpAndUnitOnPerObjectResources(t *testing.T) {
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Kubelet: KubeletConfig{Meta: &fakeMetaSource{}}, StartTime: time.Unix(1, 0),
	})

	t.Run("split", func(t *testing.T) {
		sp, err := NewSplitters([]SplitterConfig{{
			Match: SplitterMatch{PodName: "ksm-.+"},
			Rules: []SplitRule{{Metrics: `kube_pod_.+`, GroupBy: map[string]string{
				"namespace": "k8s.namespace.name", "pod": "k8s.pod.name",
			}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		target := testTarget("http://ksm:8080/metrics")
		target.Pod.Name = "ksm-abc"
		cb := newSplitBatcher(context.Background(), s, target, sp[0], time.Unix(2, 0))
		convertBody(t, cb, `# HELP kube_pod_info Information about pod.
# TYPE kube_pod_info gauge
kube_pod_info{namespace="ns1",pod="p1"} 1
kube_pod_info{namespace="ns1",pod="p2"} 1
`, false)
		md := cb.take()
		if n := md.ResourceMetrics().Len(); n != 2 {
			t.Fatalf("resources = %d, want one per described pod", n)
		}
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			m := md.ResourceMetrics().At(i).ScopeMetrics().At(0).Metrics().At(0)
			if m.Description() != "Information about pod." {
				t.Errorf("resource %d description = %q", i, m.Description())
			}
		}
	})

	t.Run("cadvisor", func(t *testing.T) {
		cb := newCadvisorBatcher(context.Background(), s, time.Unix(2, 0))
		convertBody(t, cb, `# HELP container_cpu_usage_seconds_total Cumulative cpu time consumed.
# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/pod`+uid1+`/`+appCID+`"} 12.5
container_cpu_usage_seconds_total{id="/kubepods"} 100
`, false)
		md := cb.take()
		if n := md.ResourceMetrics().Len(); n != 2 {
			t.Fatalf("resources = %d, want the container and the rollup", n)
		}
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			m := md.ResourceMetrics().At(i).ScopeMetrics().At(0).Metrics().At(0)
			if m.Description() != "Cumulative cpu time consumed." {
				t.Errorf("resource %d description = %q", i, m.Description())
			}
		}
	})
}

// The size estimate must grow by at least what descriptions add to the payload, or a chunk
// encodes past the collector's receive limit.
func TestDescriptionsChargedToSizeEstimate(t *testing.T) {
	help := strings.Repeat("x", 300)
	build := func(withHelp bool) (est, encoded int) {
		var body strings.Builder
		for i := range 20 {
			if withHelp {
				fmt.Fprintf(&body, "# HELP fam%02d %s\n# UNIT fam%02d seconds\n", i, help, i)
			}
			fmt.Fprintf(&body, "# TYPE fam%02d counter\nfam%02d_total 1\n", i, i)
		}
		body.WriteString("# EOF\n")
		bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
		convertBody(t, bt, body.String(), true)
		est = bt.size()
		var m pmetric.ProtoMarshaler
		return est, m.MetricsSize(bt.take())
	}
	estWith, encWith := build(true)
	estWithout, encWithout := build(false)
	if estWith-estWithout < encWith-encWithout {
		t.Fatalf("estimate grew by %d bytes but the payload grew by %d: an under-charged chunk flushes past the collector limit",
			estWith-estWithout, encWith-encWithout)
	}
}

// grpcDefaultLimit is the collector's default max_recv_msg_size; a larger payload is
// rejected wholesale.
const grpcDefaultLimit = 4 << 20

func serve(t *testing.T, body string) string {
	t.Helper()
	return serveBody(t, body).URL
}

// A label-rich family marshals to well over 4 MiB at the default BatchPoints, so the byte
// bound must split it.
func TestChunksStayUnderCollectorLimit(t *testing.T) {
	var body strings.Builder
	body.WriteString("# TYPE http_requests counter\n")
	for i := range 20000 {
		_, _ = fmt.Fprintf(&body, `http_requests_total{namespace="some-namespace-name",pod="workload-abcdef1234-xyz%05d",container="application-container",method="GET",path="/api/v1/resource/subresource/%05d",status="200",instance="10.244.13.%d:8080",job="some-long-job-name"} %d`+"\n", i, i, i%255, i)
	}
	exp := &captureExporter{}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 30 * time.Second,
		Targets:   staticTargets{testTarget(serve(t, body.String()))},
		Exporter:  exp,
		StartTime: time.Now(),
	}) // BatchPoints and BatchBytes both defaulted
	s.cycle(context.Background())

	if exp.points() != 20000 {
		t.Fatalf("got %d points, want 20000 (nothing may be lost to chunking)", exp.points())
	}
	var m pmetric.ProtoMarshaler
	for i, b := range exp.batches {
		if sz := m.MetricsSize(b); sz > grpcDefaultLimit {
			t.Errorf("batch %d is %d bytes, over the collector's %d-byte limit", i, sz, grpcDefaultLimit)
		}
	}
	if len(exp.batches) < 2 {
		t.Fatalf("got %d batches: the byte bound never split the scrape", len(exp.batches))
	}
}

// A histogram family emits all its points at once when it ends, so the chunk check must run
// BETWEEN those points or one family blows the limit.
func TestHistogramFamilyDoesNotOvershoot(t *testing.T) {
	var body strings.Builder
	body.WriteString("# TYPE latency histogram\n")
	bounds := []string{"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}
	for i := range 12000 {
		lbl := fmt.Sprintf(`handler="/api/v1/some/reasonably/long/path/%05d",method="GET",namespace="some-namespace-name",pod="workload-abcdef1234-xyz%05d"`, i, i)
		for j, b := range bounds {
			fmt.Fprintf(&body, "latency_bucket{%s,le=\"%s\"} %d\n", lbl, b, j+1)
		}
		_, _ = fmt.Fprintf(&body, "latency_sum{%s} 1.5\nlatency_count{%s} %d\n", lbl, lbl, len(bounds))
	}
	exp := &captureExporter{}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 30 * time.Second,
		Targets:   staticTargets{testTarget(serve(t, body.String()))},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	if exp.points() != 12000 {
		t.Fatalf("got %d histogram points, want 12000", exp.points())
	}
	var m pmetric.ProtoMarshaler
	for i, b := range exp.batches {
		if sz := m.MetricsSize(b); sz > grpcDefaultLimit {
			t.Errorf("batch %d is %d bytes, over the collector's %d-byte limit", i, sz, grpcDefaultLimit)
		}
	}
	if len(exp.batches) < 2 {
		t.Fatalf("got %d batches: the family's emission was never split", len(exp.batches))
	}
}

// Hitting MaxSamples aborts the scrape, but everything converted before that must still be
// exported.
func TestPartialScrapeExportedOnSampleLimit(t *testing.T) {
	var body strings.Builder
	body.WriteString("# TYPE things counter\n")
	for i := range 500 {
		_, _ = fmt.Fprintf(&body, "things_total{i=\"%d\"} %d\n", i, i)
	}
	exp := &captureExporter{}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 5 * time.Second,
		BatchPoints: 10_000, MaxSamples: 100,
		Targets:   staticTargets{testTarget(serve(t, body.String()))},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	// 100 samples pass the limit check; the 101st aborts.
	if got := exp.points(); got != 100 {
		t.Fatalf("got %d exported points, want the 100 parsed before the abort", got)
	}
}

// A target that dies mid-body must still yield what was already parsed.
func TestPartialScrapeExportedOnTruncatedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100000") // promise more than we send
		for i := range 50 {
			_, _ = fmt.Fprintf(w, "things_total{i=\"%d\"} %d\n", i, i)
		}
		w.(http.Flusher).Flush()
		// Hijack and close the connection: the client sees an unexpected EOF.
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets:   staticTargets{testTarget(srv.URL)},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	if exp.points() == 0 {
		t.Fatal("truncated scrape exported nothing; the parsed prefix must survive")
	}
}

// Exemplar labels are unbounded by the parser, so the size estimate must charge their
// actual bytes; a flat charge lets a conforming OpenMetrics endpoint build chunks over the
// collector's 4 MiB limit.
func TestExemplarChunksStayUnderCollectorLimit(t *testing.T) {
	var body strings.Builder
	body.WriteString("# TYPE lat histogram\n")
	ex := `# {zvalue="eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",wvalue="ffffffffffffffffffffffffffffffffffffffffffffffff"} 0.5`
	for i := range 6000 {
		for b, le := range []string{"0.001", "0.01", "0.1", "1", "10", "+Inf"} {
			_, _ = fmt.Fprintf(&body, `lat_bucket{i="%06d",le=%q} %d %s`+"\n", i, le, b+1, ex)
		}
		_, _ = fmt.Fprintf(&body, "lat_sum{i=\"%06d\"} 1\nlat_count{i=\"%06d\"} 6\n", i, i)
	}
	body.WriteString("# EOF\n")
	// Exemplars parse only in OpenMetrics mode, detected from Content-Type.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/openmetrics-text; version=1.0.0")
		_, _ = w.Write([]byte(body.String()))
	}))
	t.Cleanup(srv.Close)
	exp := &captureExporter{}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 30 * time.Second,
		Exemplars: true,
		Targets:   staticTargets{testTarget(srv.URL)},
		Exporter:  exp,
		StartTime: time.Now(),
	})
	s.cycle(context.Background())

	var m pmetric.ProtoMarshaler
	total := 0
	for i, b := range exp.batches {
		total += b.DataPointCount()
		if sz := m.MetricsSize(b); sz > grpcDefaultLimit {
			t.Errorf("batch %d is %d bytes, over the collector's %d-byte limit", i, sz, grpcDefaultLimit)
		}
	}
	if total != 6000 {
		t.Fatalf("got %d histogram points, want 6000", total)
	}
}

// Duplicate quantiles ("0.5" twice, "0.50") dedup keep-last like the bucket path, so one
// Summary point never carries two entries for one quantile.
func TestDuplicateQuantilesDedupKeepLast(t *testing.T) {
	body := `# TYPE rpc summary
rpc{quantile="0.5"} 1
rpc{quantile="0.5"} 2
rpc{quantile="0.50"} 3
rpc{quantile="0.9"} 9
rpc_sum 1
rpc_count 4
`
	bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	conv := newConverter(bt, nil)
	p := promparse.New(promparse.Options{MaxLineBytes: 1 << 20})
	if _, err := p.Parse(strings.NewReader(body), func(s Sample) error { return conv.add(s) }); err != nil {
		t.Fatal(err)
	}
	if err := conv.finish(); err != nil {
		t.Fatal(err)
	}
	md := bt.take()
	dp := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Summary().DataPoints().At(0)
	if dp.QuantileValues().Len() != 2 {
		t.Fatalf("quantiles = %d, want 2 (0.5 deduped keep-last, 0.9)", dp.QuantileValues().Len())
	}
	if q := dp.QuantileValues().At(0); q.Quantile() != 0.5 || q.Value() != 3 {
		t.Fatalf("q0 = %v/%v, want 0.5/3 (last occurrence wins)", q.Quantile(), q.Value())
	}
}

// More than 12 repeated quantiles: a sort that reorders equal ones there would mix the two
// occurrences.
func TestRepeatedSummaryKeepsTheLastOccurrence(t *testing.T) {
	const quantiles = 21
	var body strings.Builder
	body.WriteString("# TYPE rpc summary\n")
	for _, first := range []int{1, 1001} {
		for i := range quantiles {
			fmt.Fprintf(&body, "rpc{quantile=\"%g\"} %d\n", float64(i)/32, first+i)
		}
		fmt.Fprintf(&body, "rpc_sum %d\nrpc_count %d\n", first, first)
	}
	b := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	convertBody(t, b, body.String(), false)

	dp := b.take().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Summary().DataPoints().At(0)
	if dp.QuantileValues().Len() != quantiles || dp.Count() != 1001 || dp.Sum() != 1001 {
		t.Fatalf("quantiles = %d count = %d sum = %v, want %d, 1001 and 1001", dp.QuantileValues().Len(), dp.Count(), dp.Sum(), quantiles)
	}
	for i, q := range dp.QuantileValues().All() {
		if q.Quantile() != float64(i)/32 || q.Value() != float64(1001+i) {
			t.Errorf("quantile %v = %v, want %v = %d from the last occurrence", q.Quantile(), q.Value(), float64(i)/32, 1001+i)
		}
	}
}

// The parser bounds timestamps to int64 MILLISECONDS, so the ms→ns multiplication can
// overflow. An exemplar must then fall back to the scrape time, as pointTS does for
// samples.
func TestExemplarTimestampOverflowFallsBack(t *testing.T) {
	fallback := pcommon.NewTimestampFromTime(time.Unix(1700000000, 0))
	dp := pmetric.NewMetrics().ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().
		Metrics().AppendEmpty().SetEmptySum().DataPoints().AppendEmpty()

	overflowMs := math.MaxInt64/int64(time.Millisecond) + 1
	for _, tsMs := range []int64{overflowMs, -overflowMs} {
		ex := dp.Exemplars().AppendEmpty()
		setExemplar(ex, Exemplar{Value: 1, TimestampMs: tsMs}, fallback)
		if ex.Timestamp() != fallback {
			t.Fatalf("timestamp %d ms: got %d, want the fallback %d", tsMs, ex.Timestamp(), fallback)
		}
	}

	// An in-range timestamp still converts exactly; an absent one falls back.
	ex := dp.Exemplars().AppendEmpty()
	setExemplar(ex, Exemplar{Value: 1, TimestampMs: 1_700_000_000_123}, fallback)
	if want := pcommon.Timestamp(1_700_000_000_123 * int64(time.Millisecond)); ex.Timestamp() != want {
		t.Fatalf("in-range: got %d, want %d", ex.Timestamp(), want)
	}
	ex = dp.Exemplars().AppendEmpty()
	setExemplar(ex, Exemplar{Value: 1}, fallback)
	if ex.Timestamp() != fallback {
		t.Fatalf("absent: got %d, want the fallback %d", ex.Timestamp(), fallback)
	}
}

// An exemplar's trace_id/span_id become the OTLP id fields when the value is EXACTLY an
// id's hex encoding, and an attribute otherwise. Neither case may allocate for the decode,
// whatever length the target sends. Compared against a baseline, so pdata's own cost is not
// measured.
func TestExemplarIDsDecodeWithoutAllocating(t *testing.T) {
	fallback := pcommon.NewTimestampFromTime(time.Unix(1700000000, 0))
	const traceHex, spanHex = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	withIDs := Exemplar{Value: 1, Labels: []Label{{Name: "trace_id", Value: traceHex}, {Name: "span_id", Value: spanHex}}}

	ex := pmetric.NewExemplar()
	setExemplar(ex, withIDs, fallback)
	if got := ex.TraceID().String(); got != traceHex {
		t.Fatalf("trace id = %q, want %q", got, traceHex)
	}
	if got := ex.SpanID().String(); got != spanHex {
		t.Fatalf("span id = %q, want %q", got, spanHex)
	}
	if n := ex.FilteredAttributes().Len(); n != 0 {
		t.Fatalf("a decoded id also landed as an attribute: %d attributes", n)
	}

	// Anything that is not exactly an id stays an attribute, verbatim.
	long := strings.Repeat("ab", 1<<16) // valid hex, far too long
	for _, v := range []string{traceHex[:31], traceHex + "00", "zz" + traceHex[2:], long} {
		ex := pmetric.NewExemplar()
		setExemplar(ex, Exemplar{Value: 1, Labels: []Label{{Name: "trace_id", Value: v}}}, fallback)
		if !ex.TraceID().IsEmpty() {
			t.Fatalf("value of %d bytes decoded into a trace id", len(v))
		}
		if got, ok := ex.FilteredAttributes().Get("trace_id"); !ok || got.Str() != v {
			t.Fatalf("value of %d bytes did not stay the trace_id attribute", len(v))
		}
	}

	if testrace.Enabled {
		return // -race perturbs allocation counts; the verdicts above still ran
	}
	allocs := func(e Exemplar) float64 {
		ex := pmetric.NewExemplar()
		setExemplar(ex, e, fallback) // first write creates any attribute
		return testing.AllocsPerRun(200, func() { setExemplar(ex, e, fallback) })
	}
	if base, got := allocs(Exemplar{Value: 1}), allocs(withIDs); got > base {
		t.Errorf("an exemplar carrying trace_id+span_id costs %v allocs, one carrying neither %v: decoding an id must not allocate", got, base)
	}
	other := allocs(Exemplar{Value: 1, Labels: []Label{{Name: "other", Value: long}}})
	if got := allocs(Exemplar{Value: 1, Labels: []Label{{Name: "trace_id", Value: long}}}); got > other {
		t.Errorf("an over-long trace_id costs %v allocs, the same value under another name %v: it must be refused by length before anything is decoded", got, other)
	}
}
