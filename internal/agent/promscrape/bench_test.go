// SPDX-License-Identifier: MIT

package promscrape

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/promparse"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// k8sScrapeBody synthesizes a typical Kubernetes workload exposition: repeated
// namespace/pod labels, counters, gauges and histograms with 12 buckets.
func k8sScrapeBody(series int) string {
	var sb strings.Builder
	sb.WriteString("# TYPE http_requests_total counter\n")
	for i := range series {
		fmt.Fprintf(&sb, "http_requests_total{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",method=\"GET\",code=\"200\",path=\"/api/v1/orders\"} %d\n", i%40, i*7)
	}
	sb.WriteString("# TYPE process_resident_memory_bytes gauge\n")
	for i := 0; i < series/4; i++ {
		fmt.Fprintf(&sb, "process_resident_memory_bytes{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\"} %d\n", i%40, 100000000+i)
	}
	sb.WriteString("# TYPE http_request_duration_seconds histogram\n")
	bounds := []string{"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}
	for i := 0; i < series/8; i++ {
		for bi, le := range bounds {
			fmt.Fprintf(&sb, "http_request_duration_seconds_bucket{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",handler=\"/api\",le=\"%s\"} %d\n", i%40, le, (bi+1)*10)
		}
		fmt.Fprintf(&sb, "http_request_duration_seconds_sum{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",handler=\"/api\"} 42.5\n", i%40)
		fmt.Fprintf(&sb, "http_request_duration_seconds_count{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",handler=\"/api\"} 120\n", i%40)
	}
	return sb.String()
}

// ksmSplitBody synthesizes a kube-state-metrics style exposition: family-major
// order, several rows per object for the phase-style families.
func ksmSplitBody(pods int) string {
	var sb strings.Builder
	sb.WriteString("# TYPE kube_pod_info gauge\n")
	for i := range pods {
		fmt.Fprintf(&sb, "kube_pod_info{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",uid=\"0a1b2c3d-1111-2222-3333-4444555%05d\",node=\"node9\"} 1\n", i, i)
	}
	sb.WriteString("# TYPE kube_pod_status_phase gauge\n")
	for i := range pods {
		for _, phase := range []string{"Pending", "Running", "Succeeded", "Failed", "Unknown"} {
			fmt.Fprintf(&sb, "kube_pod_status_phase{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",uid=\"0a1b2c3d-1111-2222-3333-4444555%05d\",phase=\"%s\"} 0\n", i, i, phase)
		}
	}
	return sb.String()
}

// BenchmarkSplitConvert measures the splitter routing path: parse -> convert
// -> per-object resources.
func BenchmarkSplitConvert(b *testing.B) {
	input := ksmSplitBody(200)
	sp, err := NewSplitters([]SplitterConfig{{
		Match: SplitterMatch{PodName: "ksm-.+"},
		Rules: []SplitRule{{
			Metrics: `kube_pod_.+`,
			GroupBy: map[string]string{
				"namespace": "k8s.namespace.name", "pod": "k8s.pod.name", "uid": "k8s.pod.uid",
			},
		}},
	}})
	if err != nil {
		b.Fatal(err)
	}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Splitters: sp, Kubelet: KubeletConfig{Meta: &fakeMetaSource{}},
		StartTime: time.Unix(1, 0),
	})
	target := testTarget("http://ksm:8080/metrics")
	target.Pod.Name = "ksm-abc"
	var points int
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	for b.Loop() {
		cb := newSplitBatcher(context.Background(), s, target, sp[0], time.Unix(2, 0))
		conv := newConverter(cb, nil)
		p := promparse.Get(promparse.Options{MaxLineBytes: 1 << 20})
		_, err := p.Parse(strings.NewReader(input), func(smp Sample) error {
			_ = conv.add(smp)
			return nil
		})
		promparse.Put(p)
		if err != nil {
			b.Fatal(err)
		}
		_ = conv.finish()
		points = cb.count()
	}
	if points == 0 {
		b.Fatal("no points")
	}
}

// cadvisorBenchBody synthesizes a cadvisor exposition: family-major order,
// per-container rows with cgroup ids, plus a per-device family.
func cadvisorBenchBody(containers int) string {
	var sb strings.Builder
	cg := func(i int) string {
		return fmt.Sprintf("/kubepods/burstable/pod0a1b2c3d-1111-2222-3333-4444555%05d/d4f00c1e8a2b4c5d6e7f80912a3b4c5d6e7f80912a3b4c5d6e7f80912a3%05d", i, i)
	}
	sb.WriteString("# TYPE container_cpu_usage_seconds_total counter\n")
	for i := range containers {
		fmt.Fprintf(&sb, "container_cpu_usage_seconds_total{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",id=\"%s\",image=\"img:1\"} 12.5\n", i, cg(i))
	}
	sb.WriteString("# TYPE container_fs_usage_bytes gauge\n")
	for i := range containers {
		for _, dev := range []string{"/dev/sda1", "/dev/sda2", "overlay"} {
			fmt.Fprintf(&sb, "container_fs_usage_bytes{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",id=\"%s\",device=\"%s\"} 4096\n", i, cg(i), dev)
		}
	}
	return sb.String()
}

// BenchmarkCadvisorConvert measures the cadvisor routing path: parse ->
// identity from the cgroup id -> per-pod/container resources.
func BenchmarkCadvisorConvert(b *testing.B) {
	input := cadvisorBenchBody(100)
	for _, rollups := range []bool{true, false} {
		name := "rollups"
		if !rollups {
			name = "norollups"
		}
		b.Run(name, func(b *testing.B) {
			s := New(Config{
				Node: "node1", Interval: time.Hour, Timeout: time.Second,
				Targets: staticTargets{}, Exporter: &captureExporter{},
				Kubelet:   KubeletConfig{Meta: &fakeMetaSource{}, DisableRollups: !rollups},
				StartTime: time.Unix(1, 0),
			})
			var points int
			b.SetBytes(int64(len(input)))
			b.ReportAllocs()
			for b.Loop() {
				cb := newCadvisorBatcher(context.Background(), s, time.Unix(2, 0))
				conv := newConverter(cb, nil)
				p := promparse.Get(promparse.Options{MaxLineBytes: 1 << 20})
				_, err := p.Parse(strings.NewReader(input), func(smp Sample) error {
					_ = conv.add(smp)
					return nil
				})
				promparse.Put(p)
				if err != nil {
					b.Fatal(err)
				}
				_ = conv.finish()
				points = cb.count()
			}
			if points == 0 {
				b.Fatal("no points")
			}
		})
	}
}

// BenchmarkBatcherAdd measures the batchers without the parser and the converter:
// one chunk of 400 points of one kind, over four described objects.
func BenchmarkBatcherAdd(b *testing.B) {
	sp, err := NewSplitters([]SplitterConfig{{
		Match: SplitterMatch{PodName: "ksm-.+"},
		Rules: []SplitRule{{
			Metrics: `kube_pod_.+`,
			GroupBy: map[string]string{"namespace": "k8s.namespace.name", "pod": "k8s.pod.name"},
		}},
	}})
	if err != nil {
		b.Fatal(err)
	}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Splitters: sp, Kubelet: KubeletConfig{Meta: &fakeMetaSource{}},
		StartTime: time.Unix(1, 0),
	})
	target := testTarget("http://ksm:8080/metrics")
	target.Pod.Name = "ksm-abc"

	const points = 400
	labels := make([][]Label, points)
	for i := range labels {
		labels[i] = []Label{
			{Name: "namespace", Value: "prod-payments"},
			{Name: "pod", Value: fmt.Sprintf("payments-6f7b9c%d", i/100)},
			{Name: "handler", Value: "/api/v1/orders"},
			{Name: "code", Value: strconv.Itoa(i % 100)},
		}
	}
	exemplar := Exemplar{Value: 0.5, Labels: []Label{{Name: "trace_id", Value: strings.Repeat("ab", 16)}}}
	exemplars := []Exemplar{exemplar, exemplar}
	buckets := []cumBucket{{0.1, 1}, {0.5, 4}, {1, 8}, {5, 9}, {math.Inf(1), 10}}
	quantiles := []quantileValue{{0.5, 1}, {0.9, 2}, {0.99, 3}}
	kinds := []struct {
		name string
		add  func(c chunker, labels []Label)
	}{
		{"number", func(c chunker, labels []Label) {
			c.addNumber(Sample{Name: "kube_pod_n", Labels: labels, Value: 1}, true)
		}},
		{"numberExemplar", func(c chunker, labels []Label) {
			c.addNumber(Sample{Name: "kube_pod_n", Labels: labels, Value: 1, Exemplar: &exemplar}, true)
		}},
		{"histogram", func(c chunker, labels []Label) {
			c.addHistogram("kube_pod_h", &histAcc{labels: labels, buckets: buckets, sum: 9, hasSum: true, count: 10, hasCount: true})
		}},
		{"histogramExemplars", func(c chunker, labels []Label) {
			c.addHistogram("kube_pod_h", &histAcc{labels: labels, buckets: buckets, exemplars: exemplars, sum: 9, hasSum: true, count: 10, hasCount: true})
		}},
		{"summary", func(c chunker, labels []Label) {
			c.addSummary("kube_pod_s", &summAcc{labels: labels, quantiles: quantiles, sum: 9, hasSum: true, count: 10, hasCount: true})
		}},
		{"exponential", func(c chunker, labels []Label) {
			c.(expSink).addExponential("kube_pod_e", expPoint{labels: labels, schema: 2, count: 7, sum: 9, hasSum: true, pos: []uint64{1, 2, 4}})
		}},
		{"exponentialExemplars", func(c chunker, labels []Label) {
			c.(expSink).addExponential("kube_pod_e", expPoint{labels: labels, exemplars: exemplars, schema: 2, count: 7, sum: 9, hasSum: true, pos: []uint64{1, 2, 4}})
		}},
	}
	for _, batcher := range []struct {
		name string
		c    chunker
	}{
		{"plain", newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))},
		{"split", newSplitBatcher(context.Background(), s, target, sp[0], time.Unix(2, 0))},
		{"cadvisor", newCadvisorBatcher(context.Background(), s, time.Unix(2, 0))},
	} {
		for _, kind := range kinds {
			_, exp := batcher.c.(expSink)
			// The kubelet scrape has neither native histograms nor exemplars.
			if !exp && (kind.name == "exponential" || strings.Contains(kind.name, "Exemplar")) {
				continue
			}
			b.Run(batcher.name+"/"+kind.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					for _, l := range labels {
						kind.add(batcher.c, l)
					}
					if got := batcher.c.count(); got != points {
						b.Fatalf("points = %d, want %d", got, points)
					}
					batcher.c.take()
				}
			})
		}
	}
}

// histSummBody synthesizes a histogram/summary-only exposition: the component
// series of one point (12 _bucket rows plus _sum and _count) all carry the same
// labels bar le, which is what the converter's per-family grouping keys on.
func histSummBody(sets int) string {
	var sb strings.Builder
	bounds := []string{"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}
	sb.WriteString("# TYPE http_request_duration_seconds histogram\n")
	for i := range sets {
		for bi, le := range bounds {
			fmt.Fprintf(&sb, "http_request_duration_seconds_bucket{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",handler=\"/api/v1/orders\",method=\"GET\",le=\"%s\"} %d\n", i, le, (bi+1)*10)
		}
		fmt.Fprintf(&sb, "http_request_duration_seconds_sum{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",handler=\"/api/v1/orders\",method=\"GET\"} 42.5\n", i)
		fmt.Fprintf(&sb, "http_request_duration_seconds_count{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",container=\"app\",handler=\"/api/v1/orders\",method=\"GET\"} 120\n", i)
	}
	sb.WriteString("# TYPE rpc_latency_seconds summary\n")
	for i := range sets {
		for _, q := range []string{"0.5", "0.9", "0.99"} {
			fmt.Fprintf(&sb, "rpc_latency_seconds{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",service=\"orders\",quantile=\"%s\"} 0.25\n", i, q)
		}
		fmt.Fprintf(&sb, "rpc_latency_seconds_sum{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",service=\"orders\"} 12.5\n", i)
		fmt.Fprintf(&sb, "rpc_latency_seconds_count{namespace=\"prod-payments\",pod=\"payments-6f7b9c%03d\",service=\"orders\"} 60\n", i)
	}
	return sb.String()
}

// BenchmarkHistogramConvert isolates component grouping: every sample routes through
// converter.hist/summ, and so through labelKey.
func BenchmarkHistogramConvert(b *testing.B) {
	input := histSummBody(400)
	var points int
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	for b.Loop() {
		bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
		conv := newConverter(bt, nil)
		p := promparse.Get(promparse.Options{MaxLineBytes: 1 << 20})
		_, err := p.Parse(strings.NewReader(input), func(s Sample) error {
			_ = conv.add(s)
			return nil
		})
		promparse.Put(p)
		if err != nil {
			b.Fatal(err)
		}
		_ = conv.finish()
		points = bt.count()
	}
	if points == 0 {
		b.Fatal("no points")
	}
}

// discardSink emits nothing, so allocations counted through it are the converter's own and
// not pdata's.
type discardSink struct{}

func (discardSink) addNumber(Sample, bool)        {}
func (discardSink) addHistogram(string, *histAcc) {}
func (discardSink) addSummary(string, *summAcc)   {}

// A converter lives for one scrape, so the largest histogram/summary family of every scrape
// builds a FRESH accumulator per label set. Presizing it from the previous set
// (bucketHint/quantHint) keeps that at four allocations: the struct, the key, the labels
// and the buckets.
func TestHistogramConvertAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	const sets = 400 // one histogram and one summary family of this many series
	var samples []Sample
	p := promparse.Get(promparse.Options{MaxLineBytes: 1 << 20})
	if _, err := p.Parse(strings.NewReader(histSummBody(sets)), func(s Sample) error {
		s.Labels = slices.Clone(s.Labels) // only valid during the callback
		samples = append(samples, s)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	promparse.Put(p)

	convert := func() {
		conv := newConverter(discardSink{}, nil)
		for _, s := range samples {
			if err := conv.add(s); err != nil {
				t.Fatal(err)
			}
		}
		if err := conv.finish(); err != nil {
			t.Fatal(err)
		}
	}
	// Four per fresh accumulator, plus the per-converter maps and order slice growing.
	const ceiling = 5 * 2 * sets
	if allocs := testing.AllocsPerRun(20, convert); allocs > ceiling {
		t.Fatalf("converting %d histogram and %d summary series allocates %v times, want <= %d "+
			"(an accumulator grown one append at a time costs ~9 per series)",
			sets, sets, allocs, ceiling)
	}
}

// BenchmarkConvertScrape measures the full parse -> filter -> convert -> OTLP
// pipeline for a typical Kubernetes exposition.
func BenchmarkConvertScrape(b *testing.B) {
	input := k8sScrapeBody(4000)
	filter, err := newMetricFilter([]FilterRule{
		{Action: "keep", Metrics: "http_request_duration_seconds_bucket", Labels: map[string]string{"handler": "/api"}},
		{Action: "drop", Metrics: "(go_|promhttp_|process_start_).+"},
	})
	if err != nil {
		b.Fatal(err)
	}
	var points int
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	for b.Loop() {
		bt := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
		conv := newConverter(bt, nil)
		fs := filter.session()
		p := promparse.Get(promparse.Options{MaxLineBytes: 1 << 20}) // the production path: pooled parser + reader
		_, err := p.Parse(strings.NewReader(input), func(s Sample) error {
			if !fs.Keep(s.Name, s.Labels) {
				return nil
			}
			_ = conv.add(s)
			return nil
		})
		promparse.Put(p)
		if err != nil {
			b.Fatal(err)
		}
		_ = conv.finish()
		points = bt.count()
	}
	if points == 0 {
		b.Fatal("no points")
	}
}

// fs.Keep runs once per SAMPLE. The name and label-value memos must make it allocation-free
// after the first sample of a family.
func TestFilterSessionAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	filter, err := newMetricFilter([]FilterRule{
		{Action: "keep", Metrics: "http_request_duration_seconds_bucket", Labels: map[string]string{"handler": "/api"}},
		{Action: "drop", Metrics: "(go_|promhttp_|process_start_).+"},
	})
	if err != nil {
		t.Fatal(err)
	}
	labels := []Label{
		{Name: "namespace", Value: "prod-payments"},
		{Name: "pod", Value: "payments-6f7b9c001"},
		{Name: "handler", Value: "/api"},
		{Name: "le", Value: "0.05"},
	}
	fs := filter.session()
	fs.Keep("http_request_duration_seconds_bucket", labels) // warm both memos
	if allocs := testing.AllocsPerRun(200, func() {
		fs.Keep("http_request_duration_seconds_bucket", labels)
	}); allocs != 0 {
		t.Fatalf("the per-sample filter path allocates %v times, want 0", allocs)
	}

	// Past maxMemoBytes, mask() computes into the session's scratch words, which must not
	// cost an allocation per sample either.
	spent := filter.session()
	spent.budget.bytes = maxMemoBytes
	if allocs := testing.AllocsPerRun(200, func() {
		spent.Keep("http_request_duration_seconds_bucket", labels)
	}); allocs != 0 {
		t.Fatalf("the over-budget filter path allocates %v times, want 0", allocs)
	}
	if len(spent.offsets) != 0 {
		t.Fatalf("the spent session still memoized %d names", len(spent.offsets))
	}

	// Past 128 rules a mask takes three words; a memo hit is still a reslice of the flat
	// backing array.
	many := make([]FilterRule, 0, 130)
	for i := range 129 {
		many = append(many, FilterRule{Action: "drop", Metrics: fmt.Sprintf("never_%d_.+", i)})
	}
	many = append(many, FilterRule{Action: "keep", Metrics: "http_.+", Labels: map[string]string{"handler": "/api"}})
	wide, err := newMetricFilter(many)
	if err != nil {
		t.Fatal(err)
	}
	ws := wide.session()
	if ws.words != 3 {
		t.Fatalf("a %d-rule filter has a %d-word mask, want 3", len(many), ws.words)
	}
	ws.Keep("http_request_duration_seconds_bucket", labels) // warm both memos
	if allocs := testing.AllocsPerRun(200, func() {
		ws.Keep("http_request_duration_seconds_bucket", labels)
	}); allocs != 0 {
		t.Fatalf("the multi-word filter path allocates %v times, want 0", allocs)
	}
}

// relabelBenchChain is a kube-prometheus-shaped metricRelabelings chain: a
// name-only drop, a keep on a low-cardinality join, and a drop keyed on the
// high-cardinality pod label, which the per-rule last-seen memo cannot help.
func relabelBenchChain(tb testing.TB) *relabelFilter {
	tb.Helper()
	var c relabelCache
	f, _, err := c.session([]kubemeta.RelabelRule{
		{Action: "drop", SourceLabels: []string{"__name__"}, Regex: "(go_|promhttp_|process_start_).+"},
		{Action: "keep", SourceLabels: []string{"namespace", "container"}, Regex: "prod-.*;app"},
		{Action: "drop", SourceLabels: []string{"pod"}, Regex: "canary-.*"},
	})
	if err != nil {
		tb.Fatal(err)
	}
	return f
}

// The relabel chain runs once per SAMPLE. Its last-seen memo must be free on a hit and on a
// miss, which re-copies into the buffer's existing capacity. The two alternating label sets
// make every call miss on the pod rule.
func TestRelabelChainAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	f := relabelBenchChain(t)
	a := []Label{{Name: "namespace", Value: "prod-payments"}, {Name: "pod", Value: "payments-6f7b9c001"}, {Name: "container", Value: "app"}}
	b := []Label{{Name: "namespace", Value: "prod-payments"}, {Name: "pod", Value: "payments-6f7b9c002"}, {Name: "container", Value: "app"}}
	f.Keep("http_requests_total", a) // warm every rule's memo buffer
	f.Keep("http_requests_total", b)
	if allocs := testing.AllocsPerRun(200, func() {
		f.Keep("http_requests_total", a)
		f.Keep("http_requests_total", b)
	}); allocs != 0 {
		t.Fatalf("the per-sample relabel path allocates %v times, want 0", allocs)
	}
}

// BenchmarkRelabelKeep reports the relabel chain's per-sample cost;
// TestRelabelChainAllocationBudget enforces it.
func BenchmarkRelabelKeep(b *testing.B) {
	f := relabelBenchChain(b)
	sets := make([][]Label, 64)
	for i := range sets {
		sets[i] = []Label{
			{Name: "namespace", Value: "prod-payments"},
			{Name: "pod", Value: fmt.Sprintf("payments-6f7b9c%03d", i)},
			{Name: "container", Value: "app"},
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		for _, ls := range sets {
			f.Keep("http_requests_total", ls)
		}
	}
}

// protoHistBody synthesizes a delimited-protobuf exposition of one classic histogram
// family: `metrics` label sets of 12 buckets each.
func protoHistBody(tb testing.TB, metrics int) []byte {
	tb.Helper()
	bounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, math.Inf(1)}
	fam := &dto.MetricFamily{
		Name: new("http_request_duration_seconds"), Help: new("Request latency."), Unit: new("seconds"),
		Type: dto.MetricType_HISTOGRAM.Enum(),
	}
	for i := range metrics {
		h := &dto.Histogram{SampleCount: new(uint64(120)), SampleSum: new(42.5)}
		for bi, ub := range bounds {
			h.Bucket = append(h.Bucket, &dto.Bucket{UpperBound: new(ub), CumulativeCount: new(uint64((bi + 1) * 10))})
		}
		fam.Metric = append(fam.Metric, &dto.Metric{
			Label: []*dto.LabelPair{
				{Name: new("namespace"), Value: new("prod-payments")},
				{Name: new("pod"), Value: new(fmt.Sprintf("payments-6f7b9c%03d", i))},
				{Name: new("handler"), Value: new("/api/v1/orders")},
			},
			Histogram: h,
		})
	}
	return protoBody(tb, fam)
}

const protoBenchMetrics = 500

// protoBenchScrape feeds one protobuf exposition through the protobuf front.
func protoBenchScrape(tb testing.TB, s *Scraper, body []byte) {
	tb.Helper()
	cb := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
	ss := s.newScrapeSession(context.Background(), cb, pipelineTargets, "t", "t", nil, true)
	if _, err := ss.parseProtoAndExport(bytes.NewReader(body)); err != nil {
		tb.Fatal(err)
	}
	if cb.count() == 0 {
		tb.Fatal("no points")
	}
}

// BenchmarkProtoClassicHistograms reports the protobuf front's per-sample cost;
// TestProtoClassicHistogramAllocationBudget enforces it.
func BenchmarkProtoClassicHistograms(b *testing.B) {
	body := protoHistBody(b, protoBenchMetrics)
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		NativeHistograms: true, Targets: staticTargets{}, Exporter: &captureExporter{},
		StartTime: time.Unix(1, 0),
	})
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		protoBenchScrape(b, s, body)
	}
}

// -scrape-native-histograms puts EVERY classic family of every target on this front, so
// component names are built once per family, each distinct bound is rendered once, and one
// component label slice is reused with only its le slot rewritten. One extra
// allocation per bucket row breaks the ceiling.
func TestProtoClassicHistogramAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	body := protoHistBody(t, protoBenchMetrics)
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		NativeHistograms: true, Targets: staticTargets{}, Exporter: &captureExporter{},
		StartTime: time.Unix(1, 0),
	})
	const samples = protoBenchMetrics * 14 // 12 buckets + _sum + _count
	allocs := testing.AllocsPerRun(20, func() { protoBenchScrape(t, s, body) })
	if perSample := allocs / samples; perSample > 7 {
		t.Fatalf("the protobuf front allocates %.2f times per sample (%v per scrape), want <= 7: "+
			"the family-invariant names, the bucket-bound strings or the component label sets are being rebuilt per row", perSample, allocs)
	}
}

// BenchmarkScrapeSession drives the whole production text front, including accept (sample
// bound, filter, relabel chain) and the per-sample exportIfFull poll, which
// BenchmarkConvertScrape bypasses. The exporter must DISCARD: a retaining one makes the GC
// what is measured.
func BenchmarkScrapeSession(b *testing.B) {
	input := k8sScrapeBody(4000)
	filters, err := NewMetricFilters(map[string][]FilterRule{
		"targets": {{Action: "drop", Metrics: "(go_|promhttp_|process_start_).+"}},
	})
	if err != nil {
		b.Fatal(err)
	}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: discardExporter{},
		StartTime: time.Unix(1, 0), Filters: filters,
	})
	ctx := context.Background()
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	for b.Loop() {
		cb := newBatcher(func(pcommon.Resource) {}, time.Unix(1, 0), time.Unix(2, 0))
		if _, err := s.parseAndExportFiltered(ctx, strings.NewReader(input), false, false, cb, "targets", "t", "t", nil); err != nil {
			b.Fatal(err)
		}
	}
}
