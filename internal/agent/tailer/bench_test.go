// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"strconv"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// nullExporter accepts everything, so the pipeline is measured and not the network.
type nullExporter struct{}

func (nullExporter) ExportLogs(context.Context, plog.Logs) error { return nil }

// benchTailer feeds one resolved containerd file directly, bypassing the filesystem.
func benchTailer(b testing.TB, cfg Config) (*Tailer, *file) {
	b.Helper()
	cfg.Exporter = nullExporter{}
	cfg.Metadata = fakeMeta{}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 1 << 30 // flush manually
	}
	tl := New(cfg)
	f := &file{
		path:        "/var/log/containers/" + logName,
		source:      &compiledSource{name: "containers", containerd: true, multiline: cfg.Multiline},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	a := f.resource.Attributes()
	a.PutStr("k8s.namespace.name", "prod-payments")
	a.PutStr("k8s.pod.name", "payments-6f7b9c001")
	a.PutStr("k8s.container.name", "app")
	a.PutStr("k8s.node.name", "node-7")
	a.PutStr("service.name", "payments")
	a.PutStr("service.namespace", "prod-payments")
	a.PutStr("service.instance.id", "0123456789abcdef")
	tl.newPipeline(f)
	tl.files[f.path] = f
	return tl, f
}

func benchLines(n int) []string {
	base := time.Date(2026, 7, 11, 10, 0, 0, 0, time.UTC)
	out := make([]string, n)
	for i := range out {
		ts := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		switch i % 3 {
		case 0:
			out[i] = ts + ` stdout F {"level":"info","msg":"handled request","http_status":200,"method":"GET","path":"/api/v1/orders","latency_ms":42.5}`
		case 1:
			out[i] = ts + ` stdout F {"level":"debug","msg":"cache lookup","key":"user:1234","hit":true}`
		default:
			out[i] = ts + ` stderr F 2026/07/11 10:00:00 error contacting upstream: connection refused`
		}
	}
	return out
}

func feedAll(tl *Tailer, f *file, lines []string) {
	for _, l := range lines {
		feedOne(tl, f, l)
	}
}

// feedOne advances the file's offsets as consume does.
func feedOne(tl *Tailer, f *file, l string) {
	start := f.lineStart
	end := start + int64(len(l)) + 1
	tl.feedLine(context.Background(), f, l, start, end, time.Now())
	f.lineStart = end
	f.readPos = end
}

// BenchmarkIngestLine covers the CRI parse, offset ledger, multiline stages and batch
// append.
func BenchmarkIngestLine(b *testing.B) {
	tl, f := benchTailer(b, Config{Multiline: true})
	lines := benchLines(1024)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		feedOne(tl, f, lines[i])
		if i++; i == len(lines) {
			i = 0
			tl.batch = tl.batch[:0] // discard without flushing
		}
	}
}

// benchChunk builds one read-sized chunk of whole CRI lines and returns its line count.
func benchChunk() ([]byte, int) {
	var buf []byte
	n := 0
	for len(buf) < 64*1024 {
		for _, l := range benchLines(64) {
			buf = append(buf, l...)
			buf = append(buf, '\n')
			n++
		}
	}
	return buf, n
}

// One iteration is one 64 KiB read, so the figures are per chunk. consume's string(line)
// should be the only allocation per line.
func BenchmarkIngestChunk(b *testing.B) {
	tl, f := benchTailer(b, Config{Multiline: true})
	chunk, lines := benchChunk()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		tl.ingestChunk(ctx, f, chunk, false)
		tl.batch = tl.batch[:0] // discard without flushing
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(lines), "ns/line")
}

// flushShape is a production flush configuration and its allocation ceiling per line.
// BenchmarkIngestFlush and TestIngestFlushAllocationBudget share the shapes, so every
// reported shape is also enforced.
type flushShape struct {
	name    string
	cfg     Config
	lines   []string
	ceiling float64 // allocations per line
}

// flushShapes builds them afresh: a log-metrics set and a line filter hold per-tailer
// state.
func flushShapes(tb testing.TB) []flushShape {
	tb.Helper()
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "http_requests_total", Type: metrics.CounterType, Value: "1",
		Match:  []string{"level=info"},
		Labels: []string{"status=$http_status(_xx)"},
	}})
	if err != nil {
		tb.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"__severity__=debug"}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	return []flushShape{
		{"plain", Config{Multiline: true}, benchLines(1024), 4},
		{"enrich", Config{Multiline: true, Chain: logchain.Config{Enrich: true}}, benchLines(1024), 4},
		{"enrich+metrics+rules", Config{Multiline: true, Chain: logchain.Config{Enrich: true, LogMetrics: set, Rules: rules}}, benchLines(1024), 5},
		// Every line lifts a resource and a scope attribute.
		{"enrich+lift", Config{Multiline: true, Chain: logchain.Config{Enrich: true, LogAttrs: liftExtractor(tb)}}, liftLines(1024), 12},
	}
}

// BenchmarkIngestFlush measures pipeline, record building and export; enrich is the
// production shape.
func BenchmarkIngestFlush(b *testing.B) {
	for _, tc := range flushShapes(b) {
		b.Run(tc.name, func(b *testing.B) {
			tl, f := benchTailer(b, tc.cfg)
			ctx := context.Background()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				feedOne(tl, f, tc.lines[i])
				if i++; i == len(tc.lines) {
					i = 0
					tl.flush(ctx)
				}
			}
			// b.Loop stops the timer on exit, so the last batch's flush is charged here;
			// its lines are already in N.
			b.StartTimer()
			tl.flush(ctx)
			b.StopTimer()
			if got := strconv.Itoa(len(tl.batch)); got != "0" {
				b.Fatalf("batch not flushed: %s", got)
			}
		})
	}
}

// BenchmarkIngestFlushFiles is the plain shape with the lines spread over many files,
// where finding a record's group is a lookup in a map of that many.
func BenchmarkIngestFlushFiles(b *testing.B) {
	tl, first := benchTailer(b, Config{Multiline: true})
	files := benchFiles(tl, first, 64)
	lines := benchLines(1024)
	ctx := context.Background()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		feedOne(tl, files[i%len(files)], lines[i])
		if i++; i == len(lines) {
			i = 0
			tl.flush(ctx)
		}
	}
	// As in BenchmarkIngestFlush: charge the last batch's flush.
	b.StartTimer()
	tl.flush(ctx)
	b.StopTimer()
	if n := len(tl.batch); n != 0 {
		b.Fatalf("batch not flushed: %d", n)
	}
}

// benchFiles returns first and n-1 more files like it.
func benchFiles(tl *Tailer, first *file, n int) []*file {
	files := []*file{first}
	for i := 1; i < n; i++ {
		f := &file{
			path:        first.path + strconv.Itoa(i),
			source:      first.source,
			containerID: first.containerID,
			resolved:    true,
			resource:    pcommon.NewResource(),
		}
		first.resource.CopyTo(f.resource)
		f.resource.Attributes().PutInt("file", int64(i))
		tl.newPipeline(f)
		tl.files[f.path] = f
		files = append(files, f)
	}
	return files
}
