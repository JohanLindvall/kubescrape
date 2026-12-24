// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"testing"

	"github.com/JohanLindvall/diskqueue"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// A producer that cannot rewind (the scraper, self-metrics) loses the batch
// when the spool refuses it, so the refusal must be counted, not only returned.
func TestFullSpoolCountsMetricDrop(t *testing.T) {
	send := &fakeSender{}
	// A one-byte cap: no frame fits.
	b, ls, ms := openBuffer(t, t.TempDir(), send, 1)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()

	before := obs.BufferFull.WithLabelValues("metrics").Value()
	err := b.ExportMetrics(context.Background(), metricsWith("cpu"))
	// Over the whole cap diskqueue reports the permanent ErrRecordTooLarge, not
	// ErrFull; both count into BufferFull.
	if !errors.Is(err, diskqueue.ErrRecordTooLarge) {
		t.Fatalf("ExportMetrics err = %v, want ErrRecordTooLarge", err)
	}
	if got := obs.BufferFull.WithLabelValues("metrics").Value() - before; got != 1 {
		t.Fatalf("BufferFull{metrics} rose by %v, want 1: a dropped metric batch must be counted", got)
	}
}

// An undecodable frame is dropped and the queue advances past it. That is data
// loss and must be counted.
func TestCorruptBatchDropIsCounted(t *testing.T) {
	send := &fakeSender{}
	dir := t.TempDir()
	b, ls, ms := openBuffer(t, dir, send, 0)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()

	if err := ms.add([]byte("definitely not a protobuf payload")); err != nil {
		t.Fatal(err)
	}
	if err := b.ExportMetrics(context.Background(), metricsWith("cpu")); err != nil {
		t.Fatal(err)
	}

	before := obs.BufferDroppedBatches.WithLabelValues("metrics").Value()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)

	// The good batch behind it still gets through (the queue must not wedge).
	testsupport.WaitFor(t, "the valid metric batch delivered", func() bool { return len(send.gotMetrics()) == 1 })
	if got := obs.BufferDroppedBatches.WithLabelValues("metrics").Value() - before; got != 1 {
		t.Fatalf("BufferDropped{metrics} rose by %v, want 1: the corrupt batch drop must be counted", got)
	}
}

// logsWithN builds one payload of n records, bodies body0..bodyN-1.
func logsWithN(body string, n int) plog.Logs {
	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	for range n {
		sl.LogRecords().AppendEmpty().Body().SetStr(body)
	}
	return ld
}

// A permanent rejection must count the records it discarded, not only the
// batch. With a spool the tailer's export returns the enqueue verdict, so these
// rejections never reach kubescrape_log_permanent_dropped_total, and a batch
// count cannot tell one lost line from a thousand.
func TestPermanentRejectionCountsRecords(t *testing.T) {
	send := &errSender{errs: map[string]error{
		"poison": &HTTPStatusError{Code: 400, Body: "bad payload"},
	}}
	b, ls, ms := openBuffer(t, t.TempDir(), &send.fakeSender, 0)
	defer func() { _ = ls.Close(); _ = ms.Close() }()
	b.logs.send = send.ExportLogs

	beforeBatches := obs.BufferDroppedBatches.WithLabelValues("logs").Value()
	beforeRecords := obs.BufferDroppedRecords.WithLabelValues("logs").Value()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)

	if err := b.ExportLogs(ctx, logsWithN("poison", 7)); err != nil {
		t.Fatal(err)
	}
	if err := b.ExportLogs(ctx, logsWith("good")); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "good batch delivered past the poison one", func() bool {
		got := send.gotLogs()
		return len(got) == 1 && got[0] == "good"
	})

	if got := obs.BufferDroppedBatches.WithLabelValues("logs").Value() - beforeBatches; got != 1 {
		t.Fatalf("dropped batches = %v, want 1", got)
	}
	if got := obs.BufferDroppedRecords.WithLabelValues("logs").Value() - beforeRecords; got != 7 {
		t.Fatalf("dropped records = %v, want 7 — a batch is 1..1024 records, so the batch "+
			"counter alone cannot size the loss on the path operators are told to alert on", got)
	}
}

// Metrics count data points, the unit used for that signal everywhere else.
func TestPermanentRejectionCountsMetricDataPoints(t *testing.T) {
	send := &fakeSender{}
	b, ls, ms := openBuffer(t, t.TempDir(), send, 0)
	defer func() { _ = ls.Close(); _ = ms.Close() }()
	b.metrics.send = func(context.Context, pmetric.Metrics) error {
		return &HTTPStatusError{Code: 400, Body: "bad payload"}
	}

	// 2 resources, 2 scopes, 2 metrics and 5 data points, so only counting
	// points gives 5. SetEmptyGauge replaces the Gauge: calling it per point
	// would leave a single point.
	md := pmetric.NewMetrics()
	cpu := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	cpu.SetName("cpu")
	cpuPoints := cpu.SetEmptyGauge().DataPoints()
	for range 3 {
		cpuPoints.AppendEmpty()
	}
	mem := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	mem.SetName("mem")
	memPoints := mem.SetEmptyGauge().DataPoints()
	for range 2 {
		memPoints.AppendEmpty()
	}
	const want = 5.0
	if got := md.DataPointCount(); got != int(want) {
		t.Fatalf("fixture builds %d data points, want %v", got, want)
	}

	beforeRecords := obs.BufferDroppedRecords.WithLabelValues("metrics").Value()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)

	if err := b.ExportMetrics(ctx, md); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "poison metric batch dropped from the spool", func() bool { return ms.stats().BacklogBytes == 0 })
	if got := obs.BufferDroppedRecords.WithLabelValues("metrics").Value() - beforeRecords; got != want {
		t.Fatalf("dropped metric data points = %v, want %v", got, want)
	}
}
