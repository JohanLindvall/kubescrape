// SPDX-License-Identifier: MIT

package otlpexport

// What an operator can see when the collector is missing, refuses, or comes
// back, and when the spool cannot take a batch.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func capturedLogger() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

// oneRecord is the smallest payload that reaches the wire.
func oneRecord() plog.Logs {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	return ld
}

// A collector that is not up yet: the line must name the endpoint and the
// reason, which the export counter does not.
func TestUnreachableCollectorIsNamedOnceWithItsEndpointAndARemedy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	endpoint := srv.URL
	srv.Close()

	log, dump := capturedLogger()
	c, err := New(Config{Endpoint: endpoint, Protocol: "http", Timeout: time.Second, Compression: "none"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	c.health = NewFailureReporter(log, "the OTLP collector", "endpoint", endpoint, "protocol", "http")

	before := obs.Exports.WithLabelValues("logs", "transient").Value()
	for range 5 {
		if err := c.ExportLogs(context.Background(), oneRecord()); err == nil {
			t.Fatal("expected the export to fail against a closed port")
		}
	}
	if got := obs.Exports.WithLabelValues("logs", "transient").Value() - before; got != 5 {
		t.Errorf("kubescrape_export_requests_total{logs,transient} delta = %v, want 5", got)
	}
	out := dump()
	// One line for five failures: a busy node exports several times a second.
	if n := strings.Count(out, "exports to the OTLP collector are failing"); n != 1 {
		t.Errorf("want exactly one failure line for a persisting outage, got %d:\n%s", n, out)
	}
	for _, want := range []string{"signal=logs", "class=transient", "endpoint=" + endpoint, "nothing is listening"} {
		if !strings.Contains(out, want) {
			t.Errorf("failure line does not carry %q:\n%s", want, out)
		}
	}
}

// The class separates transient data, which is coming back, from permanent
// data, which is being lost.
func TestRejectedPayloadIsClassifiedPermanentAndSaysSo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "cannot parse", http.StatusBadRequest)
	}))
	defer srv.Close()

	log, dump := capturedLogger()
	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: time.Second, Compression: "none"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	c.health = NewFailureReporter(log, "the OTLP collector", "endpoint", srv.URL)

	before := obs.Exports.WithLabelValues("logs", "permanent").Value()
	if err := c.ExportLogs(context.Background(), oneRecord()); err == nil {
		t.Fatal("expected a 400 to fail the export")
	}
	if got := obs.Exports.WithLabelValues("logs", "permanent").Value() - before; got != 1 {
		t.Errorf("kubescrape_export_requests_total{logs,permanent} delta = %v, want 1", got)
	}
	out := dump()
	if !strings.Contains(out, "class=permanent") || !strings.Contains(out, "malformed") {
		t.Errorf("a permanent rejection must say so and say why:\n%s", out)
	}
}

// The first failure warns, a persisting one is throttled, and recovery reports
// how long the outage lasted.
func TestFailureReporterWarnsOnceThenOnRecovery(t *testing.T) {
	log, dump := capturedLogger()
	r := NewFailureReporter(log, "the OTLP collector", "endpoint", "collector:4317")
	now := time.Unix(1000, 0)
	r.now = func() time.Time { return now }

	boom := status.Error(codes.Unavailable, "connection refused")
	for range 4 {
		r.Note("metrics", boom)
		now = now.Add(10 * time.Second)
	}
	if n := strings.Count(dump(), "are failing"); n != 1 {
		t.Fatalf("want 1 warning while the condition persists, got %d:\n%s", n, dump())
	}
	// Past the window it warns again, so a long outage is not silent.
	now = now.Add(failWarnEvery)
	r.Note("metrics", boom)
	if n := strings.Count(dump(), "are failing"); n != 2 {
		t.Fatalf("want a re-warn past the window, got %d lines:\n%s", n, dump())
	}
	if !strings.Contains(dump(), "failing=") {
		t.Errorf("a re-warn must carry how long this has been failing:\n%s", dump())
	}

	now = now.Add(time.Minute)
	r.Note("metrics", nil)
	out := dump()
	if !strings.Contains(out, "are being accepted again") || !strings.Contains(out, "outage=") {
		t.Errorf("recovery must be reported with the outage's length:\n%s", out)
	}
	r.Note("metrics", nil)
	if n := strings.Count(dump(), "accepted again"); n != 1 {
		t.Errorf("recovery must be reported once, got %d:\n%s", n, dump())
	}
}

// A rejection is a verdict on the payload, not on the destination. If it
// changed destination health, a healthy collector refusing one poison payload
// would log a warning and a recovery for every export.
func TestRejectedPayloadDoesNotFlapDestinationHealth(t *testing.T) {
	log, dump := capturedLogger()
	r := NewFailureReporter(log, "the OTLP collector", "endpoint", "collector:4317")
	now := time.Unix(1000, 0)
	r.now = func() time.Time { return now }

	poison := &HTTPStatusError{Code: 400, Body: "cannot parse"}
	for range 50 {
		r.Note("logs", poison) // the poison batch
		r.Note("logs", nil)    // and everything else, accepted
		now = now.Add(time.Second)
	}

	out := dump()
	if n := strings.Count(out, "are failing"); n != 0 {
		t.Errorf("a rejected payload must not read as an unreachable destination, got %d lines:\n%s", n, out)
	}
	if n := strings.Count(out, "accepted again"); n != 0 {
		t.Errorf("a destination that never failed must not recover, got %d lines:\n%s", n, out)
	}
	// It is reported, once per window.
	if n := strings.Count(out, "rejected this telemetry outright"); n != 1 {
		t.Fatalf("want exactly one throttled rejection line for 50 rejections, got %d:\n%s", n, out)
	}
	for _, want := range []string{"class=permanent", "signal=logs", "endpoint=collector:4317", "malformed"} {
		if !strings.Contains(out, want) {
			t.Errorf("the rejection line does not carry %q:\n%s", want, out)
		}
	}
}

// The rejection line repeats every window, with the number of payloads dropped
// since the previous one.
func TestRejectionsReWarnOnTheWindowWithTheirCount(t *testing.T) {
	log, dump := capturedLogger()
	r := NewFailureReporter(log, "the OTLP collector")
	now := time.Unix(0, 0)
	r.now = func() time.Time { return now }

	poison := status.Error(codes.InvalidArgument, "bad payload")
	r.Note("traces", poison)
	for range 3 {
		now = now.Add(time.Minute)
		r.Note("traces", poison)
	}
	if n := strings.Count(dump(), "rejected this telemetry outright"); n != 1 {
		t.Fatalf("want the rejection line throttled inside the window, got %d:\n%s", n, dump())
	}
	now = now.Add(failWarnEvery)
	r.Note("traces", poison)
	out := dump()
	if n := strings.Count(out, "rejected this telemetry outright"); n != 2 {
		t.Fatalf("want a re-warn past the window, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "rejected=4") || !strings.Contains(out, "over=") {
		t.Errorf("the re-warn must carry how many payloads were dropped and over how long:\n%s", out)
	}
}

// A transient failure still drives the reachability narrative while payloads
// are being rejected.
func TestRejectionsDoNotSuppressTheTransientNarrative(t *testing.T) {
	log, dump := capturedLogger()
	r := NewFailureReporter(log, "the OTLP collector")
	now := time.Unix(0, 0)
	r.now = func() time.Time { return now }

	r.Note("metrics", &HTTPStatusError{Code: 400, Body: "no"})
	r.Note("metrics", status.Error(codes.Unavailable, "connection refused"))
	now = now.Add(time.Second)
	r.Note("metrics", nil)

	out := dump()
	if n := strings.Count(out, "are failing"); n != 1 {
		t.Errorf("the transient outage must still warn once, got %d:\n%s", n, out)
	}
	if n := strings.Count(out, "accepted again"); n != 1 {
		t.Errorf("the transient outage must still report its recovery, got %d:\n%s", n, out)
	}
}

// Shutdown cancels every in-flight export at once, and reporting that as a
// failing collector is a false alarm.
func TestCancelledExportIsNotReportedAsAFailure(t *testing.T) {
	log, dump := capturedLogger()
	r := NewFailureReporter(log, "the OTLP collector")
	r.Note("logs", context.Canceled)
	// grpc-go's spelling; TestCancelledGRPCExportIsNotReportedAsAFailure drives
	// it.
	r.Note("logs", status.Error(codes.Canceled, "context canceled"))
	if strings.Contains(dump(), "are failing") {
		t.Errorf("a cancelled export must not read as a collector failure:\n%s", dump())
	}
}

// Each of these first-run mistakes has a different fix, which the raw error
// does not make clear.
func TestDiagnoseNamesTheFirstRunMistakes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"refused", errors.New("dial tcp 10.0.0.1:4317: connect: connection refused"), "nothing is listening"},
		{"dns", errors.New("dial tcp: lookup otel-collector: no such host"), "does not resolve"},
		{"tls to a plaintext port", errors.New("tls: first record does not look like a TLS handshake"), "-otlp-insecure"},
		{"untrusted ca", errors.New("x509: certificate signed by unknown authority"), "-otlp-tls-ca-file"},
		{"unimplemented", status.Error(codes.Unimplemented, "unknown service"), "does not serve this signal"},
		{"404 through a non-gRPC proxy", status.Error(codes.Unimplemented, "unexpected HTTP status code received from server: 404 (Not Found)"), "404"},
		// A plaintext gRPC client meeting the wrong listener.
		{"grpc to an http/1.1 port", status.Error(codes.Unavailable, `connection error: desc = "error reading server preface: http2: failed reading the frame payload: http2: frame too large, note that the frame header looked like an HTTP/1.1 header"`), "speaks HTTP/1.1, not gRPC"},
		{"plaintext grpc to a tls port", status.Error(codes.Unavailable, `connection error: desc = "error reading server preface: EOF"`), "insecure: false"},
		{"plaintext grpc reset", status.Error(codes.Unavailable, `connection error: desc = "error reading server preface: read tcp 10.0.0.2:51234->10.0.0.1:4317: read: connection reset by peer"`), "insecure: false"},
		{"auth", &HTTPStatusError{Code: 401}, "credentials"},
		{"too large", &HTTPStatusError{Code: 413}, "-otlp-max-send-bytes"},
		{"redirect", &HTTPStatusError{Code: 302}, "redirect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Diagnose(tc.err); !strings.Contains(got, tc.want) {
				t.Errorf("Diagnose(%v) = %q, want it to mention %q", tc.err, got, tc.want)
			}
		})
	}
	// An unrecognised error gets no hint rather than a guess.
	if got := Diagnose(errors.New("something nobody has seen")); got != "" {
		t.Errorf("an unknown error must not be given a made-up remedy, got %q", got)
	}
}

// Each extra part is its own round trip, auth build and gzip pass, so splits
// must be counted.
func TestSplitPartsAreCounted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		Compression: "none", MaxSendBytes: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	before := obs.ExportSplitParts.WithLabelValues("logs").Value()
	if err := c.ExportLogs(context.Background(), buildLogs(1, 200, 200)); err != nil {
		t.Fatal(err)
	}
	if got := obs.ExportSplitParts.WithLabelValues("logs").Value() - before; got < 1 {
		t.Errorf("kubescrape_export_split_parts_total{logs} did not move for a payload that had to be split")
	}
	// A payload that fits is not a split.
	before = obs.ExportSplitParts.WithLabelValues("logs").Value()
	if err := c.ExportLogs(context.Background(), oneRecord()); err != nil {
		t.Fatal(err)
	}
	if got := obs.ExportSplitParts.WithLabelValues("logs").Value() - before; got != 0 {
		t.Errorf("a payload sent whole must not count as a split, got %v", got)
	}
}

// What a split could not rescue has two causes with opposite remedies: one
// record too big for any part ("item"), or framing that leaves no room for
// content ("framing").
func TestOversizePartsAreCountedByReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	const capBytes = 4 << 10
	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Timeout: 5 * time.Second,
		Compression: "none", MaxSendBytes: capBytes})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	item := obs.ExportOversizeParts.WithLabelValues("logs", "item")
	framing := obs.ExportOversizeParts.WithLabelValues("logs", "framing")
	check := func(name string, ld plog.Logs, wantItem, wantFraming float64) {
		t.Helper()
		bi, bf := item.Value(), framing.Value()
		if err := c.ExportLogs(context.Background(), ld); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := item.Value() - bi; got != wantItem {
			t.Errorf("%s: kubescrape_export_oversize_parts_total{logs,item} moved %v, want %v", name, got, wantItem)
		}
		if got := framing.Value() - bf; got != wantFraming {
			t.Errorf("%s: kubescrape_export_oversize_parts_total{logs,framing} moved %v, want %v", name, got, wantFraming)
		}
	}

	ld := plog.NewLogs()
	sl := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty()
	sl.LogRecords().AppendEmpty().Body().SetStr("small")
	sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("x", 2*capBytes))
	check("a record over the cap", ld, 1, 0)

	// A resource whose framing leaves less than a quarter of the cap for
	// content: the split is abandoned and the remainder ships whole.
	ld = plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("sender.chosen", strings.Repeat("a", capBytes-512))
	sl = rl.ScopeLogs().AppendEmpty()
	for range 8 {
		sl.LogRecords().AppendEmpty().Body().SetStr(strings.Repeat("b", 200))
	}
	check("framing too large to split", ld, 0, 1)

	// A payload that splits cleanly reports neither.
	check("a clean split", buildLogs(1, 200, 200), 0, 0)
}

// A full spool means the collector has been down longer than the cap covers;
// one that cannot be written means the node's disk is failing. The line must
// tell them apart and name the directory.
func TestFullDiskBufferSaysSoWithItsDirectoryAndCap(t *testing.T) {
	log, dump := capturedLogger()
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 600) // small cap: a few frames
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	b := NewBuffered(&fakeSender{}, ls, nil, nil, 10*time.Millisecond, log)

	before := obs.BufferFull.WithLabelValues("logs").Value()
	filled := false
	for i := 0; i < 500 && !filled; i++ {
		if err := b.ExportLogs(context.Background(), logsWith("pad")); err != nil {
			filled = true
		}
	}
	if !filled {
		t.Fatal("cap too large: the spool never filled")
	}
	if obs.BufferFull.WithLabelValues("logs").Value() <= before {
		t.Error("kubescrape_buffer_full_total{logs} did not move")
	}
	out := dump()
	if !strings.Contains(out, "the disk buffer is refusing new batches") {
		t.Fatalf("a full spool must say so:\n%s", out)
	}
	for _, want := range []string{"signal=logs", "dir=", "maxBytes="} {
		if !strings.Contains(out, want) {
			t.Errorf("the line does not carry %q:\n%s", want, out)
		}
	}
	// Every producer meets this on every flush, so it must be throttled.
	if n := strings.Count(out, "the disk buffer is refusing new batches"); n != 1 {
		t.Errorf("want the full-spool line throttled to one, got %d", n)
	}
}

// After a failed reopen the spool answers ErrClosed forever, so the enqueue
// failure must say why.
func TestABrokenDiskBufferReportsWhyItCannotBeWrittenTo(t *testing.T) {
	log, dump := capturedLogger()
	ls, err := OpenBuffer(t.TempDir()+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	b := NewBuffered(&fakeSender{}, ls, nil, nil, 10*time.Millisecond, log)
	// Close stands in for a latched I/O failure: both leave a dead handle.
	if err := ls.Close(); err != nil {
		t.Fatal(err)
	}
	before := obs.BufferEnqueueErrors.WithLabelValues("logs").Value()
	if err := b.ExportLogs(context.Background(), logsWith("x")); err == nil {
		t.Fatal("expected the enqueue to fail on a closed spool")
	}
	if obs.BufferEnqueueErrors.WithLabelValues("logs").Value() <= before {
		t.Error("kubescrape_buffer_enqueue_errors_total{logs} did not move")
	}
	out := dump()
	if !strings.Contains(out, "the disk buffer cannot be written to") || !strings.Contains(out, "error=") {
		t.Errorf("a broken spool must report the filesystem's own error:\n%s", out)
	}
}

// A failed reopen leaves the signal without durability, and only this error
// names what to fix.
func TestAFailedDiskBufferReopenIsReported(t *testing.T) {
	log, dump := capturedLogger()
	dir := t.TempDir()
	buf, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	// NewBuffered gives the Buffer the signal name and logger that recover
	// reports with.
	_ = NewBuffered(&fakeSender{}, buf, nil, nil, time.Millisecond, log)

	q, _ := buf.handles()
	// The queue's directory becomes a regular file, so the reopen cannot
	// succeed.
	if err := os.RemoveAll(dir + "/logs"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/logs", []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	buf.recover(q)

	out := dump()
	if !strings.Contains(out, "could not be reopened") || !strings.Contains(out, "signal=logs") {
		t.Errorf("a failed reopen must name the signal and the error:\n%s", out)
	}
	// Every enqueue and drain iteration gets here while the handle stays dead,
	// so it must be throttled.
	buf.recover(q)
	if n := strings.Count(dump(), "could not be reopened"); n != 1 {
		t.Errorf("want the failed-reopen line throttled to one, got %d", n)
	}
}
