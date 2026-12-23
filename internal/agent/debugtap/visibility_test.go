// SPDX-License-Identifier: MIT

package debugtap

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
)

// syncBuffer is a locked log sink: attach and detach are logged on net/http's
// connection goroutine while the test reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// captureLog installs a capturing default logger for the duration of a test.
func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	logged := &syncBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	// The gates are package-level, so replace them: an earlier test may have
	// spent the window.
	streamAttaches = &logdedupe.Throttle{}
	streamRefusals = &logdedupe.Throttle{}
	return logged
}

// An attached stream is a standing cost on the exporting goroutine until its
// reader disconnects, so the log must make a forgotten one findable.
func TestStreamAttachAndDetachAreLogged(t *testing.T) {
	logged := captureLog(t)
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "?signal=logs&attr=k8s.namespace.name%3Dteam-a")
	if err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(resp.Body)
	if !sc.Scan() { // the banner: the handler is now past the attach line
		t.Fatal("no banner line")
	}
	if out := logged.String(); !strings.Contains(out, "stream attached") ||
		!strings.Contains(out, "signal=logs") || !strings.Contains(out, "filters=1") {
		t.Fatalf("attach was not reported with its shape:\n%s", out)
	}
	_ = resp.Body.Close()

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logged.String(), "stream detached") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if out := logged.String(); !strings.Contains(out, "stream detached") || !strings.Contains(out, "dropped=0") {
		t.Fatalf("detach was not reported with its drop tally:\n%s", out)
	}
}

// The refused caller cannot see the other sessions, so the refusal belongs in
// the agent's log beside the attach lines that name them.
func TestStreamRefusalIsLogged(t *testing.T) {
	logged := captureLog(t)
	tap := New(&fakeInner{})
	for i := range maxSubscribers {
		sub, unsub := tap.subscribe(sigAll, nil, 100)
		if sub == nil {
			t.Fatalf("subscriber %d refused under the cap", i)
		}
		defer unsub()
	}
	rec := httptest.NewRecorder()
	tap.ServeHTTP(rec, httptest.NewRequest("GET", "/debug/otlp", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("over-cap stream = %d, want 503", rec.Code)
	}
	if out := logged.String(); !strings.Contains(out, "refusing a /debug/otlp stream") ||
		!strings.Contains(out, "streams=4") {
		t.Fatalf("the refusal was not reported:\n%s", out)
	}
}

// On the wire a marshal failure looks the same as no match, so the tap must
// report it. Pdata built in this process always marshals, so the seam is
// exercised directly.
func TestRenderFailureIsReportedAndNoMatchIsNot(t *testing.T) {
	logged := captureLog(t)
	tap := New(&fakeInner{})
	sub, unsub := tap.subscribe(sigAll, nil, 100)
	if sub == nil {
		t.Fatal("subscribe refused")
	}
	defer unsub()

	tap.offer(sigLogs, func(*subscriber) ([]byte, *renderFailure) { return nil, nil })
	if out := logged.String(); strings.Contains(out, "rendering a payload") {
		t.Fatalf("a no-match render was reported as a failure:\n%s", out)
	}

	fail := &renderFailure{signal: "metrics", err: context.DeadlineExceeded}
	// The gate is process-wide; claim a fresh window.
	marshalWarns = &logdedupe.Throttle{}
	tap.offer(sigMetrics, func(*subscriber) ([]byte, *renderFailure) { return nil, fail })
	out := logged.String()
	if !strings.Contains(out, "rendering a payload") || !strings.Contains(out, "signal=metrics") {
		t.Fatalf("the render failure was not reported:\n%s", out)
	}
	// A payload that fails to marshal fails on every export, so the second one
	// inside the window stays quiet.
	before := strings.Count(out, "rendering a payload")
	tap.offer(sigMetrics, func(*subscriber) ([]byte, *renderFailure) { return nil, fail })
	if got := strings.Count(logged.String(), "rendering a payload"); got != before {
		t.Fatalf("the render failure was reported %d times inside one throttle window, want %d", got, before)
	}
}

// A marshal error must not be folded into the no-match answer.
func TestRenderersDistinguishNoMatchFromFailure(t *testing.T) {
	tap := New(&fakeInner{})
	sub := &subscriber{signals: sigAll, sample: 100, filters: []attrFilter{newAttrFilter("nope", "*")}}
	if b, fail := tap.renderLogs(logsWithNamespaces("team-a"), sub); b != nil || fail != nil {
		t.Fatalf("no-match render = (%v, %v), want (nil, nil)", b, fail)
	}
	sub.filters = nil
	if b, fail := tap.renderMetrics(pmetric.NewMetrics(), sub); b != nil || fail != nil {
		t.Fatalf("empty render = (%v, %v), want (nil, nil)", b, fail)
	}
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	if b, fail := tap.renderLogs(ld, sub); b == nil || fail != nil {
		t.Fatalf("a matching render = (%v, %v), want bytes and no failure", b, fail)
	}
}

// The stream swaps its own drop tally to zero each time it reports, so the
// detach line needs a tally nothing resets.
func TestDetachTallyIsNotResetByTheOnStreamReport(t *testing.T) {
	sub := &subscriber{signals: sigAll, sample: 100, ch: make(chan []byte, 1)}
	sub.drop()
	sub.drop()
	if got := sub.dropped.Swap(0); got != 2 { // what the stream reports and clears
		t.Fatalf("stream-side tally = %d, want 2", got)
	}
	if got := sub.droppedAll.Load(); got != 2 {
		t.Fatalf("lifetime tally = %d after the stream cleared its own, want 2", got)
	}
}

// Nothing rate-limits refused requests, so an unthrottled line would flood at
// the client's retry rate and bury the attach lines.
func TestRepeatedStreamRefusalsAreThrottled(t *testing.T) {
	logged := captureLog(t)
	tap := New(&fakeInner{})
	for i := range maxSubscribers {
		sub, unsub := tap.subscribe(sigAll, nil, 100)
		if sub == nil {
			t.Fatalf("subscriber %d refused under the cap", i)
		}
		defer unsub()
	}
	for i := range 8 {
		rec := httptest.NewRecorder()
		tap.ServeHTTP(rec, httptest.NewRequest("GET", "/debug/otlp", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("refusal %d = %d, want 503", i, rec.Code)
		}
	}
	out := logged.String()
	if n := strings.Count(out, "refusing a /debug/otlp stream"); n != 1 {
		t.Fatalf("want one throttled refusal line for eight refused requests, got %d:\n%s", n, out)
	}
	// One line per window names how many streams are held and for how long.
	if !strings.Contains(out, "streams=4") || !strings.Contains(out, "oldest=") {
		t.Errorf("the refusal does not say who is holding the slots:\n%s", out)
	}
}

// The cap bounds concurrent streams, not the rate of reconnects. The pair is
// throttled together: a "detached" without its "attached" reads as a stream
// that was never there.
func TestRepeatedStreamAttachesAreThrottled(t *testing.T) {
	logged := captureLog(t)
	tap := New(&fakeInner{})
	srv := httptest.NewServer(http.HandlerFunc(tap.ServeHTTP))
	defer srv.Close()

	// connect opens a stream, waits for the banner, closes it and waits for the
	// slot to come back. Close the body before any assertion: srv.Close() waits
	// for the handler, so a Fatal with the stream open hangs the test.
	connect := func() {
		t.Helper()
		resp, err := http.Get(srv.URL + "?signal=logs")
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(resp.Body)
		if !sc.Scan() {
			_ = resp.Body.Close()
			t.Fatal("no banner line")
		}
		_ = resp.Body.Close()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, streams := tap.oldestStream(); streams == 0 {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("the stream never detached")
	}
	for range 3 {
		connect()
	}

	out := logged.String()
	if n := strings.Count(out, "stream attached"); n != 1 {
		t.Errorf("want one throttled attach line for three sessions, got %d:\n%s", n, out)
	}
	if n := strings.Count(out, "stream detached"); n != 1 {
		t.Errorf("the pair does not match: %d detach lines for one attach:\n%s", n, out)
	}
}
