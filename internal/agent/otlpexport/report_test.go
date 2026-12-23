// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recordingHandler keeps every record as "LEVEL message|key=value|...", attributes
// in the order they were logged.
type recordingHandler struct {
	mu      sync.Mutex
	records []string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler       { panic("not used by the reporter") }
func (h *recordingHandler) WithGroup(string) slog.Handler            { panic("not used by the reporter") }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	line := r.Level.String() + " " + r.Message
	r.Attrs(func(a slog.Attr) bool {
		line += fmt.Sprintf("|%s=%v", a.Key, a.Value)
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, line)
	return nil
}

// take returns the records since the previous call.
func (h *recordingHandler) take() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.records
	h.records = nil
	return out
}

// The narration tests spell each record out: operators alert on these lines.
const (
	failingMsg   = "WARN exports to the OTLP collector are failing; this telemetry is not reaching its destination"
	acceptedMsg  = "INFO exports to the OTLP collector are being accepted again"
	rejectedMsg  = "WARN the OTLP collector rejected this telemetry outright; it is dropped rather than retried"
	narratedDest = "|endpoint=collector:4317|protocol=grpc"
	refusedTail  = "|note=the collector is back-pressuring or unavailable; the payload is retried|error=refused" + narratedDest
	poisonTail   = "|note=the collector rejected the payload as malformed; it will not be retried|error=poison" + narratedDest
)

// narratedError gives an HTTP outcome a short error text.
type narratedError struct {
	code int
	text string
}

func (e narratedError) Error() string { return e.text }
func (e narratedError) Unwrap() error { return &HTTPStatusError{Code: e.code} }

var (
	errRefused = narratedError{503, "refused"}
	errPoison  = narratedError{400, "poison"}
)

func narratedReporter(now func() time.Time) (*FailureReporter, *recordingHandler) {
	h := &recordingHandler{}
	r := NewFailureReporter(slog.New(h), "the OTLP collector", "endpoint", "collector:4317", "protocol", "grpc")
	r.now = now
	return r, h
}

type narrationStep struct {
	at     time.Duration // since the start of the test
	signal string
	err    error
	want   string // empty: nothing is logged
}

func runNarration(t *testing.T, steps []narrationStep) {
	t.Helper()
	start := time.Now()
	now := start
	r, h := narratedReporter(func() time.Time { return now })
	for i, s := range steps {
		now = start.Add(s.at)
		r.Note(s.signal, s.err)
		var want []string
		if s.want != "" {
			want = []string{s.want}
		}
		if got := h.take(); !slices.Equal(got, want) {
			t.Fatalf("step %d (%s at +%v, err=%v):\n got %q\nwant %q", i, s.signal, s.at, s.err, got, want)
		}
	}
}

func TestOutageNarration(t *testing.T) {
	const ms = time.Millisecond
	runNarration(t, []narrationStep{
		{0, "logs", nil, ""},
		{0, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=1" + refusedTail},
		{time.Second, "logs", errRefused, ""},
		// Neither a cancelled send nor a rejection is part of the outage.
		{2 * time.Second, "logs", context.Canceled, ""},
		{2 * time.Second, "logs", status.Error(codes.Canceled, "gone"), ""},
		{3 * time.Second, "logs", errPoison, rejectedMsg + "|signal=logs|class=permanent|rejected=1" + poisonTail},
		{5*time.Minute - 1, "logs", errRefused, ""},
		{5 * time.Minute, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=4|failing=5m0s" + refusedTail},
		{10*time.Minute - 1, "logs", errRefused, ""},
		// Repeats are measured from the last line written.
		{10*time.Minute + 1600*ms, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=6|failing=10m2s" + refusedTail},
		{15 * time.Minute, "logs", errRefused, ""},
		{15*time.Minute + 1400*ms, "logs", nil, acceptedMsg + "|signal=logs|failures=7|outage=15m1s" + narratedDest},
		{15*time.Minute + 2*time.Second, "logs", nil, ""},
		// A second outage inside the first one's window opens loud, and moves the
		// window.
		{15*time.Minute + 3*time.Second, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=1" + refusedTail},
		{16 * time.Minute, "logs", errRefused, ""},
		{20*time.Minute + 2*time.Second, "logs", errRefused, ""},
		{20*time.Minute + 3*time.Second, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=4|failing=5m0s" + refusedTail},
		{21 * time.Minute, "logs", nil, acceptedMsg + "|signal=logs|failures=4|outage=5m57s" + narratedDest},
	})
}

func TestOutagesAreNarratedPerSignal(t *testing.T) {
	runNarration(t, []narrationStep{
		{0, "logs", errRefused, failingMsg + "|signal=logs|class=transient|failures=1" + refusedTail},
		{time.Second, "metrics", errRefused, failingMsg + "|signal=metrics|class=transient|failures=1" + refusedTail},
		{2 * time.Second, "traces", nil, ""},
		{3 * time.Second, "logs", nil, acceptedMsg + "|signal=logs|failures=1|outage=3s" + narratedDest},
		{4 * time.Second, "logs", nil, ""},
		{5 * time.Second, "metrics", errRefused, ""},
		{6 * time.Second, "metrics", nil, acceptedMsg + "|signal=metrics|failures=2|outage=5s" + narratedDest},
	})
}

func TestRejectionNarration(t *testing.T) {
	const ms = time.Millisecond
	runNarration(t, []narrationStep{
		{0, "logs", errPoison, rejectedMsg + "|signal=logs|class=permanent|rejected=1" + poisonTail},
		{time.Second, "logs", errPoison, ""},
		{time.Second, "traces", errPoison, rejectedMsg + "|signal=traces|class=permanent|rejected=1" + poisonTail},
		// An accepted batch neither ends the window nor resets the count.
		{2 * time.Second, "logs", nil, ""},
		{5*time.Minute - 1, "logs", errPoison, ""},
		{5*time.Minute + 1600*ms, "logs", errPoison, rejectedMsg + "|signal=logs|class=permanent|rejected=3|over=5m2s" + poisonTail},
		{10 * time.Minute, "logs", errPoison, ""},
		// A lone rejection has no span, however long the window was.
		{20 * time.Minute, "traces", errPoison, rejectedMsg + "|signal=traces|class=permanent|rejected=1" + poisonTail},
		{20 * time.Minute, "logs", errPoison, rejectedMsg + "|signal=logs|class=permanent|rejected=2|over=14m58s" + poisonTail},
	})
}

// Callers share a reporter without coordinating: each line is written once and no
// failure is lost from its count.
func TestConcurrentNarrationLogsOnceAndCountsEveryFailure(t *testing.T) {
	const callers, each = 8, 50
	start := time.Now()
	now := start // only written while no caller runs
	r, h := narratedReporter(func() time.Time { return now })
	all := func(err error) {
		var wg sync.WaitGroup
		for range callers {
			wg.Go(func() {
				for range each {
					r.Note("logs", err)
				}
			})
		}
		wg.Wait()
	}
	check := func(want ...string) {
		t.Helper()
		if got := h.take(); !slices.Equal(got, want) {
			t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}

	all(errRefused)
	check(failingMsg + "|signal=logs|class=transient|failures=1" + refusedTail)
	all(errPoison)
	check(rejectedMsg + "|signal=logs|class=permanent|rejected=1" + poisonTail)

	now = start.Add(5 * time.Minute)
	all(errRefused)
	check(failingMsg + "|signal=logs|class=transient|failures=401|failing=5m0s" + refusedTail)
	all(errPoison)
	check(rejectedMsg + "|signal=logs|class=permanent|rejected=400|over=5m0s" + poisonTail)

	all(nil)
	check(acceptedMsg + "|signal=logs|failures=800|outage=5m0s" + narratedDest)
}
