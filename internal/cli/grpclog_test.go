// SPDX-License-Identifier: MIT

package cli

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/JohanLindvall/logfmt"
	"google.golang.org/grpc/grpclog"
)

// grpc-go's default logger writes plain text to stderr, which would break the
// logfmt stream. These tests go through the global that SetupLogging sets, so they
// fail if it stops routing grpclog.

// What an operator sees when the collector address is wrong.
func TestGRPCLogsGoThroughTheProcessLoggerAsLogfmt(t *testing.T) {
	line := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		grpclog.Errorf("[core] [Channel #1 SubChannel #2] grpc: addrConn.createTransport failed to connect to %s. Err: %v",
			"{collector.monitoring:4317}", errors.New("connection refused"))
	})
	if len(line) == 0 {
		t.Fatal("grpclog wrote nothing to the routed stderr: it is still writing through its own default logger")
	}
	got := pairs(t, line)
	if len(got) != 3 {
		t.Fatalf("record has %d pairs, want time/level/msg: %q", len(got), line)
	}
	if got[1] != [2]string{"level", "ERROR"} {
		t.Errorf("level pair = %v, want level=ERROR", got[1])
	}
	if k, v := got[2][0], got[2][1]; k != "msg" ||
		!strings.Contains(v, "addrConn.createTransport failed") || !strings.Contains(v, "connection refused") {
		t.Errorf("message pair = %v; the formatted grpc message must survive intact", got[2])
	}
}

// Only grpc's Error class is on stderr by default, so only it keeps a level the
// default prints. Info is channel state chatter, and Warning is partly
// peer-driven (TestGRPCPeerDrivenWarningsAreNotWarn).
func TestGRPCSeveritiesMapOntoTheProcessLevels(t *testing.T) {
	for _, tc := range []struct {
		level string
		want  string // levels, in call order
	}{
		{"info", "ERROR"},
		{"debug", "DEBUG,DEBUG,ERROR"},
	} {
		t.Run(tc.level, func(t *testing.T) {
			out := captureStderr(t, func() {
				if _, err := SetupLogging(tc.level); err != nil {
					t.Fatal(err)
				}
				grpclog.Infof("[core] Channel created")
				grpclog.Warningf("[core] grpc: addrConn.createTransport failed")
				grpclog.Errorln("[transport]", "connection error")
			})
			var levels []string
			for line := range bytes.SplitSeq(out, []byte("\n")) {
				if len(line) == 0 {
					continue
				}
				v, _ := logfmt.Get(line, "level")
				levels = append(levels, string(v))
			}
			if got := strings.Join(levels, ","); got != tc.want {
				t.Errorf("at -log-level=%s grpc levels = %q, want %q", tc.level, got, tc.want)
			}
		})
	}
}

// Println's trailing newline would end up in the message as an escaped \n.
func TestGRPCLineMethodsDoNotCarryATrailingNewline(t *testing.T) {
	line := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		grpclog.Errorln("[transport]", "connection error:", "desc = transport is closing")
	})
	v, ok := logfmt.Get(line, "msg")
	if !ok {
		t.Fatalf("no msg pair in %q", line)
	}
	if got := string(logfmt.AppendUnescape(nil, v)); got != "[transport] connection error: desc = transport is closing" {
		t.Errorf("msg = %q, want Println spacing with no trailing newline", got)
	}
}

// spyArg records whether fmt rendered it.
type spyArg struct{ rendered *bool }

func (s spyArg) String() string {
	*s.rendered = true
	return "rendered"
}

// grpc calls Infof on every channel state change, so its arguments must not be
// formatted at a level that discards the record.
func TestGRPCVerboseArgumentsAreNotFormattedWhenNothingWouldPrintThem(t *testing.T) {
	var rendered bool
	arg := spyArg{&rendered}
	out := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		grpclog.Infof("channel state %v", arg)
		grpclog.Info("channel state ", arg)
		grpclog.Infoln("channel state", arg)
	})
	if rendered {
		t.Error("grpc's Info arguments were formatted at -log-level=info, where the record is discarded")
	}
	if len(out) != 0 {
		t.Errorf("grpc Info reached the stream at -log-level=info: %q", out)
	}
	rendered = false
	out = captureStderr(t, func() {
		if _, err := SetupLogging("debug"); err != nil {
			t.Fatal(err)
		}
		grpclog.Infof("channel state %v", arg)
	})
	if !rendered {
		t.Error("grpc's Info arguments were not formatted at -log-level=debug")
	}
	if v, _ := logfmt.Get(out, "msg"); string(v) != "channel state rendered" {
		t.Errorf("msg = %q at -log-level=debug", v)
	}
}

// grpc guards its per-RPC logging with V(n). It must be off by default, and
// bounded at debug.
func TestGRPCVerbosityGateIsQuietByDefaultAndBoundedAtDebug(t *testing.T) {
	var buf bytes.Buffer
	at := func(l slog.Level) grpcLogger {
		return grpcLogger{slog.New(NewLogfmtHandler(&buf, l))}
	}
	if at(slog.LevelInfo).V(1) {
		t.Error("V(1) is true at -log-level=info: grpc's verbose sites would format on every RPC")
	}
	if !at(slog.LevelDebug).V(1) || !at(slog.LevelDebug).V(maxGRPCVerbosity) {
		t.Errorf("V(1..%d) is false at -log-level=debug: the verbose sites an incident needs are gated off", maxGRPCVerbosity)
	}
	if at(slog.LevelDebug).V(maxGRPCVerbosity + 1) {
		t.Errorf("V(%d) is true at -log-level=debug: nothing bounds a future high-verbosity site", maxGRPCVerbosity+1)
	}
}

// Any client can trigger part of grpc's Warning class before application code
// runs: a bad metadata header is logged verbatim, and may be 16 MiB. At the
// default level the record must not be written nor the peer's bytes formatted.
func TestGRPCPeerDrivenWarningsAreNotWarn(t *testing.T) {
	var rendered bool
	arg := spyArg{&rendered}
	out := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		grpclog.Warningf("Failed to decode metadata header (%q, %q): %v", "x-junk-bin", arg, "illegal base64")
		grpclog.Warning("Encountered http2.StreamError: ", arg)
		grpclog.Warningln("Encountered http2.StreamError:", arg)
	})
	if rendered {
		t.Error("a peer's header bytes were formatted at -log-level=info: an unauthenticated sender pays for the Sprintf")
	}
	if len(out) != 0 {
		t.Errorf("grpc's peer-driven Warning class reached the stream at -log-level=info: %q", out)
	}
	out = captureStderr(t, func() {
		if _, err := SetupLogging("debug"); err != nil {
			t.Fatal(err)
		}
		grpclog.Warningf("[core] grpc: addrConn.createTransport failed to connect to %s", "{collector:4317}")
	})
	v, ok := logfmt.Get(out, "level")
	if !ok || string(v) != "DEBUG" {
		t.Errorf("level = %q at -log-level=debug, want the connection line at DEBUG", v)
	}
	if v, _ := logfmt.Get(out, "msg"); !bytes.Contains(v, []byte("addrConn.createTransport failed")) {
		t.Errorf("msg = %q: the connection-failure line must survive the level change", v)
	}
}

// Some messages embed unbounded bytes from the wire, so the record is clipped at
// every level. This writes to a buffer because an unclipped message would fill
// captureStderr's pipe and hang the test instead of failing it.
func TestGRPCMessagesAreClippedIntoTheRecord(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	setGRPCLogger(slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)))
	t.Cleanup(func() { setGRPCLogger(old) })

	// The tail shows whether the message was clipped.
	huge := strings.Repeat("A", 1<<20) + "TAILOFTHEPEERSBYTES"
	grpclog.Warningf("Failed to decode metadata header (%q, %q): %v", "x-junk-bin", huge, "illegal base64")

	out := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if len(out) > 4<<10 {
		t.Errorf("record is %d bytes: a peer chose the size of a log line", len(out))
	}
	v, ok := logfmt.Get(out, "msg")
	if !ok {
		t.Fatalf("no msg pair in %q", out[:min(len(out), 200)])
	}
	msg := logfmt.AppendUnescape(nil, v)
	if bytes.Contains(msg, []byte("TAILOFTHEPEERSBYTES")) {
		t.Error("the peer's bytes reached the record whole: the message was not clipped")
	}
	if !bytes.Contains(msg, []byte("clipped")) {
		t.Errorf("a clipped message does not say so, so it cannot be told from a short one: %q", msg[:min(len(msg), 120)])
	}
	// The head carries the diagnosis.
	if !bytes.Contains(msg, []byte("Failed to decode metadata header")) {
		t.Error("clipping ate the head of the message, which is the half that says what happened")
	}
}

func TestGRPCMessageClipCutsOnARuneBoundary(t *testing.T) {
	// Two-byte runes, so the cut falls inside one at some offsets.
	for pad := range 4 {
		s := strings.Repeat("x", pad) + strings.Repeat("é", maxGRPCMessageBytes)
		got := clipMessage(s)
		if !utf8.ValidString(got) {
			t.Fatalf("clipMessage cut a rune in half at pad=%d", pad)
		}
		if len(got) >= len(s) {
			t.Fatalf("clipMessage did not cut an over-budget message at pad=%d: %d bytes in, %d out", pad, len(s), len(got))
		}
	}
	if got := clipMessage("short"); got != "short" {
		t.Errorf("clipMessage(short) = %q, want it untouched", got)
	}
}

// recordHandler keeps the records at or above level.
type recordHandler struct {
	slog.Handler
	level   slog.Level
	records []slog.Record
}

func (h *recordHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	h.records = append(h.records, r)
	return nil
}

// Every method's level, spacing rules and source, which is the method itself.
func TestGRPCLoggerMethods(t *testing.T) {
	args := []any{"a", "b", 1, 2, "c\n"}
	const (
		print   = "ab1 2c\n"
		println = "a b 1 2 c\n"
		printf  = "a-b-1-2-c\n"
		format  = "%s-%s-%d-%d-%s"
	)
	for _, tc := range []struct {
		method string
		call   func(grpcLogger)
		level  slog.Level
		msg    string
	}{
		{"Info", func(g grpcLogger) { g.Info(args...) }, slog.LevelDebug, print},
		{"Infoln", func(g grpcLogger) { g.Infoln(args...) }, slog.LevelDebug, println},
		{"Infof", func(g grpcLogger) { g.Infof(format, args...) }, slog.LevelDebug, printf},
		{"Warning", func(g grpcLogger) { g.Warning(args...) }, slog.LevelDebug, print},
		{"Warningln", func(g grpcLogger) { g.Warningln(args...) }, slog.LevelDebug, println},
		{"Warningf", func(g grpcLogger) { g.Warningf(format, args...) }, slog.LevelDebug, printf},
		{"Error", func(g grpcLogger) { g.Error(args...) }, slog.LevelError, print},
		{"Errorln", func(g grpcLogger) { g.Errorln(args...) }, slog.LevelError, println},
		{"Errorf", func(g grpcLogger) { g.Errorf(format, args...) }, slog.LevelError, printf},
		{"Fatal", func(g grpcLogger) { g.Fatal(args...) }, slog.LevelError, print},
		{"Fatalln", func(g grpcLogger) { g.Fatalln(args...) }, slog.LevelError, println},
		{"Fatalf", func(g grpcLogger) { g.Fatalf(format, args...) }, slog.LevelError, printf},
	} {
		t.Run(tc.method, func(t *testing.T) {
			h := &recordHandler{level: tc.level}
			tc.call(grpcLogger{slog.New(h)})
			if len(h.records) != 1 {
				t.Fatalf("got %d records at the method's own level, want 1", len(h.records))
			}
			r := h.records[0]
			if r.Level != tc.level || r.Message != tc.msg || r.NumAttrs() != 0 || r.Time.IsZero() {
				t.Errorf("record = %v %q with %d attrs at %v, want %v %q with none, timestamped",
					r.Level, r.Message, r.NumAttrs(), r.Time, tc.level, tc.msg)
			}
			frame, _ := runtime.CallersFrames([]uintptr{r.PC}).Next()
			if !strings.HasSuffix(frame.Function, "cli.grpcLogger."+tc.method) {
				t.Errorf("source function = %q, want grpcLogger.%s", frame.Function, tc.method)
			}

			h = &recordHandler{level: tc.level + 1}
			tc.call(grpcLogger{slog.New(h)})
			if len(h.records) != 0 {
				t.Errorf("logged above the enabled level: %v", h.records)
			}
		})
	}
}
