// SPDX-License-Identifier: MIT

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/slogtest"
	"time"

	"github.com/JohanLindvall/logfmt"
	"k8s.io/klog/v2"
)

// Lines are checked with this repo's own logfmt reader. It must recover exactly
// the logged pairs in order: a line that merely parses can still hold wrong pairs.

func logLine(t *testing.T, msg string, args ...any) []byte {
	t.Helper()
	var buf bytes.Buffer
	slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)).Info(msg, args...)
	line := buf.Bytes()
	if n := bytes.Count(line, []byte("\n")); n != 1 || !bytes.HasSuffix(line, []byte("\n")) {
		t.Fatalf("record spans %d newlines, so it is not one logfmt record: %q", n, line)
	}
	return bytes.TrimSuffix(line, []byte("\n"))
}

// pairs reads a line back as a consumer would. Only quoted values are unescaped,
// since a backslash means nothing outside quotes.
func pairs(t *testing.T, line []byte) [][2]string {
	t.Helper()
	if err := logfmt.Validate(line); err != nil {
		t.Fatalf("logfmt.Validate(%q) = %v", line, err)
	}
	var out [][2]string
	// One key can occur twice, so the quoted bit is read from the raw line at a cursor
	// and not looked up by key.
	cursor := 0
	err := logfmt.Iterate(line, func(k, v []byte) bool {
		val := string(v)
		if start := valueStart(line, cursor, k); start >= 0 {
			if quoted := line[start] == '"'; quoted {
				if logfmt.NeedsUnescape(v) {
					val = string(logfmt.AppendUnescape(nil, v))
				}
				cursor = start + len(v) + 2
			} else {
				cursor = start + len(v)
			}
		}
		out = append(out, [2]string{string(k), val})
		return true
	})
	if err != nil {
		t.Fatalf("logfmt.Iterate(%q) = %v", line, err)
	}
	return out
}

// valueStart returns the offset of the value after "key=" at or after from, or -1.
func valueStart(line []byte, from int, key []byte) int {
	needle := append(append([]byte(nil), key...), '=')
	i := bytes.Index(line[from:], needle)
	if i < 0 || from+i+len(needle) >= len(line) {
		return -1
	}
	return from + i + len(needle)
}

// One case per value shape this codebase logs.
func TestEveryLoggedValueShapeRoundTripsAsLogfmt(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		key  string
		val  any
		want string // what the reader must hand back
	}{
		{"plain", "pod", "kubescrape-agent-abcde", "kubescrape-agent-abcde"},
		{"spaces", "error", errors.New("connection refused to host"), "connection refused to host"},
		{"equals", "error", errors.New(`flag provided but not defined: -log-format=json`), "flag provided but not defined: -log-format=json"},
		{"quotes", "error", errors.New(`bad value "abc" for -x`), `bad value "abc" for -x`},
		{"escaped quotes", "error", errors.New(`he said \"hi\"`), `he said \"hi\"`},
		{"url", "url", "http://kubescrape.monitoring:8080/v1/self?wait=1s", "http://kubescrape.monitoring:8080/v1/self?wait=1s"},
		{"path", "path", "/var/log/containers/app_ns_c-0123.log", "/var/log/containers/app_ns_c-0123.log"},
		{"backslash path", "path", `C:\Users\bob`, `C:\Users\bob`},
		{"trailing backslash", "path", `/tmp/x\`, `/tmp/x\`},
		{"duration", "interval", 15 * time.Second, "15s"},
		{"zero duration", "backoff", time.Duration(0), "0s"},
		{"multiline", "error", errors.New("first line\nsecond\tline"), "first line\nsecond\tline"},
		{"empty", "addr", "", ""},
		{"zero int", "records", 0, "0"},
		{"false", "enrich", false, "false"},
		{"nil error", "error", error(nil), "<nil>"},
		{"logfmt inside", "note", `route=a namespace="b c"`, `route=a namespace="b c"`},
		{"unicode", "node", "nöde-1 ✓", "nöde-1 ✓"},
		{"only quotes", "value", `""`, `""`},
		{"leading space", "value", "  x", "  x"},
		{"float", "probability", 0.1, "0.1"},
		{"stringer", "level", slog.LevelWarn, "WARN"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			line := logLine(t, "a message with spaces", c.key, c.val)
			got := pairs(t, line)
			if len(got) != 4 {
				t.Fatalf("got %d pairs, want time/level/msg + the attribute: %q -> %v", len(got), line, got)
			}
			for i, want := range []string{"time", "level", "msg"} {
				if got[i][0] != want {
					t.Errorf("pair %d key = %q, want %q", i, got[i][0], want)
				}
			}
			if got[2][1] != "a message with spaces" {
				t.Errorf("msg = %q, want the message verbatim", got[2][1])
			}
			if got[3][0] != c.key {
				t.Errorf("attribute key = %q, want %q (line %q)", got[3][0], c.key, line)
			}
			if got[3][1] != c.want {
				t.Errorf("attribute value = %q, want %q (line %q)", got[3][1], c.want, line)
			}
		})
	}
}

// The one shape that does not round-trip: a control byte other than \n, \r or \t
// is written as \x00, as the reference logfmt encoder does, and this repo's reader
// does not decode that. The record and its other pairs must stay intact.
func TestControlBytesRenderAsEscapesTheReaderDoesNotDecode(t *testing.T) {
	t.Parallel()
	line := logLine(t, "m", "body", "a\x00b\x1bc", "path", "/tmp/x")
	got := pairs(t, line)
	if len(got) != 5 {
		t.Fatalf("got %d pairs, want 5: %q -> %v", len(got), line, got)
	}
	if got[3][0] != "body" || got[3][1] != "ax00bx1bc" {
		t.Errorf("body = %q=%q, want body=ax00bx1bc (the known rendering)", got[3][0], got[3][1])
	}
	if got[4] != [2]string{"path", "/tmp/x"} {
		t.Errorf("the pair AFTER the control bytes is %v, want path=/tmp/x — the damage must stay contained", got[4])
	}
}

// TextHandler alone writes `"my key"=v`, which reads back as two wrong pairs.
func TestUnsafeKeysAreSanitizedRatherThanCorruptingTheRecord(t *testing.T) {
	t.Parallel()
	cases := []struct{ key, want string }{
		{"my key", "my_key"},
		{"my=key", "my_key"},
		{`my"key`, "my_key"},
		{"my\tkey", "my_key"},
		{"my\nkey", "my_key"},
		{"", "_"},
		{"lowerCamelCase", "lowerCamelCase"},
		{"dotted.key", "dotted.key"},
		{"-flag-shaped", "-flag-shaped"},
		{"nöde", "nöde"},
		// TextHandler also quotes a key with a Unicode space, an unprintable rune or
		// invalid UTF-8. Printable non-ASCII ("nöde" above) must stay untouched.
		{"a\u00a0b", "a_b"}, // no-break space
		{"a\u2028b", "a_b"}, // line separator
		{"a\u200bb", "a_b"}, // zero-width space: not printable
		{"a\xffb", "a_b"},   // invalid UTF-8
		{"a\ufffdb", "a_b"}, // a literal replacement character, which TextHandler quotes too
	}
	for _, c := range cases {
		line := logLine(t, "m", c.key, "v")
		got := pairs(t, line)
		if len(got) != 4 {
			t.Fatalf("key %q produced %d pairs, want 4: %q -> %v", c.key, len(got), line, got)
		}
		if got[3][0] != c.want || got[3][1] != "v" {
			t.Errorf("key %q rendered as %q=%q, want %q=v (line %q)", c.key, got[3][0], got[3][1], c.want, line)
		}
	}
}

// ReplaceAttr is not called for groups, so Handle and WithGroup sanitize their
// names.
func TestGroupNamesAreSanitizedToo(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	log := slog.New(NewLogfmtHandler(&buf, slog.LevelDebug))

	log.Info("m", slog.Group("bad name", "k", "v"))
	line := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if got := pairs(t, line); len(got) != 4 || got[3][0] != "bad_name.k" {
		t.Errorf("inline group: got %v, want the group name sanitized (line %q)", got, line)
	}

	buf.Reset()
	log.WithGroup("bad name").With("a", "b").Info("m", "k", "v")
	line = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	got := pairs(t, line)
	if len(got) != 5 || got[3][0] != "bad_name.a" || got[4][0] != "bad_name.k" {
		t.Errorf("WithGroup: got %v, want sanitized group prefixes (line %q)", got, line)
	}

	buf.Reset()
	log.Info("m", slog.Group("outer x", slog.Group("inner y", "k", "v")))
	line = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if got := pairs(t, line); len(got) != 4 || got[3][0] != "outer_x.inner_y.k" {
		t.Errorf("nested group: got %v, want both names sanitized (line %q)", got, line)
	}
}

// slog flattens a group name into the key, so it must be sanitized at every depth,
// in a record and in With.
func TestGroupNamesAreSanitizedAtEveryDepthAndEveryDoor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		log  func(*slog.Logger)
		want string
	}{
		{
			name: "nested under a safe group",
			log:  func(l *slog.Logger) { l.Info("m", slog.Group("ok", slog.Group("bad key", "x", "v"))) },
			want: "ok.bad_key.x",
		},
		{
			name: "group passed to With",
			log:  func(l *slog.Logger) { l.With(slog.Group("bad key", "y", "w")).Info("m") },
			want: "bad_key.y",
		},
		{
			name: "group nested under a safe one passed to With",
			log: func(l *slog.Logger) {
				l.With(slog.Group("ok", slog.Group("bad key", "z", "q"))).Info("m")
			},
			want: "ok.bad_key.z",
		},
		{
			name: "WithGroup then a nested inline group",
			log: func(l *slog.Logger) {
				l.WithGroup("bad one").Info("m", slog.Group("ok", slog.Group("bad two", "k", "v")))
			},
			want: "bad_one.ok.bad_two.k",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			tc.log(slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)))
			line := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
			got := pairs(t, line)
			// A corrupted key shows up as an extra pair.
			if len(got) != 4 || got[3][0] != tc.want {
				t.Errorf("got %v, want one attribute keyed %q (line %q)", got, tc.want, line)
			}
		})
	}
}

// groupValuer resolves to a group, like klog's ObjectRef in client-go's records.
// calls counts LogValue invocations.
type groupValuer struct {
	name  string
	calls *atomic.Int32
}

func (g groupValuer) LogValue() slog.Value {
	if g.calls != nil {
		g.calls.Add(1)
	}
	return slog.GroupValue(slog.Group(g.name, slog.String("x", "1")))
}

// TextHandler resolves a LogValuer and then skips ReplaceAttr if the result is a
// group, so the handler must sanitize the attribute's key and the names inside.
func TestLogValuerGroupKeysAreSanitized(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		log  func(*slog.Logger)
		want string
	}{
		{
			name: "under a safe key",
			log:  func(l *slog.Logger) { l.Info("m", slog.Any("ok", groupValuer{name: "bad key"})) },
			want: "ok.bad_key.x",
		},
		{
			name: "under an unsafe key",
			log:  func(l *slog.Logger) { l.Info("m", slog.Any("bad top", groupValuer{name: "bad key"})) },
			want: "bad_top.bad_key.x",
		},
		{
			name: "passed to With",
			log:  func(l *slog.Logger) { l.With(slog.Any("bad top", groupValuer{name: "bad key"})).Info("m") },
			want: "bad_top.bad_key.x",
		},
		{
			name: "nested under a safe group",
			log: func(l *slog.Logger) {
				l.Info("m", slog.Group("ok", slog.Any("v", groupValuer{name: "bad inner"})))
			},
			want: "ok.v.bad_inner.x",
		},
		{
			// An empty key inlines the group, as slog does for a literal one.
			name: "under an empty key",
			log:  func(l *slog.Logger) { l.Info("m", slog.Any("", groupValuer{name: "bad key"})) },
			want: "bad_key.x",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			tc.log(slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)))
			line := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
			got := pairs(t, line)
			if len(got) != 4 || got[3] != [2]string{tc.want, "1"} {
				t.Errorf("got %v, want one attribute %s=1 (line %q)", got, tc.want, line)
			}
		})
	}
}

// Every client-go record with a klog.KObj carries a LogValuer.
func TestLogValuerIsResolvedOnce(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	var buf bytes.Buffer
	log := slog.New(NewLogfmtHandler(&buf, slog.LevelDebug))
	log.Info("m", slog.Any("obj", groupValuer{name: "pod", calls: &calls}))
	if n := calls.Load(); n != 1 {
		t.Errorf("LogValue ran %d times for one record, want 1", n)
	}
	calls.Store(0)
	log.With(slog.Any("obj", groupValuer{name: "pod", calls: &calls})).Info("m")
	if n := calls.Load(); n != 1 {
		t.Errorf("LogValue ran %d times for one With and one record, want 1", n)
	}
}

// slog ignores the zero Attr and inlines a group with an empty key; only an empty
// key on a real value becomes "_". slogtest does not catch a zero Attr rendered as
// `_=<nil>`.
func TestEmptyKeysKeepTheirSlogMeaning(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		log  func(*slog.Logger)
		want [][2]string // after time/level/msg
	}{
		{"zero attr", func(l *slog.Logger) { l.Info("m", slog.Attr{}) }, nil},
		{"zero attr via LogAttrs", func(l *slog.Logger) {
			l.LogAttrs(context.Background(), slog.LevelInfo, "m", slog.Attr{}, slog.String("k", "v"))
		}, [][2]string{{"k", "v"}}},
		{"zero attr via With", func(l *slog.Logger) { l.With(slog.Attr{}).Info("m") }, nil},
		{"inline group", func(l *slog.Logger) { l.Info("m", slog.Group("", slog.String("a", "1"))) }, [][2]string{{"a", "1"}}},
		{"inline group via With", func(l *slog.Logger) { l.With(slog.Group("", slog.String("b", "2"))).Info("m") }, [][2]string{{"b", "2"}}},
		{"inline group holding an unsafe one", func(l *slog.Logger) {
			l.Info("m", slog.Group("", slog.Group("bad key", slog.String("c", "3"))))
		}, [][2]string{{"bad_key.c", "3"}}},
		{"empty WithGroup on the handler", func(l *slog.Logger) {
			slog.New(l.Handler().WithGroup("")).Info("m", "d", "4")
		}, [][2]string{{"d", "4"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			tc.log(slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)))
			line := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
			got := pairs(t, line)
			if len(got) < 3 {
				t.Fatalf("got %v, want at least time/level/msg (line %q)", got, line)
			}
			if fmt.Sprint(got[3:]) != fmt.Sprint(tc.want) {
				t.Errorf("attributes = %v, want %v (line %q)", got[3:], tc.want, line)
			}
		})
	}
}

// Groups are nested back on '.', which is how slog flattens them.
func TestHandlerConformsToSlogtest(t *testing.T) {
	var buf *bytes.Buffer
	slogtest.Run(t, func(*testing.T) slog.Handler {
		buf = new(bytes.Buffer)
		return NewLogfmtHandler(buf, slog.LevelDebug)
	}, func(t *testing.T) map[string]any {
		m := map[string]any{}
		for _, kv := range pairs(t, bytes.TrimSuffix(buf.Bytes(), []byte("\n"))) {
			path := strings.Split(kv[0], ".")
			cur := m
			for _, seg := range path[:len(path)-1] {
				next, ok := cur[seg].(map[string]any)
				if !ok {
					next = map[string]any{}
					cur[seg] = next
				}
				cur = next
			}
			cur[path[len(path)-1]] = kv[1]
		}
		return m
	})
}

// slog.Handler must not modify the caller's slice.
func TestWithAttrsDoesNotRewriteTheCallersAttrs(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	as := []slog.Attr{slog.String("node", "n1"), slog.Group("bad key", slog.String("y", "w"))}
	_ = NewLogfmtHandler(&buf, slog.LevelDebug).WithAttrs(as)
	if as[1].Key != "bad key" {
		t.Errorf("WithAttrs sanitized the caller's own slice in place: %q", as[1].Key)
	}
}

// Attributes passed to With take a different path through TextHandler.
func TestWithAttrsRoundTrips(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)).
		With("node", "n 1", "bad key", "x").
		Info("m", "error", errors.New("a=b c"))
	line := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	want := [][2]string{{"msg", "m"}, {"node", "n 1"}, {"bad_key", "x"}, {"error", "a=b c"}}
	got := pairs(t, line)[2:] // skip time/level
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %v, want %v (line %q)", got, want, line)
	}
}

// A mis-paired log call must stay readable.
func TestDanglingArgumentStaysParseable(t *testing.T) {
	t.Parallel()
	line := logLine(t, "m", "orphan value with spaces")
	got := pairs(t, line)
	if len(got) != 4 || got[3][0] != "!BADKEY" || got[3][1] != "orphan value with spaces" {
		t.Errorf("got %v, want !BADKEY carrying the orphan (line %q)", got, line)
	}
}

// An attribute named msg adds a second pair with that key. logfmt.Get returns the
// first, but a consumer that builds a map keeps the last, which is why
// TestNoLogCallUsesASlogReservedKey refuses such calls.
func TestBuiltinKeyCollisionShadowsRatherThanCorrupts(t *testing.T) {
	t.Parallel()
	line := logLine(t, "the real message", "msg", "shadow")
	got := pairs(t, line)
	if len(got) != 4 || got[2] != [2]string{"msg", "the real message"} || got[3] != [2]string{"msg", "shadow"} {
		t.Fatalf("got %v, want both msg pairs in order (line %q)", got, line)
	}
	if v, ok := logfmt.Get(line, "msg"); !ok || string(v) != "the real message" {
		t.Errorf("Get(msg) = %q, want the record's own message to win", v)
	}
}

func TestLevelsRenderAsTheirNames(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	log := slog.New(NewLogfmtHandler(&buf, slog.LevelInfo))
	log.Debug("d")
	log.Info("i")
	log.Warn("w")
	log.Error("e")
	var levels []string
	for line := range bytes.SplitSeq(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n")) {
		v, _ := logfmt.Get(line, "level")
		levels = append(levels, string(v))
	}
	if got := strings.Join(levels, ","); got != "INFO,WARN,ERROR" {
		t.Errorf("levels = %q, want INFO,WARN,ERROR (debug suppressed at -log-level=info)", got)
	}
}

func TestUnknownLogLevelIsRejected(t *testing.T) {
	t.Parallel()
	if _, err := newLogger("chatty"); err == nil {
		t.Fatal("newLogger(chatty) = nil error, want a refusal naming the value")
	} else if !strings.Contains(err.Error(), `"chatty"`) {
		t.Errorf("error %q does not name the value the operator typed", err)
	}
	for _, lvl := range []string{"debug", "info", "warn", "error", "INFO", "WARN"} {
		if _, err := newLogger(lvl); err != nil {
			t.Errorf("newLogger(%q) = %v", lvl, err)
		}
	}
}

// captureStderr returns what f wrote to os.Stderr. SetupLogging binds os.Stderr
// when called, so f must call it, and no caller can be a t.Parallel test.
func captureStderr(t *testing.T, f func()) []byte {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old, oldDefault := os.Stderr, slog.Default()
	oldLogOut, oldLogFlags := log.Writer(), log.Flags()
	// There is no getter; setting the level returns the old one.
	oldBridge := slog.SetLogLoggerLevel(slog.LevelInfo)
	slog.SetLogLoggerLevel(oldBridge)
	os.Stderr = w
	t.Cleanup(func() {
		os.Stderr = old
		slog.SetDefault(oldDefault)
		// Restoring the default logger does not restore the stdlib log package's output.
		log.SetOutput(oldLogOut)
		log.SetFlags(oldLogFlags)
		slog.SetLogLoggerLevel(oldBridge)
		// klog and grpclog have no getter. Left alone they would write to a closed pipe in
		// later tests.
		klog.SetSlogLogger(oldDefault)
		setGRPCLogger(oldDefault)
	})
	f()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSuffix(out, []byte("\n"))
}

// client-go logs through klog, whose slog bridge names the error `err`. It must
// become `error`, or a grep for error= misses every API-server failure.
func TestKlogIsRoutedAsLogfmtWithTheErrorKey(t *testing.T) {
	line := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		klog.ErrorS(errors.New("boom"), "watch failed", "resource", "pods")
		klog.Flush()
	})
	if len(line) == 0 {
		t.Fatal("klog wrote nothing to the routed stderr: it is not going through the process logger")
	}
	got := pairs(t, line)
	want := map[string]string{"level": "ERROR", "msg": "watch failed", "error": "boom", "resource": "pods"}
	seen := map[string]string{}
	for _, p := range got {
		if p[0] == "err" {
			t.Errorf("klog's error rendered as err= rather than the vocabulary's error=: %q", line)
		}
		seen[p[0]] = p[1]
	}
	for k, v := range want {
		if seen[k] != v {
			t.Errorf("%s = %q, want %q (line %q)", k, seen[k], v, line)
		}
	}
}

// "g.err" is some other key, not the dependency's error.
func TestOnlyATopLevelErrKeyIsRenamed(t *testing.T) {
	t.Parallel()
	got := pairs(t, logLine(t, "m", "err", "top", slog.Group("g", "err", "nested")))
	if got[3] != [2]string{"error", "top"} || got[4] != [2]string{"g.err", "nested"} {
		t.Errorf("got %v, want error=top then g.err=nested", got)
	}
}

// What reaches the stdlib logger is net/http reporting handler panics and Accept
// errors, which are WARN and not the bridge's default INFO.
func TestStdlibLogLinesArriveAtWarn(t *testing.T) {
	line := captureStderr(t, func() {
		if _, err := SetupLogging("info"); err != nil {
			t.Fatal(err)
		}
		log.Printf("http: panic serving 10.0.0.1:34512: %v", "boom")
	})
	got := pairs(t, line)
	if len(got) != 3 {
		t.Fatalf("record has %d pairs, want time/level/msg: %q", len(got), line)
	}
	if got[1] != [2]string{"level", "WARN"} {
		t.Errorf("level pair = %v, want level=WARN (line %q)", got[1], line)
	}
	if got[2][0] != "msg" || !strings.Contains(got[2][1], "http: panic serving") {
		t.Errorf("message pair = %v; the stdlib message must survive intact", got[2])
	}
}
