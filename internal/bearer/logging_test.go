// SPDX-License-Identifier: MIT

package bearer

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// capture returns a Debug logger and its buffer. The assertions read the rendered
// line because that is what an operator sees.
func capture() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), &buf
}

// With nothing to fall back on the caller reports the error as its own failure, and
// Get drops it, so only this line names the credential file as the cause.
func TestClientWithNoTokenEverReadWarnsAndCounts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent")
	log, buf := capture()
	before := readErrors(t, roleClient)

	f := NewFile(path, log, WithClock(newClock().now))
	if got := f.Get(); got != "" {
		t.Fatalf("Get = %q, want empty", got)
	}
	line := buf.String()
	// The consequence must match what callers do: they fail the request locally
	// and send nothing, so no server returns a 401.
	if !strings.Contains(line, "level=WARN") || !strings.Contains(line, "every request that needs it fails") {
		t.Errorf("want a WARN naming the consequence, got:\n%s", line)
	}
	// tokenFile is the key every token-file line uses for the path, so one grep
	// finds them all.
	if !strings.Contains(line, "tokenFile="+path) {
		t.Errorf("the warn must name the file as tokenFile=; got:\n%s", line)
	}
	if got := readErrors(t, roleClient) - before; got != 1 {
		t.Errorf("kubescrape_bearer_token_read_errors_total{role=client} moved by %v, want 1", got)
	}
}

// A persisting failure must not log at the request rate: the first is a Warn, the
// repeats are Debug, and every one moves the counter.
func TestRepeatedClientReadFailuresDropToDebug(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent")
	log, buf := capture()
	c := newClock()
	f := NewFile(path, log, WithClock(c.now))

	before := readErrors(t, roleClient)
	for range 5 {
		_ = f.Get()
	}
	out := buf.String()
	if n := strings.Count(out, "level=WARN"); n != 1 {
		t.Errorf("WARN lines = %d, want exactly 1 (the rest are throttled to Debug):\n%s", n, out)
	}
	if n := strings.Count(out, "level=DEBUG"); n != 4 {
		t.Errorf("DEBUG lines = %d, want 4:\n%s", n, out)
	}
	if got := readErrors(t, roleClient) - before; got != 5 {
		t.Errorf("counter moved by %v, want 5 — the throttle bounds the LOG, never the rate", got)
	}
}

// Without the recovery line an operator cannot tell a fixed mount from a silent one.
func TestClientReportsRecoveryAndRotation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	log, buf := capture()
	c := newClock()
	f := NewFile(path, log, WithClock(c.now))

	if _, err := f.Token(); err == nil {
		t.Fatal("want an error while the file is absent")
	}
	write(t, path, "s3cret-value\n")
	if got, err := f.Token(); err != nil || got != "s3cret-value" {
		t.Fatalf("Token = %q, %v", got, err)
	}
	out := buf.String()
	if !strings.Contains(out, "succeeded again") {
		t.Errorf("want a recovery line, got:\n%s", out)
	}
	if strings.Contains(out, "token file changed") {
		t.Errorf("the first read must not report a change:\n%s", out)
	}

	buf.Reset()
	write(t, path, "second-value\n")
	c.advance(2 * DefaultReadInterval)
	if got, _ := f.Token(); got != "second-value" {
		t.Fatalf("Token = %q, want the rotated value", got)
	}
	out = buf.String()
	if !strings.Contains(out, "token file changed") || !strings.Contains(out, "bytes=12") {
		t.Errorf("want a change line carrying the LENGTH, got:\n%s", out)
	}
	if strings.Contains(out, "second-value") {
		t.Fatalf("THE TOKEN LEAKED INTO THE LOG:\n%s", out)
	}
}

// The accept set survives a failed re-read, so the resulting 401 arrives later and
// somewhere else unless it is reported here.
func TestReceiverReadFailureWarnsCountsAndRecovers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	write(t, path, "first")
	log, buf := capture()
	c := newClock()
	r, err := NewRotating(path, log, WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	before := readErrors(t, roleReceiver)

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultRefreshInterval)
	if got := r.Tokens(); len(got) != 1 || got[0] != "first" {
		t.Fatalf("Tokens = %v, want the last good set", got)
	}
	if got := readErrors(t, roleReceiver) - before; got != 1 {
		t.Errorf("kubescrape_bearer_token_read_errors_total{role=receiver} moved by %v, want 1", got)
	}
	out := buf.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "401") {
		t.Errorf("want a WARN naming the delayed symptom, got:\n%s", out)
	}

	buf.Reset()
	write(t, path, "second")
	c.advance(2 * DefaultReadInterval)
	got := r.Tokens()
	if len(got) != 2 || got[0] != "second" || got[1] != "first" {
		t.Fatalf("Tokens = %v, want the new token plus its predecessor", got)
	}
	out = buf.String()
	if !strings.Contains(out, "succeeded again") {
		t.Errorf("want a recovery line, got:\n%s", out)
	}
	if !strings.Contains(out, "bytes=6") {
		t.Errorf("the rotation line must carry the length, got:\n%s", out)
	}
	if strings.Contains(out, "second\"") || strings.Contains(out, "=second") {
		t.Fatalf("THE TOKEN LEAKED INTO THE LOG:\n%s", out)
	}
}
