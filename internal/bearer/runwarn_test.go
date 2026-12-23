// SPDX-License-Identifier: MIT

package bearer

// The first failure of each run warns and its repeats drop to Debug. A throttle
// alone would log a second outage inside the re-warn window at Debug, right below
// the recovery line.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestClientSecondFailureRunWarnsAgain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "first")
	log, buf := capture()
	c := newClock()
	f := NewFile(path, log, WithClock(c.now))

	if _, err := f.Token(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	if _, err := f.Token(); err != nil {
		t.Fatalf("Token = %v, want the last good value kept", err)
	}
	if n := strings.Count(buf.String(), "level=WARN"); n != 1 {
		t.Fatalf("the first run did not open on a WARN (%d):\n%s", n, buf.String())
	}

	write(t, path, "second")
	c.advance(2 * DefaultReadInterval)
	if _, err := f.Token(); err != nil {
		t.Fatal(err)
	}
	buf.Reset()

	// A new outage, still inside reWarnInterval of the first run's warn.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	if _, err := f.Token(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "level=WARN") {
		t.Errorf("a second failure run opened at Debug, under the recovery line:\n%s", out)
	}
}

func TestReceiverSecondFailureRunWarnsAgain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "first")
	log, buf := capture()
	c := newClock()
	r, err := NewRotating(path, log, WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	r.Tokens()
	if n := strings.Count(buf.String(), "level=WARN"); n != 1 {
		t.Fatalf("the first run did not open on a WARN (%d):\n%s", n, buf.String())
	}

	write(t, path, "second")
	c.advance(2 * DefaultReadInterval)
	r.Tokens()
	buf.Reset()

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	if got := r.Tokens(); len(got) == 0 {
		t.Fatal("Tokens = empty, want the last good accept set")
	}
	out := buf.String()
	if !strings.Contains(out, "level=WARN") {
		t.Errorf("a second failure run opened at Debug, under the recovery line:\n%s", out)
	}
}
