// SPDX-License-Identifier: MIT

package otlpexport

// A rule the disk-buffer drain states in comments and has to keep whole: a
// nack/commit applies to the queue handle the CALLER observed, never to
// whatever handle is installed at the moment of the call.

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
)

// rewindQ must roll back the reservation held on the handle it is GIVEN. With
// the handle re-read from the buffer instead, a rewind meant for a retired
// queue landed on its replacement and returned a record another reader had
// already reserved — redelivering it while the first reader still held it.
func TestRewindUsesTheCallersHandle(t *testing.T) {
	buf, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = buf.Close() }()

	stale, _ := buf.handles()
	for _, s := range []string{"first", "second"} {
		if err := buf.add([]byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	// Swap the handle out from under the caller, as a latched-I/O recovery does.
	buf.recover(stale)
	q, rd := buf.handles()
	if q == stale {
		t.Fatal("recover did not replace the queue handle")
	}
	// The NEW queue's reader takes a reservation.
	data, ok, _, err := rd.TryReserve()
	if err != nil || !ok {
		t.Fatalf("reserve on the fresh handle: ok=%v err=%v", ok, err)
	}
	if got := string(data); got != "first" {
		t.Fatalf("reserved %q, want %q", got, "first")
	}

	// A nack carrying the STALE handle must not touch that reservation.
	buf.rewindQ(stale)

	data, ok, _, err = rd.TryReserve()
	if err != nil {
		t.Fatalf("second reserve: %v", err)
	}
	if !ok {
		t.Fatal("second reserve returned nothing")
	}
	if got := string(data); got != "second" {
		t.Fatalf("a rewind on a retired handle rolled back the live queue's reservation: re-reserved %q, want %q", got, "second")
	}
}

// A commit on a dead handle must reopen the queue and redeliver the record.
func TestCommitOnADeadHandleRecoversTheQueue(t *testing.T) {
	buf, err := OpenBuffer(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = buf.Close() }()
	var logged bytes.Buffer
	s := &sink[plog.Logs]{buf: buf, kind: "logs", log: slog.New(slog.NewTextHandler(&logged, nil))}
	reserve := func() (string, int64) {
		t.Helper()
		_, rd := buf.handles()
		data, ok, off, err := rd.TryReserve()
		if err != nil || !ok {
			t.Fatalf("reserve: ok=%v err=%v", ok, err)
		}
		return string(data), off
	}
	for _, rec := range []string{"first", "second"} {
		if err := buf.add([]byte(rec)); err != nil {
			t.Fatal(err)
		}
	}

	_, off := reserve()
	q, rd := buf.handles()
	s.commit(q, rd, off)
	if now, _ := buf.handles(); now != q || logged.Len() != 0 {
		t.Fatalf("a successful commit was treated as a failure: %s", logged.String())
	}

	_, off = reserve()
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	s.commit(q, rd, off)
	if now, _ := buf.handles(); now == q {
		t.Fatal("the dead handle is still installed")
	}
	if !strings.Contains(logged.String(), "commit failed") {
		t.Errorf("the failed commit was not reported: %s", logged.String())
	}
	if got, _ := reserve(); got != "second" {
		t.Errorf("redelivered %q, want the uncommitted record", got)
	}
}
