// SPDX-License-Identifier: MIT

package otlpexport

// A reserved payload aliases the diskqueue reader's scratch buffer, which the
// next read overwrites. A transport can still be writing a body after a failed
// attempt has returned (net/http's writeLoop, grpc's loopyWriter), so the drain
// must send a private copy.

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
)

// Without the copy the in-flight body becomes part of a different batch: a
// spliced protobuf the collector rejects or partly accepts.
func TestRawSendGetsAPrivateCopyOfTheReservedPayload(t *testing.T) {
	// Equal lengths, so the next read overwrites the scratch in place rather
	// than reallocating it, which would hide the problem.
	first := logsWith(strings.Repeat("A", 512))
	second := logsWith(strings.Repeat("B", 512))
	want, err := (&plog.ProtoMarshaler{}).MarshalLogs(first)
	if err != nil {
		t.Fatal(err)
	}

	var (
		retained []byte // what the "transport" is still writing, kept by REFERENCE
		sends    int
	)
	s, _ := countingSink(t, t.TempDir(), 1<<20, func(_ context.Context, data []byte) error {
		sends++
		if sends == 1 {
			// Not copied: it stands in for the bytes a transport is still
			// flushing.
			retained = data
			return errors.New("connection reset by peer") // transient: the batch is retried
		}
		return nil
	})
	if err := s.enqueue(first); err != nil {
		t.Fatal(err)
	}
	if err := s.enqueue(second); err != nil {
		t.Fatal(err)
	}
	s.drainUntilEmpty(context.Background())

	if sends < 3 {
		t.Fatalf("the drain made %d raw sends, want the retry of the first batch plus the second (>= 3): the aliasing window never opened", sends)
	}
	if len(retained) != len(want) {
		t.Fatalf("retained %d bytes, want %d", len(retained), len(want))
	}
	if !bytes.Equal(retained, want) {
		t.Fatalf("the payload handed to a failed send was rewritten under the transport: it now carries %d bytes of another batch. "+
			"The drain must hand the wire a private copy — the reserved slice is the diskqueue reader's scratch, and the next Reserve (or a Requeue) overwrites it in place",
			len(retained))
	}
}
