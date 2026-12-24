// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// Deliveries made during an earlier recovery, while this batch merely sat in
// the queue, must not count against a single later failure.
func TestBankedRecoveryDeliveriesDoNotDropGoodBatch(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs"}
	data := []byte("a perfectly good log batch")

	// Outage: the batch fails every cycle and nothing is delivered.
	for i := range 10 {
		if s.stuckTooLong(data) {
			t.Fatalf("dropped during the outage at cycle %d", i+1)
		}
	}

	// Recovery: three other batches are accepted while this one waits,
	// unattempted.
	s.delivered += 3

	// One failure after that is not poison evidence.
	if s.stuckTooLong(data) {
		t.Fatal("ZERO-LOSS BREACH: good batch dropped after a single failure following a recovery " +
			"it merely sat behind — banked deliveries must not spend the poison budget")
	}
}

type flakyThenPermSender struct {
	mu       sync.Mutex
	attempts int
	permFrom int // attempt index (1-based) from which the collector rejects permanently
}

func (s *flakyThenPermSender) ExportLogs(context.Context, plog.Logs) error { return nil }
func (s *flakyThenPermSender) ExportMetrics(context.Context, pmetric.Metrics) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	if s.attempts >= s.permFrom {
		return status.Error(codes.InvalidArgument, "permanent") // IsPermanent == true
	}
	return status.Error(codes.Unavailable, "transient")
}

// A batch that is first stuck on transient errors and then permanently rejected
// must lose its stuck entry, or entries leak toward the maxStuckTracked cap.
func TestStuckEntryForgottenOnPermanentRejection(t *testing.T) {
	// The first cycle is stuck and creates the entry; the next is rejected.
	send := &flakyThenPermSender{permFrom: stuckAfterAttempts + 1}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	ms, err := OpenBuffer(dir+"/metrics", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ms.Close() }()
	b := NewBuffered(send, ls, ms, nil, time.Millisecond, nil)

	if err := b.ExportMetrics(context.Background(), metricsWith("x")); err != nil {
		t.Fatal(err)
	}
	before := obs.BufferDroppedBatches.WithLabelValues("metrics").Value()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()

	testsupport.WaitFor(t, "batch permanently rejected and dropped", func() bool {
		return obs.BufferDroppedBatches.WithLabelValues("metrics").Value()-before == 1
	})
	testsupport.WaitFor(t, "spool drained", func() bool { return ms.stats().BacklogBytes == 0 })

	// Stop the drain goroutine before inspecting the sink's unsynchronized map.
	cancel()
	<-done
	if n := len(b.metrics.stuck); n != 0 {
		t.Fatalf("stuck map leaked %d entries after a permanent rejection; forget() was not called on the sendRejected path", n)
	}
}

// A full stuck map must evict its oldest entry rather than refuse a new
// payload. Entries leak when a payload leaves the queue another way (ErrCorrupt
// skip, recovery truncation), and refusing at the cap would let every later
// poison batch circle forever.
func TestStuckMapAtCapStillTracksNewPoison(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs", stuckResponded: true}
	for i := range maxStuckTracked {
		s.stuckTooLong([]byte{byte(i), byte(i >> 8), byte(i >> 16)})
	}
	if n := len(s.stuck); n != maxStuckTracked {
		t.Fatalf("precondition: stuck map holds %d entries, want %d", n, maxStuckTracked)
	}

	// A live collector delivers other batches between the poison payload's laps
	// and responds to every send.
	poison := []byte("the poison batch")
	dropped := false
	for i := 0; i < maxDrainCycles+2 && !dropped; i++ {
		dropped = s.stuckTooLong(poison)
		s.delivered++ // other batches get through between laps
	}
	if !dropped {
		t.Fatal("poison payload never dropped: the full stuck map refused to track it")
	}
	if n := len(s.stuck); n > maxStuckTracked {
		t.Fatalf("stuck map grew past its cap: %d", n)
	}
}

// One delivery during a blip must not let the resumed outage's transport
// failures spend the poison budget: laps count only when the collector
// responded to the send (sink.stuckResponded).
func TestBlipDeliveryThenOutageDoesNotDrop(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs"} // stuckResponded=false: transport failures
	data := []byte("a good batch")

	for i := range 5 {
		if s.stuckTooLong(data) {
			t.Fatalf("dropped during the initial outage at lap %d", i+1)
		}
	}
	s.delivered++ // a blip: one other batch gets through
	for i := range 10 {
		if s.stuckTooLong(data) {
			t.Fatalf("ZERO-LOSS BREACH: dropped during the resumed outage at lap %d after a single blip delivery", i+1)
		}
	}
}

// The drop path: the collector keeps responding with rejections to this batch
// while it delivers others.
func TestPoisonRespondedLapsDrop(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs", stuckResponded: true} // e.g. ResourceExhausted
	data := []byte("a poison batch")

	if s.stuckTooLong(data) {
		t.Fatal("dropped on first sighting")
	}
	// Each lap needs its own delivery of something else; the evidence expires.
	for lap := 1; lap < maxDrainCycles; lap++ {
		s.delivered++
		if s.stuckTooLong(data) {
			t.Fatalf("dropped on lap %d, before the budget was spent", lap)
		}
	}
	s.delivered++
	if !s.stuckTooLong(data) {
		t.Fatal("poison batch not dropped after maxDrainCycles responded laps with concurrent deliveries")
	}
}

// One early delivery must not license every later lap to spend budget. A
// collector answering ResourceExhausted to everything is back-pressuring, and
// dropping then destroys good data in the outage the buffer exists to survive.
func TestPoisonBudgetNotSpentWithoutConcurrentProgress(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs", stuckResponded: true}
	data := []byte("a batch stuck behind back-pressure")

	if s.stuckTooLong(data) {
		t.Fatal("dropped on first sighting")
	}
	s.delivered++ // one delivery, early
	if s.stuckTooLong(data) {
		t.Fatal("dropped one lap too early")
	}
	// Nothing else gets through from here, so the batch must survive any number
	// of laps.
	for lap := range 10 * maxDrainCycles {
		if s.stuckTooLong(data) {
			t.Fatalf("dropped on lap %d with no concurrent delivery: that is a back-pressure outage, not poison", lap)
		}
	}
}

// Only a collector's response is evidence that a payload is bad. A transport
// failure says nothing about it, and counting one destroys good data in an
// outage.
func TestRespondedErrorGRPCArm(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		// Back-pressure and outages: not evidence about this payload.
		{"unavailable", status.Error(codes.Unavailable, "collector restarting"), false},
		{"deadline", status.Error(codes.DeadlineExceeded, "too slow"), false},
		{"canceled", status.Error(codes.Canceled, "client went away"), false},
		// Genuine responses: the collector looked at the payload and refused it.
		{"invalid argument", status.Error(codes.InvalidArgument, "bad payload"), true},
		{"resource exhausted", status.Error(codes.ResourceExhausted, "message too large"), true},
		{"unimplemented", status.Error(codes.Unimplemented, "no logs service"), true},
		{"internal", status.Error(codes.Internal, "collector bug"), true},
		{"unauthenticated", status.Error(codes.Unauthenticated, "bad token"), true},
		// Not a status at all: a dial failure, a DNS miss, a closed connection.
		{"plain error", context.DeadlineExceeded, false},
	} {
		if got := respondedError(c.err); got != c.want {
			t.Errorf("%s: respondedError = %v, want %v", c.name, got, c.want)
		}
	}
}
