// SPDX-License-Identifier: MIT

package otlpexport

// A payload the collector will never accept must not hold the head of the
// queue: nothing behind it can retire meanwhile, so one sender could stall the
// logs of every other pod on the node. A payload with poison evidence therefore
// gets one attempt per lap.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// poisonSender accepts everything except log batches whose body starts with
// "poison", which it refuses with ResourceExhausted, a retryable code that
// IsPermanent does not catch.
type poisonSender struct {
	mu       sync.Mutex
	poison   int // attempts spent on the poison payload
	good     int // batches accepted
	bodies   []string
	refuseAl bool // refuse EVERYTHING (the outage case)
	// onAccept is the replace hook from keepBacklogDeep.
	onAccept func()
}

func (p *poisonSender) ExportLogs(_ context.Context, ld plog.Logs) error {
	p.mu.Lock()
	body := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str()
	if p.refuseAl || strings.HasPrefix(body, "poison") {
		p.poison++
		p.mu.Unlock()
		return status.Error(codes.ResourceExhausted, "message too large")
	}
	p.good++
	p.bodies = append(p.bodies, body)
	onAccept := p.onAccept
	p.mu.Unlock()
	acceptDelay()
	if onAccept != nil {
		onAccept()
	}
	return nil
}

func (p *poisonSender) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

func (p *poisonSender) counts() (poison, good int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.poison, p.good
}

// acceptDelay is what a delivery to a real collector costs; without it these
// tests spin the drain loop.
func acceptDelay() { time.Sleep(200 * time.Microsecond) }

// keepBacklogDeep keeps depth records queued behind the head. With nothing
// behind it a head is not rotated and nothing is delivered between its laps, so
// no lap is accountable. The depth is kept by handshake, not by outrunning the
// drain: the sender calls replace for every batch it accepts and waits until
// the new one is queued, which makes attempt counts exact on a loaded machine.
// The producer has its own goroutine because the drain must not enqueue into
// its own queue.
func keepBacklogDeep(t *testing.T, b *Buffered, buf *Buffer, body string, depth int64) (replace func(), stop func()) {
	t.Helper()
	req := make(chan chan struct{})
	quit := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once

	add := func() {
		if err := b.ExportLogs(context.Background(), logsWith(body)); err != nil {
			t.Errorf("keepBacklogDeep enqueue: %v", err)
		}
	}
	// Fill synchronously, so the drain never starts against an empty queue.
	for buf.stats().Backlog < depth {
		add()
	}
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			case ack := <-req:
				add()
				close(ack)
			}
		}
	}()
	// Returns at once when the keeper is stopped, so a drain still in flight
	// during teardown cannot block.
	replace = func() {
		ack := make(chan struct{})
		select {
		case req <- ack:
			select {
			case <-ack:
			case <-quit:
			}
		case <-quit:
		}
	}
	// Idempotent: callers both defer it and call it before reading the
	// counters.
	return replace, func() { once.Do(func() { close(quit) }); <-done }
}

// A poison head is given up on within a few laps, without spending a full retry
// cycle at the head on each.
func TestPoisonHeadDoesNotHoldTheQueueForEveryOtherProducer(t *testing.T) {
	send := &poisonSender{}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	b := NewBuffered(send, ls, nil, nil, 20*time.Millisecond, quietLogger())

	if err := b.ExportLogs(context.Background(), logsWith("poison-1")); err != nil {
		t.Fatal(err)
	}
	before := obs.BufferDroppedBatches.WithLabelValues("logs").Value()

	replace, stopProducing := keepBacklogDeep(t, b, ls, "good", 8)
	send.mu.Lock()
	send.onAccept = replace
	send.mu.Unlock()
	defer stopProducing()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	drained := make(chan struct{})
	go func() { b.Run(ctx); close(drained) }()

	deadline := time.Now().Add(20 * time.Second)
	for obs.BufferDroppedBatches.WithLabelValues("logs").Value()-before < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stopProducing()
	cancel()
	<-drained

	if got := obs.BufferDroppedBatches.WithLabelValues("logs").Value() - before; got != 1 {
		t.Fatalf("dropped batches = %v, want the one poison payload", got)
	}
	poison, good := send.counts()
	// One full cycle at the first sighting, then one attempt for each lap that
	// counts toward the drop.
	if want := stuckAfterAttempts + maxDrainCycles; poison > want {
		t.Fatalf("the poison payload cost %d wire attempts before it was given up on, want at most %d: "+
			"every one of them is spent HOLDING THE QUEUE HEAD, so a batch nothing will accept stalls "+
			"every other producer on the node", poison, want)
	}
	if good == 0 {
		t.Fatal("no other batch got through at all: the test proves nothing")
	}
}

// authFlakySender fails the one named body `fails` times with the 401 a token
// rotation produces, which IsPermanent classifies transient, and accepts
// everything else.
type authFlakySender struct {
	mu        sync.Mutex
	body      string
	fails     int
	tries     int
	delivered bool
	// onAccept is the replace hook from keepBacklogDeep.
	onAccept func()
}

func (a *authFlakySender) ExportLogs(_ context.Context, ld plog.Logs) error {
	a.mu.Lock()
	if ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str() != a.body {
		onAccept := a.onAccept
		a.mu.Unlock()
		acceptDelay()
		if onAccept != nil {
			onAccept()
		}
		return nil
	}
	a.tries++
	if a.fails > 0 {
		a.fails--
		a.mu.Unlock()
		return status.Error(codes.Unauthenticated, "token rotating")
	}
	a.delivered = true
	a.mu.Unlock()
	return nil
}

func (a *authFlakySender) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

func (a *authFlakySender) state() (tries int, delivered bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.tries, a.delivered
}

// A good payload that meets a responded transient error (a token rotation, a
// collector rollout) keeps its full retry depth however warm the sink is. Short
// laps must depend on evidence about this payload; gated on the sink's
// deliveries alone, they would drop it.
func TestGoodPayloadKeepsItsFullRetryDepthOnAWarmSink(t *testing.T) {
	send := &authFlakySender{body: "rotating-token", fails: stuckAfterAttempts - 1}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	b := NewBuffered(send, ls, nil, nil, 2*time.Millisecond, quietLogger())

	// Deliveries ahead of it and behind it keep the sink warm.
	for range 5 {
		if err := b.ExportLogs(context.Background(), logsWith("good")); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.ExportLogs(context.Background(), logsWith(send.body)); err != nil {
		t.Fatal(err)
	}
	before := obs.BufferDroppedBatches.WithLabelValues("logs").Value()
	replace, stopProducing := keepBacklogDeep(t, b, ls, "good", 8)
	send.mu.Lock()
	send.onAccept = replace
	send.mu.Unlock()
	defer stopProducing()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	drained := make(chan struct{})
	go func() { b.Run(ctx); close(drained) }()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := send.state(); ok {
			break
		}
		if obs.BufferDroppedBatches.WithLabelValues("logs").Value()-before > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	stopProducing()
	cancel()
	<-drained

	tries, delivered := send.state()
	if got := obs.BufferDroppedBatches.WithLabelValues("logs").Value() - before; got != 0 {
		t.Fatalf("dropped %v batches: a payload meeting a RESPONDED transient error (401 on a rotating "+
			"bearer token, 404 through a collector rollout) was rotated into drop evidence instead of "+
			"being retried — after only %d attempts, where stuckAfterAttempts is %d", got, tries, stuckAfterAttempts)
	}
	if !delivered {
		t.Fatalf("the payload was never delivered (%d attempts) although attempt %d would have succeeded",
			tries, stuckAfterAttempts)
	}
	if tries != stuckAfterAttempts {
		t.Fatalf("the payload cost %d attempts, want exactly %d: its first lap must be the full backed-off "+
			"cycle, so a transient condition lasting %d attempts is delivered on the next one",
			tries, stuckAfterAttempts, stuckAfterAttempts-1)
	}
}

// With the collector refusing everything nothing is poison: nothing may be
// dropped, and the full backed-off cycle must still pace the retries.
func TestTotalRefusalDropsNothingAndKeepsTheBackedOffCycle(t *testing.T) {
	send := &poisonSender{refuseAl: true}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	b := NewBuffered(send, ls, nil, nil, 5*time.Millisecond, quietLogger())

	for range 3 {
		if err := b.ExportLogs(context.Background(), logsWith("good")); err != nil {
			t.Fatal(err)
		}
	}
	before := obs.BufferDroppedBatches.WithLabelValues("logs").Value()

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	b.Run(ctx)

	if got := obs.BufferDroppedBatches.WithLabelValues("logs").Value() - before; got != 0 {
		t.Fatalf("dropped %v batches while the collector was refusing EVERYTHING: that is an outage, "+
			"not poison, and the buffer exists to survive it", got)
	}
	if attempts, _ := send.counts(); attempts < stuckAfterAttempts {
		t.Fatalf("only %d attempts in the whole window: the first cycle must still be the full backed-off one", attempts)
	}
}

func TestShortLapNeedsBothPayloadEvidenceAndAResponse(t *testing.T) {
	newSink := func() *sink[plog.Logs] {
		return &sink[plog.Logs]{kind: "logs", log: quietLogger(), backoff: time.Millisecond}
	}
	for _, tc := range []struct {
		name        string
		accountable bool
		err         error
		want        int
	}{
		// A lap that counts toward the drop, and the collector answering about
		// this payload: one attempt.
		{"accountable lap, collector refuses this payload", true, status.Error(codes.ResourceExhausted, "too large"), 1},
		{"accountable lap, collector answers Internal", true, status.Error(codes.Internal, "bug"), 1},
		// Back-pressure and transport failures say nothing about the payload,
		// so they keep the full cycle whatever the evidence.
		{"accountable lap, collector back-pressures", true, status.Error(codes.Unavailable, "restarting"), stuckAfterAttempts},
		{"accountable lap, collector times out", true, context.DeadlineExceeded, stuckAfterAttempts},
		{"accountable lap, collector answers 503", true, &HTTPStatusError{Code: 503}, stuckAfterAttempts},
		{"accountable lap, collector answers 429", true, &HTTPStatusError{Code: 429}, stuckAfterAttempts},
		// No evidence about this payload, so nothing is held against it: a
		// rotating token's 401 and a rollout's 404 must not cost it its retry
		// depth.
		{"no payload evidence, responded", false, status.Error(codes.ResourceExhausted, "too large"), stuckAfterAttempts},
		{"no payload evidence, 401 on a rotating token", false, status.Error(codes.Unauthenticated, "bad token"), stuckAfterAttempts},
		{"no payload evidence, 404 through a rollout", false, &HTTPStatusError{Code: 404}, stuckAfterAttempts},
		{"no payload evidence, transport", false, context.DeadlineExceeded, stuckAfterAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSink()
			attempts := 0
			got := s.trySend(context.Background(), func(context.Context) error {
				attempts++
				return tc.err
			}, tc.accountable)
			if got != sendStuck {
				t.Fatalf("trySend = %v, want sendStuck", got)
			}
			if attempts != tc.want {
				t.Fatalf("attempts = %d, want %d", attempts, tc.want)
			}
		})
	}
}

// However many batches the collector has accepted, a first sighting is no
// evidence against this payload.
func TestFirstSightingIsNeverAccountableHoweverWarmTheSink(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs", log: quietLogger(), backoff: time.Millisecond}
	s.delivered = 1000 // a busy, demonstrably-live collector
	data := []byte("a good batch meeting a transient condition")

	if s.accountableLap(data) {
		t.Fatal("a payload that has never failed a lap has no poison evidence: its first cycle must be full")
	}
	attempts := 0
	got := s.trySend(context.Background(), func(context.Context) error {
		attempts++
		if attempts < stuckAfterAttempts {
			return status.Error(codes.Unauthenticated, "token rotating")
		}
		return nil
	}, s.accountableLap(data))
	if got != sendOK {
		t.Fatalf("trySend = %v after %d attempts, want sendOK: a condition lasting %d attempts is delivered on the next",
			got, attempts, stuckAfterAttempts-1)
	}
	if attempts != stuckAfterAttempts {
		t.Fatalf("attempts = %d, want %d", attempts, stuckAfterAttempts)
	}
}

// Each short lap has to be earned by a fresh delivery of something else, or a
// queue holding only a refused payload would spin at wire speed. stuckTooLong
// records the evidence, so it is driven here as drainLoop does.
func TestShortLapMustBeEarnedByAFreshDelivery(t *testing.T) {
	s := &sink[plog.Logs]{kind: "logs", log: quietLogger(), backoff: time.Millisecond}
	s.delivered = 7 // the collector accepted plenty before this batch ever failed
	data := []byte("a poison batch")

	lap := func() int {
		t.Helper()
		attempts := 0
		got := s.trySend(context.Background(), func(context.Context) error {
			attempts++
			return status.Error(codes.ResourceExhausted, "too large")
		}, s.accountableLap(data))
		if got != sendStuck {
			t.Fatalf("trySend = %v, want sendStuck", got)
		}
		s.stuckTooLong(data) // what drainLoop does with a sendStuck, and what stamps the evidence
		return attempts
	}

	if n := lap(); n != stuckAfterAttempts {
		t.Fatalf("first lap attempts = %d, want the full cycle %d", n, stuckAfterAttempts)
	}
	if n := lap(); n != stuckAfterAttempts {
		t.Fatalf("second lap attempts = %d with no delivery since the first: the head is holding nothing "+
			"up, and a queue with nothing else to drain would spin on it at wire speed", n)
	}
	s.delivered++ // another batch got through while this one circled
	if n := lap(); n != 1 {
		t.Fatalf("attempts after a fresh delivery = %d, want 1: this lap is spending the poison budget, "+
			"so the remaining attempts only hold the shared queue head", n)
	}
	if n := lap(); n != stuckAfterAttempts {
		t.Fatalf("attempts = %d immediately after a short lap, want the full cycle %d: the evidence must be "+
			"re-earned every lap", n, stuckAfterAttempts)
	}
}
