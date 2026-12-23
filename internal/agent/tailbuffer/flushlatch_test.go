// SPDX-License-Identifier: MIT

package tailbuffer

// A push can complete after the shutdown Flush: http.Server.Shutdown does not
// interrupt an active handler, and the join on producers has a budget. Nothing
// flushes again, so buffering its spans would ack and lose them silently. It is
// decided at once on the spans present, and its keeps leave on that same push.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Its keeps leave on the push itself, the decision is counted as
// early{shutdown}, the verdict is cached, and the buffer stays empty.
func TestPostFlushPushIsDecidedImmediatelyAndItsAckIsHonest(t *testing.T) {
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()

	// An empty buffer latches too: main runs Flush unconditionally.
	b.Flush(ctx)

	early0 := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String()))
	kept0 := counter(obs.TailSampleSpans.WithLabelValues("kept"))

	if err := b.ExportTraces(ctx, payload("checkout",
		spanSpec{trace: 901, span: 1, end: 5}, spanSpec{trace: 901, span: 2, end: 5})); err != nil {
		t.Fatal(err)
	}
	if got := cap.sends(); got != 1 {
		t.Fatalf("sends = %d, want 1 (the keeps must leave on the straggler's own push)", got)
	}
	if got := cap.count(); got != 2 {
		t.Fatalf("exported %d spans, want 2", got)
	}
	if got := b.Stats(); got != (Stats{}) {
		t.Fatalf("the buffer holds %+v after a post-Flush push; nothing will ever flush it again", got)
	}
	if got := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String())) - early0; got != 1 {
		t.Fatalf("early{shutdown} counted %v, want 1 (one trace, decided once on both spans present)", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; got != 2 {
		t.Fatalf("spans{kept} counted %v, want 2", got)
	}

	// The verdict was cached, so a second straggler is an ordinary late span.
	late0 := counter(obs.TailSampleLate.WithLabelValues("kept"))
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 901, span: 3, end: 5})); err != nil {
		t.Fatal(err)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("kept")) - late0; got != 1 {
		t.Fatalf("late{kept} counted %v, want 1 (the second straggler must follow the cached verdict)", got)
	}
	if got := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String())) - early0; got != 1 {
		t.Fatalf("early{shutdown} counted %v after the second straggler, want still 1", got)
	}
	if got := b.Stats(); got != (Stats{}) {
		t.Fatalf("the buffer holds %+v after a late span", got)
	}
}

// The straggler's sender still holds its spans, so the forwarded payload must
// not carry otlpexport.Own: spooling it would ack the push for data that has
// not shipped.
func TestPostFlushDecidedSpansAreNotOwned(t *testing.T) {
	cap := &ownCapture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()
	b.Flush(ctx)

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 911, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	got := cap.marks()
	if len(got) != 1 || got[0] {
		t.Fatalf("marks = %v, want exactly one UNMARKED export: the sender still holds these spans, so a failed send is its retry's to recover, not the spool's to ack", got)
	}
}

// A push whose forward fails is NACKed with nothing tallied: the spans neither
// landed nor were lost. The sender's retry follows the cached verdict and is
// tallied once.
func TestPostFlushPushNACKsWithoutTallyingAndTheRetryTalliesOnce(t *testing.T) {
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()
	b.Flush(ctx)

	early0 := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String()))
	kept0 := counter(obs.TailSampleSpans.WithLabelValues("kept"))
	lost0 := counter(obs.TailSampleSpans.WithLabelValues("lost"))
	late0 := counter(obs.TailSampleLate.WithLabelValues("kept"))

	push := payload("checkout", spanSpec{trace: 921, span: 1, end: 5})
	cap.fail(errors.New("collector down"))
	if err := b.ExportTraces(ctx, push); err == nil {
		t.Fatal("a failed forward of a post-Flush straggler was acked; the sender's retry is the only recovery left")
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; got != 0 {
		t.Fatalf("spans{kept} counted %v on a NACKed push, want 0", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("lost")) - lost0; got != 0 {
		t.Fatalf("spans{lost} counted %v, want 0: the sender still holds the payload, so a NACK is not loss", got)
	}
	if got := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String())) - early0; got != 1 {
		t.Fatalf("early{shutdown} counted %v, want 1 (the decision happened and its verdict was cached even though the forward failed)", got)
	}
	if got := b.Stats(); got != (Stats{}) {
		t.Fatalf("the buffer holds %+v after a NACKed post-Flush push", got)
	}

	cap.fail(nil)
	if err := b.ExportTraces(ctx, push); err != nil {
		t.Fatal(err)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("kept")) - late0; got != 1 {
		t.Fatalf("late{kept} = %v across the NACK plus its retry, want exactly one payload's worth (1)", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; got != 0 {
		t.Fatalf("spans{kept} = %v, want 0 (the retry rides the late path; nothing double-tallies)", got)
	}
	if got := cap.count(); got != 1 {
		t.Fatalf("exported %d distinct spans, want 1", got)
	}
}

// A push whose trace is dropped still acks, without a send: a NACK would make
// the sender retry spans that nothing will keep.
func TestPostFlushDecidedDropAcksWithoutASend(t *testing.T) {
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{Config: errorsCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()
	b.Flush(ctx)

	dropped0 := counter(obs.TailSampleSpans.WithLabelValues("dropped"))
	early0 := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String()))
	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 931, span: 1, end: 5})); err != nil {
		t.Fatalf("a post-Flush push decided DROP must still be acked: %v", err)
	}
	if got := cap.sends(); got != 0 {
		t.Fatalf("sends = %d, want 0 (a decided drop has nothing to forward)", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("dropped")) - dropped0; got != 1 {
		t.Fatalf("spans{dropped} counted %v, want 1", got)
	}
	if got := counter(obs.TailSampleEarly.WithLabelValues(reasonShutdown.String())) - early0; got != 1 {
		t.Fatalf("early{shutdown} counted %v, want 1", got)
	}
	if got := b.Stats(); got != (Stats{}) {
		t.Fatalf("the buffer holds %+v", got)
	}

	// An ERROR span, which would be kept on its own, so this tests the cache
	// and not the policy.
	lateDrop0 := counter(obs.TailSampleLate.WithLabelValues("dropped"))
	if err := b.ExportTraces(ctx, payload("checkout",
		spanSpec{trace: 931, span: 2, end: 5, status: ptrace.StatusCodeError})); err != nil {
		t.Fatal(err)
	}
	if got := cap.sends(); got != 0 {
		t.Fatalf("sends = %d, want 0", got)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("dropped")) - lateDrop0; got != 1 {
		t.Fatalf("late{dropped} counted %v, want 1", got)
	}
}

// A push with both a late span for a trace Flush decided and a new trace
// forwards both in one send and tallies each on its own counter.
func TestPostFlushPushMixesLateSpansAndNewTraces(t *testing.T) {
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{Config: alwaysCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()

	if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: 941, span: 1, end: 5})); err != nil {
		t.Fatal(err)
	}
	b.Flush(ctx)

	late0 := counter(obs.TailSampleLate.WithLabelValues("kept"))
	kept0 := counter(obs.TailSampleSpans.WithLabelValues("kept"))
	sends0 := cap.sends()
	if err := b.ExportTraces(ctx, payload("checkout",
		spanSpec{trace: 941, span: 2, end: 5},                // late: follows the flush's cached keep
		spanSpec{trace: 942, span: 1, end: 5})); err != nil { // new: decided by the latch
		t.Fatal(err)
	}
	if got := cap.sends() - sends0; got != 1 {
		t.Fatalf("sends = %d, want 1 (both classes leave in the push's one payload)", got)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("kept")) - late0; got != 1 {
		t.Fatalf("late{kept} counted %v, want 1", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; got != 1 {
		t.Fatalf("spans{kept} counted %v, want 1 (the new trace's span)", got)
	}
	if got := b.Stats(); got != (Stats{}) {
		t.Fatalf("the buffer holds %+v", got)
	}
}

// Flush must hold the lock throughout, where a sweep releases it between
// chunks. A straggler landing in a gap would find the buffer latched and decide
// everything in it, sending other senders' acked spans on its own push, neither
// marked otlpexport.Own nor counted lost on a NACK. So no batch may mix the
// straggler's trace with another.
func TestFlushDoesNotHandOtherSendersSpansToAStraggler(t *testing.T) {
	const traces = 4 * decideChunk // several chunks' worth
	const straggler = uint64(999_999)

	first := make(chan struct{})
	var once sync.Once
	slow := func(tailsample.Trace) (bool, bool) {
		once.Do(func() { close(first) })
		t0 := time.Now()
		for time.Since(t0) < 20*time.Microsecond { // stand in for a Starlark policy
		}
		return true, false
	}
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{
		Config: tailsample.Config{
			Policies: []tailsample.PolicyConfig{{Name: "slow", Type: tailsample.TypeScript}},
			Script:   slow,
		},
		DecisionWait: "1m",
		MaxTraces:    traces + 2,
	}, cap)
	ctx := context.Background()

	for i := uint64(1); i <= traces; i++ {
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: i, span: 1, end: 5})); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		<-first // the flush is deciding from here
		if err := b.ExportTraces(ctx, payload("checkout", spanSpec{trace: straggler, span: 1, end: 5})); err != nil {
			t.Error(err)
		}
	}()
	b.Flush(ctx)
	<-done

	cap.mu.Lock()
	defer cap.mu.Unlock()
	for _, td := range cap.batches {
		mine, others := false, 0
		rss := td.ResourceSpans()
		for i := 0; i < rss.Len(); i++ {
			sss := rss.At(i).ScopeSpans()
			for j := 0; j < sss.Len(); j++ {
				sp := sss.At(j).Spans()
				for k := 0; k < sp.Len(); k++ {
					if sp.At(k).TraceID() == traceID(straggler) {
						mine = true
					} else {
						others++
					}
				}
			}
		}
		if mine && others > 0 {
			t.Fatalf("a straggler push landing mid-flush acked %d other senders' spans: the flush released the mutex between chunks, so take() decided traces that were never this push's", others)
		}
	}
}

// The dropped tally waits for the push's ack too. Counted at decision time, a
// NACKed push would be counted once there and again as late{dropped} when it is
// retransmitted.
func TestPostFlushDropTallyWaitsForTheAck(t *testing.T) {
	cap := &capture{}
	b, _ := newTestBuffer(t, Config{Config: errorsCfg(), DecisionWait: "1m"}, cap)
	ctx := context.Background()
	b.Flush(ctx)

	dropped0 := counter(obs.TailSampleSpans.WithLabelValues("dropped"))
	lateDrop0 := counter(obs.TailSampleLate.WithLabelValues("dropped"))
	kept0 := counter(obs.TailSampleSpans.WithLabelValues("kept"))
	lateKept0 := counter(obs.TailSampleLate.WithLabelValues("kept"))

	push := payload("checkout",
		spanSpec{trace: 951, span: 1, end: 5, status: ptrace.StatusCodeError},
		spanSpec{trace: 952, span: 2, end: 5})
	cap.fail(errors.New("collector down"))
	if err := b.ExportTraces(ctx, push); err == nil {
		t.Fatal("the keep's failed forward must NACK the push")
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("dropped")) - dropped0; got != 0 {
		t.Fatalf("spans{dropped} counted %v on a NACKed push, want 0: the sender still holds the span and will re-present it", got)
	}

	cap.fail(nil)
	if err := b.ExportTraces(ctx, push); err != nil {
		t.Fatal(err)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("dropped")) - dropped0; got != 0 {
		t.Fatalf("spans{dropped} = %v, want 0 (the retry rides the late path)", got)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("dropped")) - lateDrop0; got != 1 {
		t.Fatalf("late{dropped} = %v, want 1: one dropped span, reported once across the NACK and its retry", got)
	}
	if got := counter(obs.TailSampleLate.WithLabelValues("kept")) - lateKept0; got != 1 {
		t.Fatalf("late{kept} = %v, want 1", got)
	}
	if got := counter(obs.TailSampleSpans.WithLabelValues("kept")) - kept0; got != 0 {
		t.Fatalf("spans{kept} = %v, want 0", got)
	}
}
