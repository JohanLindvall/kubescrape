// SPDX-License-Identifier: MIT

package tracesample

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// failThenAccept fails the first send and accepts every later one, so a sender's
// re-push of the same payload lands.
type failThenAccept struct {
	sends int
	kept  int
}

func (f *failThenAccept) ExportTraces(_ context.Context, td ptrace.Traces) error {
	f.sends++
	if f.sends == 1 {
		return errors.New("collector unavailable")
	}
	f.kept += td.SpanCount()
	return nil
}

// A payload whose forward failed is re-pushed and the same spans are dropped again,
// so counting before the forward succeeded would report the loss once per retry.
func TestDropsAreCountedOnlyAfterASuccessfulForward(t *testing.T) {
	next := &failThenAccept{}
	s := New(Config{Probability: 0.5}, next)
	td := payload(200, false, 0)

	before := obs.TraceSpansDropped.WithLabelValues("probability").Value()
	if err := s.ExportTraces(context.Background(), td); err == nil {
		t.Fatal("the failing forward must surface to the sender")
	}
	if err := s.ExportTraces(context.Background(), td); err != nil {
		t.Fatalf("the retry: %v", err)
	}
	got := obs.TraceSpansDropped.WithLabelValues("probability").Value()

	want := float64(200 - next.kept)
	if want == 0 {
		t.Fatal("the payload lost nothing to probability; the test proves nothing")
	}
	if got-before != want {
		t.Fatalf("counted %v dropped spans over a failed push and its retry, want %v (the failed pass counted its drops before the forward's outcome was known)", got-before, want)
	}
}

// A payload sampled away entirely is acked without a send, so its drops are final and
// must still be counted.
func TestDropsAreCountedWhenNothingIsLeftToSend(t *testing.T) {
	next := &capExporter{}
	s := New(Config{Probability: 0.5}, next)
	// Threshold 0 keeps nothing, and no span trips a guard rail.
	s.threshold = 0

	before := obs.TraceSpansDropped.WithLabelValues("probability").Value()
	if err := s.ExportTraces(context.Background(), payload(50, false, 0)); err != nil {
		t.Fatal(err)
	}
	if next.spans() != 0 {
		t.Fatalf("%d spans were forwarded by a sampler keeping nothing", next.spans())
	}
	if got := obs.TraceSpansDropped.WithLabelValues("probability").Value() - before; got != 50 {
		t.Fatalf("counted %v dropped spans, want 50", got)
	}
}
