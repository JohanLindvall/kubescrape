// SPDX-License-Identifier: MIT

package tracesample

import (
	"context"
	"testing"
	"time"
)

// A cap below 1 must throttle, not drop everything: admission needs a whole token,
// so the burst must be at least one.
func TestFractionalRateCapStillForwards(t *testing.T) {
	next := &capExporter{}
	s := New(Config{MaxSpansPerSecond: 0.5}, next)
	now := time.Unix(0, 0)
	s.now = func() time.Time { return now }

	// The initial burst is one whole token, so exactly one span passes.
	if err := s.ExportTraces(context.Background(), payload(10, false, 0)); err != nil {
		t.Fatal(err)
	}
	first := next.spans()

	now = now.Add(2 * time.Second)
	if err := s.ExportTraces(context.Background(), payload(10, false, 0)); err != nil {
		t.Fatal(err)
	}
	total := next.spans()

	if total == 0 {
		t.Fatalf("no spans forwarded at 0.5 spans/s: a fractional rate drops 100%% forever")
	}
	if total <= first {
		t.Fatalf("no refill at 0.5 spans/s: %d spans after 2s, %d before", total, first)
	}
	if total > 4 {
		t.Fatalf("forwarded %d spans, far above the 0.5/s cap", total)
	}
}
