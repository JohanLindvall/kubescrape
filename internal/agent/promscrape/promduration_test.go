// SPDX-License-Identifier: MIT

package promscrape

import (
	"log/slog"
	"testing"
	"time"
)

// The CRD admits `[0-9]+`, so a duration can overflow. Wrapped, it would pass the caller's
// `d <= 0` gate as a tiny cadence and every scrape would exceed its deadline. It must warn
// once and fall back like any other invalid value, the compound-sum overflow ("292y52w")
// included.
func TestOverflowDurationWarnsAndFallsBack(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Interval: time.Minute, Timeout: 30 * time.Second, Logger: slog.New(h)})

	tgt := testTarget("http://10.0.0.1:9090/metrics")
	tgt.Source, tgt.Monitor = "servicemonitor", "monitoring/api"
	tgt.ScrapeTimeout = "18446744073710ms"
	if got := s.targetTimeout(tgt, time.Minute); got != 30*time.Second {
		t.Fatalf("timeout = %v, want the default 30s (overflow must fall back, not accept +448µs)", got)
	}

	tgt2 := testTarget("http://10.0.0.2:9090/metrics")
	tgt2.Source, tgt2.Monitor = "servicemonitor", "monitoring/api2"
	tgt2.Interval = "292y52w"
	if got := s.targetInterval(tgt2); got != time.Minute {
		t.Fatalf("interval = %v, want the default (compound-sum overflow must fall back)", got)
	}

	if h.n != 2 {
		t.Errorf("logged %d warnings, want 2 (one per overflowing field)", h.n)
	}
}
