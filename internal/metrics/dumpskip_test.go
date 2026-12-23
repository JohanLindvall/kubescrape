// SPDX-License-Identifier: MIT

package metrics

import (
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/JohanLindvall/haste/xxh3"
)

// Dump serves GET /metrics, so a data point it skips because its label string does
// not parse must be counted and logged: a silent skip would degrade the signal an
// operator diagnoses everything else with.

// corrupt installs a sample whose stored label string cannot be parsed back. The
// Registry's own label sets come from code, so only memory corruption or a
// round-trip bug reaches this state.
func corrupt(s *series, labels string, value float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.link(&expiringSample{sample: sample{value: value, labels: labels}},
		xxh3.Uint128{Hi: 1, Lo: uint64(s.count) + 1})
}

func TestDumpCountsAndNamesAnUnparseableLabelSet(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("kubescrape_test_counter", "help", "reason")
	c.WithLabelValues("ok").Inc()
	corrupt(r.byName["kubescrape_test_counter"], "not-a-label-set", 7)

	before := r.SkippedPoints()
	got := r.Dump()
	if delta := r.SkippedPoints() - before; delta != 1 {
		t.Fatalf("SkippedPoints moved by %d, want 1", delta)
	}
	// One bad label string must not cost the whole series.
	if len(got) != 1 || len(got[0].Points) != 1 {
		t.Fatalf("dump = %+v, want the one parseable point", got)
	}
}

// A histogram takes the same skip on its own branch of dumpSeries.
func TestDumpCountsAnUnparseableHistogramLabelSet(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("kubescrape_test_hist", "help", nil, "reason")
	h.WithLabelValues("ok").Observe(1)
	corrupt(r.byName["kubescrape_test_hist"], "{bad", 1)

	before := r.SkippedPoints()
	if got := r.Dump(); len(got) != 1 || len(got[0].Points) != 1 {
		t.Fatalf("dump = %+v, want the one parseable point", got)
	}
	if delta := r.SkippedPoints() - before; delta != 1 {
		t.Fatalf("SkippedPoints moved by %d, want 1", delta)
	}
}

// The line names the metric so the corruption can be found. It is throttled because
// Dump runs once per scrape and the stored string does not repair itself.
func TestDumpLabelParseWarningNamesTheMetricAndIsThrottled(t *testing.T) {
	log, buf := capture()
	prev := slog.Default()
	slog.SetDefault(log)
	defer slog.SetDefault(prev)

	r := NewRegistry()
	r.Counter("kubescrape_test_plain", "help").Inc()
	corrupt(r.byName["kubescrape_test_plain"], "}{", 3)

	for range 4 {
		r.Dump()
	}
	if got := r.SkippedPoints(); got != 4 {
		t.Fatalf("SkippedPoints = %d, want 4 (every skip counts)", got)
	}
	out := buf.String()
	if n := strings.Count(out, "a self-metric data point was skipped"); n != 1 {
		t.Fatalf("logged %d times, want 1 (throttle window %v)", n, dumpLabelWarnEvery)
	}
	for _, want := range []string{"level=WARN", "metric=kubescrape_test_plain", "labels=}{"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log %q is missing %q", out, want)
		}
	}
}

// A corrupt label string is this process's own memory, so it is safe to log, but
// its length is unbounded, so the line cuts it.
func TestCorruptLabelStringIsTruncatedInTheLog(t *testing.T) {
	long := strings.Repeat("x", 1000)
	if got := truncLabelString(long); len(got) >= len(long) || !strings.HasSuffix(got, "…") {
		t.Fatalf("truncLabelString kept %d bytes of %d", len(got), len(long))
	}
	if got := truncLabelString("{a=\"b\"}"); got != "{a=\"b\"}" {
		t.Fatalf("a short string was altered: %q", got)
	}
}

// Dump must stay non-mutating even on the skip path: the counter is the only state
// it may touch.
func TestDumpSkipDoesNotDisturbTheExportPath(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("kubescrape_test_export", "help")
	c.Inc()
	corrupt(r.byName["kubescrape_test_export"], "oops", 5)
	r.Dump()

	// The good sample keeps its value and is still unsealed for the push path.
	s := r.byName["kubescrape_test_export"]
	s.mu.Lock()
	defer s.mu.Unlock()
	var total float64
	for samp := range s.all() {
		if samp.labels == "oops" {
			continue
		}
		total += samp.value
	}
	if total != 1 {
		t.Fatalf("value after Dump = %v, want 1", total)
	}
}

// The Prometheus bridge in internal/obs can also refuse a point. It reports through
// the SAME counter, because both layers drop a point from one /metrics response.
func TestASkippedPointIsCountedWhereverTheExpositionRefusesIt(t *testing.T) {
	log, buf := capture()
	prev := slog.Default()
	slog.SetDefault(log)
	defer slog.SetDefault(prev)

	r := NewRegistry()
	before := r.SkippedPoints()
	for range 3 {
		r.NoteSkippedPoint("kubescrape_test_bridge", errors.New("label count mismatch"))
	}
	if delta := r.SkippedPoints() - before; delta != 3 {
		t.Fatalf("SkippedPoints moved by %d, want 3 (every skip counts)", delta)
	}
	out := buf.String()
	if n := strings.Count(out, "a self-metric data point was skipped"); n != 1 {
		t.Fatalf("logged %d times, want 1 (throttle window %v)", n, dumpLabelWarnEvery)
	}
	for _, want := range []string{"level=WARN", "metric=kubescrape_test_bridge", "label count mismatch"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log %q is missing %q", out, want)
		}
	}
}
