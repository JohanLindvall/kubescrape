// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A monitor endpoint's own `interval` must be honoured, not collapsed onto the global
// -scrape-interval.
func TestPerTargetIntervalRespected(t *testing.T) {
	srv := serveBody(t, "m 1\n")
	exp := &captureExporter{}

	slow := testTarget(srv.URL)
	slow.Interval = "1h" // must be scraped once, then skipped

	s := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: staticTargets{slow}, Exporter: exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())
	s.cycle(context.Background())
	if got := exp.points(); got != 1 {
		t.Fatalf("points = %d, want 1: a target with interval=1h must not be re-scraped in the next cycle", got)
	}

	// A target with NO interval follows the AGENT's. Run ticks at the finest requested
	// cadence, so leaving it unscheduled would let one 10s monitor re-clock the whole node.
	exp2 := &captureExporter{}
	s2 := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: staticTargets{testTarget(srv.URL)}, Exporter: exp2, StartTime: time.Now(),
	})
	s2.cycle(context.Background())
	s2.cycle(context.Background())
	if got := exp2.points(); got != 1 {
		t.Fatalf("points = %d, want 1: a target with no interval follows -scrape-interval, not the tick rate", got)
	}
}

// An unparseable interval falls back to the default: a typo in an optional field must not
// lose the target's metrics.
func TestInvalidIntervalFallsBack(t *testing.T) {
	srv := serveBody(t, "m 1\n")
	exp := &captureExporter{}
	tgt := testTarget(srv.URL)
	tgt.Interval = "10 pancakes"

	s := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: staticTargets{tgt}, Exporter: exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())
	if got := exp.points(); got != 1 {
		t.Fatalf("points = %d, want 1: an invalid interval must not drop the target", got)
	}
}

// A per-target scrapeTimeout is clamped to the target's own interval: a scrape
// outliving its period would overlap the next one.
func TestTimeoutClampedToInterval(t *testing.T) {
	s := New(Config{Node: "n1", Interval: time.Minute, Timeout: 30 * time.Second})
	tgt := testTarget("http://x/metrics")
	tgt.ScrapeTimeout = "45s"
	if got := s.targetTimeout(tgt, 10*time.Second); got != 10*time.Second {
		t.Fatalf("timeout = %v, want it clamped to the 10s interval", got)
	}
	if got := s.targetTimeout(tgt, time.Minute); got != 45*time.Second {
		t.Fatalf("timeout = %v, want the target's own 45s", got)
	}
}

// The KUBELET scrapes get the same clamp as every target: cycle() waits for every scrape it
// started, so an unclamped timeout lets a hung kubelet stretch the node's cadence.
func TestKubeletTimeoutClampedToInterval(t *testing.T) {
	s := New(Config{Node: "n1", Interval: 30 * time.Second, Timeout: time.Minute})
	if got := s.kubeletTimeout(); got != 30*time.Second {
		t.Fatalf("kubeletTimeout = %v, want it clamped to the 30s interval", got)
	}
	s = New(Config{Node: "n1", Interval: time.Minute, Timeout: 10 * time.Second})
	if got := s.kubeletTimeout(); got != 10*time.Second {
		t.Fatalf("kubeletTimeout = %v, want the shorter 10s timeout", got)
	}
	// A non-positive interval means the loop will not run, not "clamp to nothing".
	s = New(Config{Node: "n1", Timeout: 10 * time.Second})
	if got := s.kubeletTimeout(); got != 10*time.Second {
		t.Fatalf("kubeletTimeout = %v with no interval, want the 10s timeout", got)
	}
}

// countingHandler is a slog handler that tallies records.
type countingHandler struct{ n int }

func (h *countingHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (h *countingHandler) Handle(context.Context, slog.Record) error { h.n++; return nil }
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h *countingHandler) WithGroup(string) slog.Handler             { return h }

// The per-target warning dedupe must key on the CONFIGURATION, not the URL: the URL carries
// the pod IP, so every pod restart would re-fire the warning and leak a map entry.
func TestWarnOnceSurvivesPodRestarts(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Interval: time.Minute, Timeout: 5 * time.Second, Logger: slog.New(h)})

	// One monitor endpoint across 500 pod incarnations: new pod IP and name each time, same
	// broken CR field.
	for i := range 500 {
		tgt := testTarget(fmt.Sprintf("http://10.4.%d.%d:9090/metrics", i/256, i%256))
		tgt.Pod.Name = fmt.Sprintf("dep1-7f9c4b6d5-%05x", i)
		tgt.Pod.UID = fmt.Sprintf("uid-%d", i)
		tgt.Source, tgt.Monitor = "servicemonitor", "monitoring/api"
		tgt.Interval = "10 pancakes"
		if got := s.targetInterval(tgt); got != time.Minute {
			t.Fatalf("targetInterval = %v, want the default", got)
		}
	}
	if h.n != 1 {
		t.Errorf("logged %d warnings across 500 pod incarnations of one monitor, want 1", h.n)
	}
	if s.warned.Len() != 1 {
		t.Errorf("dedupe table holds %d keys, want 1: it grows per pod incarnation", s.warned.Len())
	}

	// Another monitor is a different problem and still gets through.
	other := testTarget("http://10.9.9.9:9090/metrics")
	other.Source, other.Monitor, other.Interval = "servicemonitor", "monitoring/other", "10 pancakes"
	s.targetInterval(other)
	if h.n != 2 {
		t.Errorf("logged %d warnings, want 2: a different monitor is a different problem", h.n)
	}
	// A DIFFERENT bad value on the same field is not a new key: the value is free-form and
	// this table never expires (see warnkeys_test.go). The line carries the value.
	same := testTarget("http://10.9.9.9:9090/metrics")
	same.Source, same.Monitor, same.Interval = "servicemonitor", "monitoring/api", "12 waffles"
	s.targetInterval(same)
	if h.n != 2 {
		t.Errorf("logged %d warnings, want 2: a second typo on one monitor field must not mint a permanent key", h.n)
	}
}

// A pod-annotation target keys on its WORKLOAD, so a Deployment rollout (new
// ReplicaSet, new pod names, new IPs) is still one warning.
func TestWarnTargetIsStableAcrossRollouts(t *testing.T) {
	a := testTarget("http://10.4.0.1:9090/metrics")
	a.Source, a.Service = "pod", nil
	a.Pod.Name, a.Pod.Owners = "web-6f7b9c-aaaaa", []kubemeta.Owner{
		{Kind: "ReplicaSet", Name: "web-6f7b9c"}, {Kind: "Deployment", Name: "web"},
	}
	b := testTarget("http://10.4.7.9:9090/metrics")
	b.Source, b.Service = "pod", nil
	b.Pod.Name, b.Pod.Owners = "web-11ee22-zzzzz", []kubemeta.Owner{
		{Kind: "ReplicaSet", Name: "web-11ee22"}, {Kind: "Deployment", Name: "web"},
	}
	if warnTarget(a) != warnTarget(b) {
		t.Errorf("warnTarget differs across a rollout: %q vs %q", warnTarget(a), warnTarget(b))
	}
	// A different workload in the same namespace must NOT collide.
	c := b
	c.Pod.Owners = []kubemeta.Owner{{Kind: "Deployment", Name: "api"}}
	if warnTarget(c) == warnTarget(b) {
		t.Errorf("warnTarget collides across workloads: %q", warnTarget(c))
	}
}

// The dedupe table is bounded, so a pathological generator cannot turn a
// diagnostic into an unbounded leak.
func TestWarnOnceTableIsBounded(t *testing.T) {
	s := New(Config{Interval: time.Minute, Logger: slog.New(&countingHandler{})})
	for i := range maxWarnKeys * 3 {
		s.warnOnce(fmt.Sprintf("k%d", i), "msg")
	}
	if s.warned.Len() > maxWarnKeys {
		t.Errorf("dedupe table holds %d keys, want <= %d", s.warned.Len(), maxWarnKeys)
	}
	if s.warned.Len() == 0 {
		t.Error("dedupe table emptied itself: every warning would re-fire every cycle")
	}
}

// Reaching the cap suppresses, and says so once. Clearing the table instead would re-warn
// every key on every cycle once there are cap+1 of them.
func TestWarnOnceDoesNotStormAtTheCap(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Interval: time.Minute, Logger: slog.New(h)})

	// Replay the same over-cap key set over several "cycles".
	for range 4 {
		for i := range maxWarnKeys + 1 {
			s.warnOnce(fmt.Sprintf("k%d", i), "msg")
		}
	}
	// At most the cap's worth of warnings plus the one saturation notice.
	if h.n > maxWarnKeys+1 {
		t.Errorf("logged %d warnings for %d distinct keys over 4 cycles; the table is re-warning every cycle", h.n, maxWarnKeys+1)
	}
}

// mutableTargets is a TargetSource whose list the test rewrites between
// cycles, standing in for a monitor edit or deletion.
type mutableTargets struct {
	mu   sync.Mutex
	list []kubemeta.ScrapeTarget
}

func (m *mutableTargets) NodeTargets(context.Context, string) ([]kubemeta.ScrapeTarget, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.list, nil
}

func (m *mutableTargets) set(list ...kubemeta.ScrapeTarget) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.list = list
}

// A SHORTENED interval must take effect at the new cadence. The schedule key is stable
// across the edit, so without the clamp the endpoint goes unscraped until the due time the
// OLD interval scheduled.
func TestShortenedIntervalPullsInTheDueTime(t *testing.T) {
	srv := serveBody(t, "m 1\n")
	exp := &captureExporter{}
	slow := testTarget(srv.URL)
	slow.Interval = "2h"
	src := &mutableTargets{list: []kubemeta.ScrapeTarget{slow}}

	s := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: src, Exporter: exp, StartTime: time.Now(),
	})
	s.cycle(context.Background()) // scraped once, next due in 2h

	fast := slow
	fast.Interval = "30s"
	src.set(fast)
	s.cycle(context.Background())

	when, ok := s.dueAt(scheduleKey(fast))
	if !ok {
		t.Fatal("the target lost its schedule slot across the edit")
	}
	if d := time.Until(when); d > 31*time.Second {
		t.Fatalf("next scrape in %v, want at most the new 30s interval", d)
	}
	if got := exp.points(); got != 1 {
		t.Fatalf("points = %d, want 1: the clamp reschedules, it does not scrape early", got)
	}
}

// Two targets can share a URL: the metadata service dedupes per POD, so two hostNetwork
// pods with the same port collide. Keying the schedule on the URL alone would let one
// inherit the other's cadence.
func TestSameURLTargetsScheduleIndependently(t *testing.T) {
	srv := serveBody(t, "m 1\n")
	exp := &captureExporter{}

	fast := testTarget(srv.URL)
	fast.Pod.Name, fast.Pod.UID = "pod-a", "uid-a"
	// targetTimeout clamps the WHOLE scrape to the target's interval, so a very short one
	// would fail its scrape on a loaded machine. The second cycle is made due by seeding
	// the schedule below.
	fast.Interval = "1s"
	slow := testTarget(srv.URL)
	slow.Pod.Name, slow.Pod.UID = "pod-b", "uid-b"
	slow.Source, slow.Monitor, slow.Interval = "servicemonitor", "monitoring/b", "2h"

	s := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: staticTargets{fast, slow}, Exporter: exp, StartTime: time.Now(),
	})
	s.cycle(context.Background())
	if got := exp.points(); got != 2 {
		t.Fatalf("points = %d, want 2: both same-URL targets are scraped", got)
	}
	if scheduleKey(fast) == scheduleKey(slow) {
		t.Fatal("two targets of different pods share one schedule key")
	}

	// Only the fast target is due again.
	s.dueMu.Lock()
	s.due[scheduleKey(fast)] = time.Now().Add(-time.Millisecond)
	s.dueMu.Unlock()
	s.cycle(context.Background())
	if got := exp.points(); got != 3 {
		t.Fatalf("points = %d, want 3: the 1s target must not inherit the 2h one's schedule", got)
	}
	when, ok := s.dueAt(scheduleKey(slow))
	if !ok {
		t.Fatal("the 2h target lost its schedule slot")
	}
	if d := time.Until(when); d < time.Hour {
		t.Fatalf("the 2h target is next due in %v: it was re-clocked onto the fast one", d)
	}
}

// A non-positive Timeout is not "no timeout": targetTimeout takes the MINIMUM of it and the
// intervals, so it must be defaulted or every scrape starts with an expired context.
func TestNonPositiveTimeoutIsDefaulted(t *testing.T) {
	for _, tmo := range []time.Duration{0, -5 * time.Second} {
		srv := serveBody(t, "m 1\n")
		exp := &captureExporter{}
		s := New(Config{
			Node: "n1", Interval: time.Minute, Timeout: tmo,
			Targets: staticTargets{testTarget(srv.URL)}, Exporter: exp, StartTime: time.Now(),
		})
		if s.cfg.Timeout != defaultScrapeTimeout {
			t.Fatalf("Timeout %v was not defaulted: %v", tmo, s.cfg.Timeout)
		}
		if got := s.targetTimeout(testTarget(srv.URL), time.Minute); got <= 0 {
			t.Fatalf("effective timeout = %v for a configured %v", got, tmo)
		}
		s.cycle(context.Background())
		if got := exp.points(); got != 1 {
			t.Fatalf("points = %d with Timeout %v, want 1", got, tmo)
		}
	}
}

// dueNow's rules: a shortened interval pulls the due time in, the next due time advances
// from the due time and not from now, and an early tick is absorbed by the slack. The clock
// is explicit so each is asserted exactly.
func TestDueNowAbsorbsAnEarlyTickAndAdvancesFromTheDueTime(t *testing.T) {
	const key = "k"
	iv := time.Hour
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		seeded    time.Time // zero = never scheduled
		wantDue   bool
		wantNext  time.Time
		violation string
	}{
		{
			name: "early tick inside the slack", seeded: now.Add(iv / 20),
			wantDue: true, wantNext: now.Add(iv/20 + iv),
			violation: "a tick landing inside the iv/10 slack must scrape, and advance from the DUE time — folding the slack in drifted long-interval targets ~10% faster, permanently",
		},
		{
			name: "late tick", seeded: now.Add(-iv / 3),
			wantDue: true, wantNext: now.Add(-iv/3 + iv),
			violation: "a late tick must advance from the due time, not from now, or the target's phase drifts every round",
		},
		{
			name: "fell far behind", seeded: now.Add(-3 * iv),
			wantDue: true, wantNext: now.Add(iv),
			violation: "a due time a whole interval in the past must resynchronise to now+iv, not schedule a burst of catch-up scrapes",
		},
		{
			name: "not due", seeded: now.Add(iv / 2),
			wantDue: false, wantNext: now.Add(iv / 2),
			violation: "a due time outside the slack must be carried unchanged",
		},
		{
			name: "shortened interval", seeded: now.Add(2 * iv),
			wantDue: false, wantNext: now.Add(iv),
			violation: "a stored due time beyond now+iv must be pulled in to the current interval",
		},
		{
			name: "never scheduled", wantDue: true, wantNext: now.Add(iv),
			violation: "an unscheduled key is due now and next due one interval later",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New(Config{Node: "n1", Interval: time.Minute, Timeout: time.Second})
			if !tc.seeded.IsZero() {
				s.setSchedule(map[string]time.Time{key: tc.seeded}, nil)
			}
			due := map[string]time.Time{}
			if got := s.dueNow(due, now, now, key, iv); got != tc.wantDue {
				t.Fatalf("due = %v, want %v: %s", got, tc.wantDue, tc.violation)
			}
			if got := due[key]; !got.Equal(tc.wantNext) {
				t.Fatalf("next due at %v, want %v (seeded %v, now %v): %s", got, tc.wantNext, tc.seeded, now, tc.violation)
			}
		})
	}

	// cycle() schedules through it: a 1h target whose slot is 3m out (inside the 6m slack)
	// is scraped now and next due one interval after its SEEDED time.
	srv := serveBody(t, "m 1\n")
	exp := &captureExporter{}
	tgt := testTarget(srv.URL)
	tgt.Interval = "1h"
	s := New(Config{
		Node: "n1", Interval: time.Minute, Timeout: 5 * time.Second,
		Targets: staticTargets{tgt}, Exporter: exp, StartTime: time.Now(),
	})
	seeded := time.Now().Add(3 * time.Minute)
	s.setSchedule(map[string]time.Time{scheduleKey(tgt): seeded}, nil)
	s.cycle(context.Background())
	if got := exp.points(); got != 1 {
		t.Fatalf("points = %d, want 1: a tick inside the slack must scrape", got)
	}
	if when, _ := s.dueAt(scheduleKey(tgt)); !when.Equal(seeded.Add(time.Hour)) {
		t.Fatalf("next due at %v, want exactly %v: cycle must advance from the due time", when, seeded.Add(time.Hour))
	}
}
