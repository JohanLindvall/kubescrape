// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// feeder replays by cursor like fakeOpener, but shows entries only once released, so a
// test can get a cursor committed before the collector starts failing. Without a
// committed cursor the reader cannot reopen.
type feeder struct {
	mu       sync.Mutex
	all      []rawEntry
	released int
	opens    int
	// opened is when the first open landed: the phase reference for the flush ticker,
	// which stream creates right after.
	opened time.Time
}

func (f *feeder) release(n int) {
	f.mu.Lock()
	f.released = min(f.released+n, len(f.all))
	f.mu.Unlock()
}

func (f *feeder) openCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens
}

func (f *feeder) openedAt() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opened
}

// open positions a fresh source just after from.cursor, as SeekCursor does.
func (f *feeder) open(_ Config, from position) (source, position, error) {
	f.mu.Lock()
	f.opens++
	if f.opens == 1 {
		f.opened = time.Now()
	}
	pos := 0
	for pos < len(f.all) && f.all[pos].cursor <= from.cursor {
		pos++
	}
	f.mu.Unlock()
	return &feedSource{f: f, pos: pos}, from, nil
}

type feedSource struct {
	f   *feeder
	pos int
}

func (s *feedSource) next(ctx context.Context) (rawEntry, bool, error) {
	for {
		s.f.mu.Lock()
		if s.pos < s.f.released {
			e := s.f.all[s.pos]
			s.pos++
			s.f.mu.Unlock()
			return e, true, nil
		}
		s.f.mu.Unlock()
		select {
		case <-ctx.Done():
			return rawEntry{}, false, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func (s *feedSource) close() error { return nil }

// Re-reading a batch re-runs the per-record chain. Delivery is at-least-once, but
// observation is once per delivery: these series are cumulative, and nothing downstream
// can undo a double count.
func TestJournaldObservesOncePerDeliveryAcrossACollectorOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
			Name: "journal_lines_total", Type: metrics.CounterType, Value: "1",
		}})
		if err != nil {
			t.Fatal(err)
		}
		rules, err := logline.NewLineFilter([]logline.LineRule{
			{Action: "drop", MatchRegexp: []string{"__line__=noise"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		fd := &feeder{all: []rawEntry{
			mkEntry("c01", "kubelet.service", "first", "6"),
			mkEntry("c02", "kubelet.service", "two", "6"),
			mkEntry("c03", "kubelet.service", "noise three", "6"),
			mkEntry("c04", "kubelet.service", "four", "6"),
			mkEntry("c05", "kubelet.service", "five", "6"),
			mkEntry("c06", "kubelet.service", "six", "6"),
		}}
		pos, err := positions.Open(filepath.Join(t.TempDir(), "positions.json"))
		if err != nil {
			t.Fatal(err)
		}
		exp := &captureExporter{}
		r := New(Config{
			Exporter: exp, FlushInterval: 20 * time.Millisecond, RestartBackoff: 5 * time.Millisecond,
			Chain: logchain.Config{LogMetrics: set, Rules: rules}, Positions: pos,
		})
		r.open = fd.open
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); r.Run(ctx) }()
		t.Cleanup(func() { cancel(); <-done })

		// Land one entry first, so the reader has a committed cursor to re-read from.
		fd.release(1)
		testsupport.WaitFor(t, "the first entry exported", func() bool { return len(exp.records()) == 1 })
		// Read through the positions store, whose accessor is locked: r.pos.cursor
		// belongs to the Run goroutine.
		testsupport.WaitFor(t, "the cursor committed", func() bool { return pos.JournalCursor() != "" })
		dropped := obs.LogRulesDropped.Value()
		failures := obs.JournalExportFailures.Value()
		rewinds := obs.LogExportFailures.Value()

		// The collector goes away for eight attempts.
		exp.mu.Lock()
		exp.failures = 8
		exp.mu.Unlock()
		fd.release(5)
		testsupport.WaitFor(t, "the batch delivered once the collector returns",
			func() bool { return len(exp.records()) == 5 })
		time.Sleep(60 * time.Millisecond) // nothing further may arrive

		mexp := &metricCapture{}
		if err := set.Export(context.Background(), mexp, 0); err != nil {
			t.Fatal(err)
		}
		// The rules drop "noise three", but metrics see every entry.
		if got := mexp.sum("journal_lines_total"); got != 6 {
			t.Errorf("journal_lines_total = %v after an outage spanning 8 failed attempts, want 6 — "+
				"one observation per entry per DELIVERY, not per export attempt", got)
		}
		if got := obs.LogRulesDropped.Value() - dropped; got != 1 {
			t.Errorf("kubescrape_log_rules_dropped_total delta = %v, want 1: "+
				"the one dropped entry was re-counted on every retry", got)
		}
		if got := obs.JournalExportFailures.Value() - failures; got != 8 {
			t.Errorf("kubescrape_journal_export_failures_total delta = %v, want 8 "+
				"(one per failed attempt)", got)
		}
		// kubescrape_log_export_failures_total counts the tailer's rewound files, and
		// this reader has none.
		if got := obs.LogExportFailures.Value() - rewinds; got != 0 {
			t.Errorf("kubescrape_log_export_failures_total delta = %v, want 0: "+
				"journald must not bump the tailer's files-rewound counter", got)
		}
		// A failed export must not restart the source, which would re-read the batch.
		if fd.openCount() != 1 {
			t.Errorf("journal source opened %d times, want 1: an export failure must "+
				"retry in place, not restart the reader", fd.openCount())
		}
		if got := exp.records(); len(got) != 5 || got[1] != "two" {
			t.Errorf("delivered %v, want the first entry plus the four kept ones of the outage batch", got)
		}
	})
}

// A failed export retries in place, so nothing reaches a reopen with a batch buffered.
// The clear still matters: a payload that outlived its batch would be exported in place
// of the new one, whose cursor is then committed past unexported entries.
func TestReopenDiscardsAPayloadThatOutlivedItsBatch(t *testing.T) {
	exp := &captureExporter{}
	r := New(Config{Exporter: exp, FlushInterval: time.Hour, RestartBackoff: time.Millisecond})
	r.pos = position{cursor: "c00"}
	// A batch and its rendering, as an interrupted stream would leave them.
	r.ingest(mkEntry("c01", "a.service", "stale", "6"), "stale", 0)
	stale := r.pending.Render(r.convert)
	if stale.LogRecordCount() != 1 {
		t.Fatalf("precondition: the retained payload must hold the stale entry, got %d",
			stale.LogRecordCount())
	}

	r.open = fakeOpener([]rawEntry{
		mkEntry("c01", "a.service", "stale", "6"),
		mkEntry("c02", "a.service", "fresh", "6"),
	}, true)
	_ = r.stream(context.Background())

	// The reopen re-reads from the committed cursor, so both entries must be
	// exported.
	if got := exp.records(); len(got) != 2 || got[0] != "stale" || got[1] != "fresh" {
		t.Fatalf("exported %v, want [stale fresh]: the payload of the discarded batch "+
			"must go with it, or the re-read entries are committed past unexported", got)
	}
	if r.pos.cursor != "c02" {
		t.Fatalf("cursor = %q, want c02", r.pos.cursor)
	}
}

// stampExporter records when each batch was accepted, and can hold the flush for a fixed
// duration, which the cadence test depends on.
type stampExporter struct {
	mu    sync.Mutex
	delay time.Duration
	when  []time.Time
}

func (e *stampExporter) ExportLogs(_ context.Context, _ plog.Logs) error {
	e.mu.Lock()
	e.when = append(e.when, time.Now())
	d := e.delay
	e.mu.Unlock()
	// Outside the lock: stamps() must stay readable while a flush is in flight.
	time.Sleep(d)
	return nil
}

func (e *stampExporter) stamps() []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]time.Time(nil), e.when...)
}

// The flush ticker measures its interval from the last flush, whatever triggered it. A
// batch-size flush lands half an interval into the ticker's cycle, and the next flush is
// timed from it:
//
//	reset after every flush (correct)       -> 1.00x
//	free-running ticker                     -> 0.50x
//	free-running ticker, early tick skipped -> 1.50x
//
// The window of 1.00x +/- 0.25x rejects both defects.
func TestFlushTickerRestartsFromTheLastFlush(t *testing.T) {
	const interval = 400 * time.Millisecond
	fd := &feeder{all: []rawEntry{
		mkEntry("c01", "kubelet.service", "one", "6"),
		mkEntry("c02", "kubelet.service", "two", "6"),
		mkEntry("c03", "kubelet.service", "three", "6"),
	}}
	exp := &stampExporter{}
	r := New(Config{
		Exporter: exp, FlushInterval: interval, RestartBackoff: 5 * time.Millisecond,
		// Two entries flush; the third then waits for the ticker alone.
		BatchSize: 2, MaxBatchBytes: 1 << 30,
	})
	r.open = fd.open
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	// Releasing at half a period puts the two wrong answers on opposite sides of the
	// right one.
	testsupport.WaitFor(t, "the journal source opened", func() bool { return fd.openCount() == 1 })
	time.Sleep(time.Until(fd.openedAt().Add(interval / 2)))
	// The second entry triggers the batch flush and the third lands in the batch
	// behind it.
	fd.release(3)

	testsupport.WaitFor(t, "the batch-size flush and the ticker flush behind it",
		func() bool { return len(exp.stamps()) >= 2 })
	stamps := exp.stamps()
	gap := stamps[1].Sub(stamps[0])
	if gap < interval*3/4 || gap > interval*5/4 {
		t.Fatalf("the ticker flush landed %v after the batch flush, want %v +/- 25%%: "+
			"below that the ticker is free-running from the stream's start (the reset "+
			"is gone), above it the tick meant for these entries was skipped by a "+
			"lastFlush guard and they waited for the one after",
			gap.Round(time.Millisecond), interval)
	}
	t.Logf("batch flush -> ticker flush: %v (%.2fx the %v interval)",
		gap.Round(time.Millisecond), float64(gap)/float64(interval), interval)
}

// -journald-flush-interval is an upper bound on how long an entry waits. A guard on the
// time since the last flush completed would skip the tick the entries wait for, and
// deliver at up to twice the interval.
//
// The export delay is essential: such a guard skips a tick only when the previous flush
// took longer than the tick's wakeup latency, so an instant exporter would make the
// failure a coin flip. With it the two cadences separate:
//
//	correct:      interval + export = 260ms per flush
//	skipped tick: two intervals     = 400ms per flush
//
// The threshold is the midpoint, applied to the mean so that one scheduling hiccup
// cannot fail it.
func TestJournaldFlushCadenceHonoursTheInterval(t *testing.T) {
	const (
		interval  = 200 * time.Millisecond
		exportFor = 60 * time.Millisecond
		flushes   = 8
		// The midpoint of interval+exportFor and 2*interval.
		budget = interval + exportFor + (interval-exportFor)/2
	)
	all := make([]rawEntry, 0, 256)
	for i := range 256 {
		all = append(all, mkEntry(cursorAt(i), "kubelet.service", "line", "6"))
	}
	fd := &feeder{all: all}
	exp := &stampExporter{delay: exportFor}
	r := New(Config{
		Exporter: exp, FlushInterval: interval, RestartBackoff: 5 * time.Millisecond,
		BatchSize: 1 << 20, MaxBatchBytes: 1 << 30, // only the ticker may flush
	})
	r.open = fd.open
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		tk := time.NewTicker(interval / 5)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				fd.release(1)
			}
		}
	}()

	testsupport.WaitFor(t, "eight flushes", func() bool { return len(exp.stamps()) >= flushes })
	stamps := exp.stamps()[:flushes]

	// From the first stamp: the delay before the first flush is not a gap.
	span := stamps[flushes-1].Sub(stamps[0])
	mean := span / (flushes - 1)
	if mean > budget {
		t.Fatalf("%d flushes averaged %v apart (%v total), want <= %v: FlushInterval "+
			"promises an upper bound, and skipping the tick these entries were waiting "+
			"for costs a whole extra interval each time (gaps: %v)",
			flushes, mean.Round(time.Millisecond), span.Round(time.Millisecond),
			time.Duration(budget), gapsFrom(stamps[0], stamps[1:]))
	}
	t.Logf("%d flushes averaged %v apart (%.2fx the %v interval, each export held %v)",
		flushes, mean.Round(time.Millisecond), float64(mean)/float64(interval), interval, exportFor)
}

// backoff.Sleep returns early when ctx is done. The reader must not then spend another
// export attempt, which would count a failure on every rolling update.
func TestShutdownDoesNotSpendAnotherExportAttempt(t *testing.T) {
	fd := &feeder{all: []rawEntry{mkEntry("c01", "kubelet.service", "one", "6")}}
	exp := &captureExporter{failures: 1 << 30} // the collector is down for good
	r := New(Config{
		Exporter: exp, FlushInterval: 10 * time.Millisecond,
		// Long enough that the cancel below lands inside the backoff wait.
		RestartBackoff: 2 * time.Second,
	})
	r.open = fd.open
	before := obs.JournalExportFailures.Value()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()

	fd.release(1)
	testsupport.WaitFor(t, "the first export attempt", func() bool { return exp.attempts() >= 1 })
	cancel()
	<-done

	// One attempt from the stream, cancelled in its backoff, and one from Run's final
	// flush on its own context.
	if got := exp.attempts(); got != 2 {
		t.Errorf("%d export attempts across the shutdown, want 2 (the streaming one "+
			"and the final flush): a cancelled context must end the retry loop, not "+
			"buy it another attempt", got)
	}
	if got := obs.JournalExportFailures.Value() - before; got != 2 {
		t.Errorf("kubescrape_journal_export_failures_total delta = %v, want 2: only "+
			"attempts the collector actually refused may count", got)
	}
}

func cursorAt(i int) string { return string(rune('a'+i/26)) + string(rune('a'+i%26)) }

func gapsFrom(start time.Time, stamps []time.Time) []time.Duration {
	out := make([]time.Duration, 0, len(stamps))
	prev := start
	for _, ts := range stamps {
		out = append(out, ts.Sub(prev).Round(time.Millisecond))
		prev = ts
	}
	return out
}
