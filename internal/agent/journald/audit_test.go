// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// Without a positions store every start opens at the journal tail: earlier entries are
// history and never exported.
func TestAuditNilPositionsStartsAtTail(t *testing.T) {
	j := &tailJournal{entries: []rawEntry{
		mkEntry("h0", "a.service", "history-0", "6"),
		mkEntry("h1", "a.service", "history-1", "6"),
	}}
	exp := &captureExporter{}
	r := New(Config{Exporter: exp, FlushInterval: 10 * time.Millisecond, RestartBackoff: 5 * time.Millisecond})
	r.open = j.open
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	defer func() { cancel(); <-done }()

	testsupport.WaitFor(t, "journal opened at tail", func() bool { return j.opened() > 0 })
	j.append(mkEntry("n0", "a.service", "new-0", "6"))
	testsupport.WaitFor(t, "the post-open entry", func() bool { return len(exp.records()) == 1 })

	got := exp.records()
	if len(got) != 1 || got[0] != "new-0" {
		t.Fatalf("records = %v; nil positions must start at tail (no history)", got)
	}
}

func TestAuditTruncationIsCountedAndMarked(t *testing.T) {
	before := obs.JournalTruncated.Value()
	big := strings.Repeat("A", 5000)
	entries := []rawEntry{mkEntry("c00", "a.service", big, "6")}
	exp, _ := startReader(t, Config{MaxEntryBytes: 100}, entries, false, 0)
	testsupport.WaitFor(t, "one record", func() bool { return len(exp.records()) == 1 })

	exp.mu.Lock()
	defer exp.mu.Unlock()
	lr := exp.batches[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	if got := len(lr.Body().Str()); got != 100 {
		t.Fatalf("body len = %d, want 100 (truncated)", got)
	}
	if v, ok := lr.Attributes().Get("log.truncated"); !ok || !v.Bool() {
		t.Errorf("log.truncated missing: %v", lr.Attributes().AsRaw())
	}
	if v, ok := lr.Attributes().Get("log.original_length"); !ok || v.Int() != 5000 {
		t.Errorf("log.original_length = %v, want 5000", v)
	}
	if got := obs.JournalTruncated.Value(); got != before+1 {
		t.Errorf("JournalTruncated delta = %v, want 1", got-before)
	}
}

// MaxBatchBytes bounds the summed message bodies only; attributes, the resource and
// framing are not counted. The hard bound on a payload is the exporter's MaxSendBytes.
//
// The bodies are small and SYSLOG_IDENTIFIER is long, so the uncounted part dominates
// and charging it to the cap would fail the test. Enrichment output would not do as the
// long part: a parsing dependency can start emitting fewer attributes.
func TestAuditByteCapCountsBodiesOnly(t *testing.T) {
	const capBytes = 2000
	line := `{"@l":"Error","@mt":"boom","pad":"` + strings.Repeat("p", 60) + `"}`
	ident := strings.Repeat("i", 900) // a record attribute; charged to nothing
	var entries []rawEntry
	for i := range 40 {
		e := mkEntry(mkCursor(i), "a.service", line, "6")
		e.ident = ident
		entries = append(entries, e)
	}
	// Not startReader: its 20ms flush interval could split a batch before the byte
	// cap does.
	exp := &captureExporter{}
	r := New(Config{Exporter: exp, Chain: logchain.Config{Enrich: true}, MaxBatchBytes: capBytes, BatchSize: 1000,
		FlushInterval: 200 * time.Millisecond, RestartBackoff: 10 * time.Millisecond})
	r.open = fakeOpener(entries, false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	testsupport.WaitFor(t, "all 40 records", func() bool { return len(exp.records()) == 40 })

	exp.mu.Lock()
	defer exp.mu.Unlock()
	worst := 0
	for _, ld := range exp.batches {
		b, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		if len(b) > worst {
			worst = len(b)
		}
	}
	t.Logf("largest marshaled batch = %d bytes vs MaxBatchBytes=%d (bodies-only cap)", worst, capBytes)
	// One entry always exports alone however big it is, so a bare `> capBytes`
	// would hold for any accounting.
	if worst <= 2*capBytes {
		t.Errorf("largest marshaled batch = %d bytes against a %d-byte cap: every record carries a "+
			"900-byte identifier the cap does not count, so the payload should run several times past it — "+
			"the accounting has widened (update this test and Config.MaxBatchBytes' doc) or the batching changed",
			worst, capBytes)
	}
}

func mkCursor(i int) string { return "c" + string(rune('a'+i)) }

// erroringSource yields a fixed list, then returns err, or blocks like a live follower
// when it is nil.
type erroringSource struct {
	mu      sync.Mutex
	entries []rawEntry
	err     error
}

func (s *erroringSource) next(ctx context.Context) (rawEntry, bool, error) {
	s.mu.Lock()
	if len(s.entries) > 0 {
		e := s.entries[0]
		s.entries = s.entries[1:]
		s.mu.Unlock()
		return e, true, nil
	}
	s.mu.Unlock()
	if s.err != nil {
		return rawEntry{}, false, s.err
	}
	<-ctx.Done()
	return rawEntry{}, false, ctx.Err()
}

func (s *erroringSource) close() error { return nil }

// drainedSource replays a fixed list and then blocks like a live follower. It closes
// drained on the first next() call that finds nothing left: the reader asks again only
// once its previous unbuffered send completed, so the Run loop has every entry by then.
// Signalling on handing out the last entry would fire before that send.
type drainedSource struct {
	mu      sync.Mutex
	entries []rawEntry
	once    sync.Once
	drained chan struct{}
}

func (s *drainedSource) next(ctx context.Context) (rawEntry, bool, error) {
	s.mu.Lock()
	if len(s.entries) > 0 {
		e := s.entries[0]
		s.entries = s.entries[1:]
		s.mu.Unlock()
		return e, true, nil
	}
	s.mu.Unlock()
	s.once.Do(func() { close(s.drained) })
	<-ctx.Done()
	return rawEntry{}, false, ctx.Err()
}

func (s *drainedSource) close() error { return nil }

type recordingOpener struct {
	mu     sync.Mutex
	opened []string
}

// opener resumes by cursor and injects a read error on the first open only.
func (o *recordingOpener) opener(all []rawEntry) openFunc {
	return func(_ Config, from position) (source, position, error) {
		o.mu.Lock()
		first := len(o.opened) == 0
		o.opened = append(o.opened, from.cursor)
		o.mu.Unlock()
		var kept []rawEntry
		for _, e := range all {
			if from.cursor == "" || e.cursor > from.cursor {
				kept = append(kept, e)
			}
		}
		var err error
		if first {
			err = errors.New("injected read error")
		}
		return &erroringSource{entries: kept, err: err}, from, nil
	}
}

func (o *recordingOpener) reopens() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.opened...)
}

// A read error flushes the buffered entries and reopens from the committed cursor, so
// nothing is lost or repeated.
func TestAuditReaderErrorReopensFromCommittedCursor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries := []rawEntry{
			mkEntry("c00", "a.service", "one", "6"),
			mkEntry("c01", "a.service", "two", "6"),
		}
		o := &recordingOpener{}
		exp := &captureExporter{}
		// Both entries are still buffered when the read error hits.
		r := New(Config{Exporter: exp, BatchSize: 100, FlushInterval: 2 * time.Second, RestartBackoff: 5 * time.Millisecond})
		r.open = o.opener(entries)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); r.Run(ctx) }()
		defer func() { cancel(); <-done }()

		testsupport.WaitFor(t, "both entries flushed on the read error", func() bool { return len(exp.records()) == 2 })
		// Let a couple of restart cycles run; nothing may be re-emitted.
		time.Sleep(80 * time.Millisecond)
		if got := exp.records(); len(got) != 2 || got[0] != "one" || got[1] != "two" {
			t.Fatalf("records = %v; want exactly one/two", got)
		}
		reopens := o.reopens()
		if len(reopens) < 2 {
			t.Fatalf("expected at least one reopen after the error, got %v", reopens)
		}
		// The first reopen must resume from c01, not from "", which for a real journal is
		// the tail and loses entries.
		if reopens[1] != "c01" {
			t.Fatalf("reopen[1] resumed from %q, want the committed cursor c01", reopens[1])
		}
	})
}

func TestAuditShutdownFlushesPendingBatch(t *testing.T) {
	entries := []rawEntry{
		mkEntry("c00", "a.service", "one", "6"),
		mkEntry("c01", "a.service", "two", "6"),
		mkEntry("c02", "a.service", "three", "6"),
	}
	exp := &captureExporter{}
	// Only the shutdown flush can export.
	r := New(Config{Exporter: exp, BatchSize: 1000, FlushInterval: time.Hour, RestartBackoff: 5 * time.Millisecond})
	src := &drainedSource{entries: entries, drained: make(chan struct{})}
	r.open = func(_ Config, from position) (source, position, error) { return src, from, nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()

	// Cancel once the loop has received every entry: one still in the source is never
	// read, and the final flush would be blamed for it.
	select {
	case <-src.drained:
	case <-time.After(5 * time.Second):
		t.Fatal("the reader never drained the source")
	}
	if got := len(exp.records()); got != 0 {
		t.Fatalf("entries exported before shutdown (%d); the flush isolation is broken", got)
	}
	cancel()
	<-done
	if got := exp.records(); len(got) != 3 {
		t.Fatalf("shutdown flush exported %v, want all three buffered entries", got)
	}
}

// A batch whose export fails must not have its truncations counted again on the retry.
func TestAuditTruncationCountedOncePerDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before := obs.JournalTruncated.Value()
		entries := []rawEntry{
			mkEntry("c00", "a.service", strings.Repeat("x", 200), "6"), // > MaxEntryBytes
		}
		// The first export fails, then the retry succeeds.
		exp, _ := startReader(t, Config{MaxEntryBytes: 20}, entries, false, 1)
		testsupport.WaitFor(t, "record delivered after retry", func() bool { return len(exp.records()) == 1 })
		// Two flush intervals, for an erroneous second count to land.
		time.Sleep(40 * time.Millisecond)
		if got := obs.JournalTruncated.Value(); got != before+1 {
			t.Fatalf("JournalTruncated rose by %v across a failed-then-retried export, want 1 "+
				"(a per-read counter would double-count the re-read)", got-before)
		}
	})
}
