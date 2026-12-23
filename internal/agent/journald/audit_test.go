// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// TestAuditNilPositionsStartsAtTail confirms the documented contract: with no
// positions store, loadCursor returns "" so every start opens at the journal
// TAIL — pre-existing entries are history and never exported, only entries that
// arrive after the reader opened are seen.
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

	waitFor(t, "journal opened at tail", func() bool { return j.opened() > 0 })
	j.append(mkEntry("n0", "a.service", "new-0", "6"))
	waitFor(t, "the post-open entry", func() bool { return len(exp.records()) == 1 })

	got := exp.records()
	if len(got) != 1 || got[0] != "new-0" {
		t.Fatalf("records = %v; nil positions must start at tail (no history)", got)
	}
}

// TestAuditTruncationIsCountedAndMarked is a regression guard for commit
// 9c30b18: an over-long journal message is truncated, counted in
// obs.JournalTruncated, and marked with log.truncated + log.original_length.
func TestAuditTruncationIsCountedAndMarked(t *testing.T) {
	before := obs.JournalTruncated.Value()
	big := strings.Repeat("A", 5000)
	entries := []rawEntry{mkEntry("c00", "a.service", big, "6")}
	exp, _ := startReader(t, Config{MaxEntryBytes: 100}, entries, false, 0)
	waitFor(t, "one record", func() bool { return len(exp.records()) == 1 })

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

// TestAuditByteCapCountsBodiesOnly enforces a scope limit of MaxBatchBytes: it
// bounds the summed message BODY bytes only, so the marshaled OTLP payload runs
// larger — record attributes (syslog.identifier, process.pid, the enriched
// exception.*), the resource, timestamps and per-record framing are all
// uncounted. It is a soft in-memory bound and not a wire guarantee; the hard
// per-payload bound is the exporter's (otlpexport.Config.MaxSendBytes, which
// splits an over-cap payload through pkg/otlpsplit before sending), which is
// what keeps this scope limit from being a rejected-batch bug.
//
// Both halves of the shape are chosen so the assertion can actually FAIL — the
// version this replaces could not: its only terminal branch was a t.Skipf when
// the payload stayed within the cap, and it fell off the end when it did not.
// Bodies are SMALL relative to the cap (a batch holds ~20 of them), so the
// marshaled size is dominated by the uncounted part; and the amplifier is a
// long SYSLOG_IDENTIFIER rather than enrichment output, so the margin cannot
// quietly evaporate when a parsing dependency emits fewer attributes. Widen the
// accounting to charge those attributes and batches shrink to a couple of
// records, the payload lands near the cap, and this fails — which is the point.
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
	// Not startReader: its 20ms flush interval could split a batch before the
	// byte cap does, and this test is about what the byte cap admits.
	exp := &captureExporter{}
	r := New(Config{Exporter: exp, Chain: logchain.Config{Enrich: true}, MaxBatchBytes: capBytes, BatchSize: 1000,
		FlushInterval: 200 * time.Millisecond, RestartBackoff: 10 * time.Millisecond})
	r.open = fakeOpener(entries, false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	waitFor(t, "all 40 records", func() bool { return len(exp.records()) == 40 })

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
	// "Several times past", not merely past: one entry always exports alone
	// however big it is, so a bare `> capBytes` would hold for any accounting
	// at all and assert nothing. Bodies-only puts ~20 records with a 900-byte
	// identifier each in one batch, i.e. ~10x the cap.
	if worst <= 2*capBytes {
		t.Errorf("largest marshaled batch = %d bytes against a %d-byte cap: every record carries a "+
			"900-byte identifier the cap does not count, so the payload should run several times past it — "+
			"the accounting has widened (update this test and Config.MaxBatchBytes' doc) or the batching changed",
			worst, capBytes)
	}
}

func mkCursor(i int) string { return "c" + string(rune('a'+i)) }

// erroringSource yields a fixed list, then (if err != nil) returns that read
// error, else blocks like a live follower.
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

// drainedSource replays a fixed list and then blocks like a live follower,
// closing drained on the first next() call that finds nothing left. That call
// is the proof the Run loop has RECEIVED the last entry: the reader goroutine
// hands entries over an unbuffered channel, so it asks again only once the
// previous send completed, and the loop ingests a received entry before it
// next selects on ctx.Done. (A signal on handing out the last entry would fire
// before that send, while the entry could still be lost to the cancel.)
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

// opener resumes by cursor and injects a read error on the FIRST open only.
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

// TestAuditReaderErrorReopensFromCommittedCursor exercises the task's specific
// angle: a reader (src.next) error AFTER a cursor has been committed. The
// buffered entries are flushed on the way out (committing their cursor), and the
// source is reopened FROM THE COMMITTED CURSOR — nothing re-emitted, nothing
// lost.
func TestAuditReaderErrorReopensFromCommittedCursor(t *testing.T) {
	entries := []rawEntry{
		mkEntry("c00", "a.service", "one", "6"),
		mkEntry("c01", "a.service", "two", "6"),
	}
	o := &recordingOpener{}
	exp := &captureExporter{}
	// BatchSize 100 + long flush interval: both entries are buffered (uncommitted)
	// when the read error hits, so the error path must flush them.
	r := New(Config{Exporter: exp, BatchSize: 100, FlushInterval: 2 * time.Second, RestartBackoff: 5 * time.Millisecond})
	r.open = o.opener(entries)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	defer func() { cancel(); <-done }()

	waitFor(t, "both entries flushed on the read error", func() bool { return len(exp.records()) == 2 })
	// Let a couple of restart cycles run; nothing must be re-emitted.
	time.Sleep(80 * time.Millisecond)
	if got := exp.records(); len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("records = %v; want exactly one/two", got)
	}
	reopens := o.reopens()
	if len(reopens) < 2 {
		t.Fatalf("expected at least one reopen after the error, got %v", reopens)
	}
	// The first reopen after the error must resume from the committed cursor c01,
	// not from "" (which for a real journal is the tail = silent loss).
	if reopens[1] != "c01" {
		t.Fatalf("reopen[1] resumed from %q, want the committed cursor c01", reopens[1])
	}
}

// TestAuditShutdownFlushesPendingBatch: on ctx cancel, Run's final flush exports
// entries that were buffered but never hit a size/interval/byte flush.
func TestAuditShutdownFlushesPendingBatch(t *testing.T) {
	entries := []rawEntry{
		mkEntry("c00", "a.service", "one", "6"),
		mkEntry("c01", "a.service", "two", "6"),
		mkEntry("c02", "a.service", "three", "6"),
	}
	exp := &captureExporter{}
	// Nothing flushes on its own (huge size + interval); only the shutdown flush can.
	r := New(Config{Exporter: exp, BatchSize: 1000, FlushInterval: time.Hour, RestartBackoff: 5 * time.Millisecond})
	src := &drainedSource{entries: entries, drained: make(chan struct{})}
	r.open = func(_ Config, from position) (source, position, error) { return src, from, nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()

	// Cancel once the loop has RECEIVED every entry, not after a guessed delay:
	// an entry still in the source when ctx ends is never read, and the final
	// flush would be blamed for it.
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

// TestAuditTruncationCountedOncePerDelivery pins the fix for the per-read
// double-count: a batch whose first export fails is re-read from the committed
// cursor and re-sanitized, so counting truncations at read time would tally
// them twice. Counting at flush (after a successful export, like JournalEntries)
// makes the metric reflect delivered records exactly once.
func TestAuditTruncationCountedOncePerDelivery(t *testing.T) {
	before := obs.JournalTruncated.Value()
	entries := []rawEntry{
		mkEntry("c00", "a.service", strings.Repeat("x", 200), "6"), // > MaxEntryBytes
	}
	// failures:1 → the first export fails, the batch is re-read and re-sanitized,
	// then the retry succeeds.
	exp, _ := startReader(t, Config{MaxEntryBytes: 20}, entries, false, 1)
	waitFor(t, "record delivered after retry", func() bool { return len(exp.records()) == 1 })
	// A short settle so any erroneous second count would have landed.
	time.Sleep(40 * time.Millisecond)
	if got := obs.JournalTruncated.Value(); got != before+1 {
		t.Fatalf("JournalTruncated rose by %v across a failed-then-retried export, want 1 "+
			"(a per-read counter would double-count the re-read)", got-before)
	}
}
