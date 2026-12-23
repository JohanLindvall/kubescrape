// SPDX-License-Identifier: MIT

package positions

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func TestLogsAndCursorPersistTogether(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")

	s, _ := Open(path)
	if err := s.SetLogs(map[string]LogPos{"/var/log/a.log": {Offset: 100, Inode: 7}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetJournalCursor("s=abc;i=1"); err != nil {
		t.Fatal(err)
	}

	s2, _ := Open(path)
	logs := s2.Logs()
	if len(logs) != 1 || logs["/var/log/a.log"].Offset != 100 || logs["/var/log/a.log"].Inode != 7 {
		t.Errorf("logs = %+v", logs)
	}
	if s2.JournalCursor() != "s=abc;i=1" {
		t.Errorf("cursor = %q", s2.JournalCursor())
	}

	if err := s2.SetLogs(map[string]LogPos{"/var/log/b.log": {Offset: 5}}); err != nil {
		t.Fatal(err)
	}
	s3, _ := Open(path)
	if s3.JournalCursor() != "s=abc;i=1" {
		t.Errorf("cursor lost after log update: %q", s3.JournalCursor())
	}
	if _, ok := s3.Logs()["/var/log/b.log"]; !ok {
		t.Errorf("logs not updated: %+v", s3.Logs())
	}
}

// The tailer and journald save their own sections from different goroutines while readers
// take copies. The -race run is what catches state touched outside the mutex; the
// end-state check is best-effort.
func TestConcurrentSectionsDoNotClobber(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	const n = 50 // every save fsyncs twice
	var producers, reader sync.WaitGroup
	done := make(chan struct{})
	producers.Add(2)
	go func() {
		defer producers.Done()
		for i := 1; i <= n; i++ {
			if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: int64(i)}}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer producers.Done()
		for i := 1; i <= n; i++ {
			if err := s.SetJournalCursor(fmt.Sprint(i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	reader.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			_ = s.Logs()["/a.log"].Offset
			_ = s.JournalCursor()
			_ = s.Corrupt()
		}
	})
	producers.Wait()
	close(done)
	reader.Wait()

	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.Logs()["/a.log"].Offset; got != n {
		t.Errorf("stored log offset = %d, want %d (the cursor producer's save clobbered it)", got, n)
	}
	if got := s2.JournalCursor(); got != fmt.Sprint(n) {
		t.Errorf("stored cursor = %q, want %q (the log producer's save clobbered it)", got, fmt.Sprint(n))
	}
}

func TestLogsReturnsCopy(t *testing.T) {
	s, _ := Open(filepath.Join(t.TempDir(), "p.json"))
	_ = s.SetLogs(map[string]LogPos{"a": {Offset: 1}})
	m := s.Logs()
	m["a"] = LogPos{Offset: 999}
	if s.Logs()["a"].Offset != 1 {
		t.Error("Logs() returned a live map, not a copy")
	}
}

// Copies are deep through Pending in both directions: callers mutate their map and slices,
// and what Logs returns, outside the store's mutex.
func TestPendingIsDeepCopied(t *testing.T) {
	s, _ := Open(filepath.Join(t.TempDir(), "p.json"))

	pending := []Prefix{{Inode: 3, From: 0, To: 10}}
	in := map[string]LogPos{"f": {Offset: 1, Pending: pending}}
	if err := s.SetLogs(in); err != nil {
		t.Fatal(err)
	}
	pending[0].To = 999
	in["f"] = LogPos{Offset: 777}
	got := s.Logs()["f"]
	if got.Offset != 1 || len(got.Pending) != 1 || got.Pending[0].To != 10 {
		t.Fatalf("SetLogs retained the caller's memory: %+v", got)
	}

	out := s.Logs()["f"].Pending
	out[0].To = 555
	if s.Logs()["f"].Pending[0].To != 10 {
		t.Error("Logs() shared the stored Pending backing array")
	}
}

func TestOpenMissingAndCorrupt(t *testing.T) {
	s, _ := Open(filepath.Join(t.TempDir(), "absent.json"))
	if len(s.Logs()) != 0 || s.JournalCursor() != "" {
		t.Error("missing file not empty")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.json")
	_ = os.WriteFile(path, []byte("{not json"), 0o644)
	before := obs.PositionsCorrupt.Value()
	s, _ = Open(path)
	if got := obs.PositionsCorrupt.Value(); got != before+1 {
		t.Errorf("PositionsCorrupt = %v, want %v", got, before+1)
	}
	if err := s.SetJournalCursor("c"); err != nil {
		t.Fatal(err)
	}
	if s2, _ := Open(path); s2.JournalCursor() != "c" {
		t.Error("corrupt file not recovered")
	}
	if got := obs.PositionsCorrupt.Value(); got != before+1 {
		t.Error("clean reopen bumped PositionsCorrupt")
	}
}

// A type error, unlike a syntax error, keeps decoding, so the well-formed entries survive:
// Corrupt can mean a partial store.
func TestCorruptTypeErrorKeepsValidEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "p.json")
	_ = os.WriteFile(path, []byte(`{"logs":{"/a.log":{"offset":42,"inode":9}},"journalCursor":7}`), 0o644)
	before := obs.PositionsCorrupt.Value()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Corrupt() {
		t.Error("type error not reported as corrupt")
	}
	if got := obs.PositionsCorrupt.Value(); got != before+1 {
		t.Errorf("PositionsCorrupt = %v, want %v", got, before+1)
	}
	if lp := s.Logs()["/a.log"]; lp.Offset != 42 || lp.Inode != 9 {
		t.Errorf("well-formed entry lost on a type error: %+v", s.Logs())
	}
}

// With a missing or non-directory parent every save fails, and callers only warn. Open
// refuses it so that startup reports a mistyped -positions-file.
func TestOpenRefusesBadParentDir(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-dir", "p.json")
	_, err := Open(missing)
	if err == nil {
		t.Fatal("Open accepted a path whose parent directory does not exist")
	}
	for _, want := range []string{missing, filepath.Dir(missing)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}

	// A regular file as the parent.
	occupied := filepath.Join(t.TempDir(), "occupied")
	if err := os.WriteFile(occupied, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(occupied, "p.json")); err == nil {
		t.Fatal("Open accepted a path whose parent is a regular file")
	}
}

// Callers only warn about a failed save, so the counter is the signal that offsets are not
// being persisted.
func TestSaveFailuresAreCounted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sub")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "p.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	// CreateTemp must fail.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	before := obs.PositionsSaveErrors.Value()
	if err := s.SetJournalCursor("c1"); err == nil {
		t.Fatal("save into a removed directory succeeded")
	}
	if got := obs.PositionsSaveErrors.Value(); got != before+1 {
		t.Errorf("PositionsSaveErrors = %v, want %v", got, before+1)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.SetJournalCursor("c2"); err != nil {
		t.Fatal(err)
	}
	if got := obs.PositionsSaveErrors.Value(); got != before+1 {
		t.Errorf("successful save bumped PositionsSaveErrors to %v", got)
	}
}

// A kill between CreateTemp and Rename leaves a "<base>.tmp-*" file nothing reuses.
// Removing a live writer's temp only fails that save; other names must survive.
func TestOpenSweepsOrphanedTemps(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "p.json")
	if err := os.WriteFile(path, []byte(`{"journalCursor":"c"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	orphans := []string{"p.json.tmp-123456", "p.json.tmp-"}
	keep := []string{"p.json.tmp", "p.json.bak", "other.json.tmp-99"}
	for _, name := range append(append([]string{}, orphans...), keep...) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.JournalCursor() != "c" {
		t.Errorf("store not loaded: cursor = %q", s.JournalCursor())
	}
	for _, name := range orphans {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("orphan %s not removed (err=%v)", name, err)
		}
	}
	for _, name := range append(keep, "p.json") {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("unrelated file %s removed: %v", name, err)
		}
	}
}

// The first-run line matters because -logs-unknown-files=auto then skips every existing
// log to its end. The resume line shows a restart that silently began from zero, which
// otherwise looks healthy until duplicates arrive downstream.
func TestOpenReportsWhereItResumes(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	path := filepath.Join(t.TempDir(), "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !strings.Contains(buf.String(), "no positions file yet") {
		t.Fatalf("a first run did not say so; got:\n%s", buf.String())
	}

	if err := s.SetLogs(map[string]LogPos{"/var/log/containers/a.log": {Offset: 42}}); err != nil {
		t.Fatalf("SetLogs: %v", err)
	}
	buf.Reset()
	if _, err := Open(path); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "positions loaded") || !strings.Contains(out, "entries=1") {
		t.Fatalf("the resume line did not report what was restored; got:\n%s", out)
	}
	// The paths are unbounded and the cursor opaque, so only their count and presence are
	// logged.
	if strings.Contains(out, "/var/log/containers/a.log") {
		t.Fatalf("the resume line listed stored paths; it must report counts only. got:\n%s", out)
	}
}

// The start time counts only until there is a cursor.
func TestJournalStartRoundTripsUntilACursorReplacesIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	reopen := func() *Store {
		t.Helper()
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	const start = 1_700_000_000_123_456
	if err := reopen().SetJournalStart(start); err != nil {
		t.Fatal(err)
	}
	s := reopen()
	if s.JournalStart() != start || s.JournalCursor() != "" {
		t.Fatalf("start = %d, cursor = %q, want the stored start alone", s.JournalStart(), s.JournalCursor())
	}
	if err := s.SetJournalCursor("s=abc;i=1"); err != nil {
		t.Fatal(err)
	}
	if s = reopen(); s.JournalStart() != 0 || s.JournalCursor() != "s=abc;i=1" {
		t.Fatalf("start = %d, cursor = %q, want the cursor alone", s.JournalStart(), s.JournalCursor())
	}
}
