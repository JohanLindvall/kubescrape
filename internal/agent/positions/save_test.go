// SPDX-License-Identifier: MIT

package positions

import (
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
)

func inodeOf(t *testing.T, path string) uint64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !ok {
		t.Skip("no inode on this platform")
	}
	return sys.Ino
}

// A save fsyncs twice on the tailer's one sweep goroutine, so unchanged bytes are not
// written. The rename replaces the inode, which shows whether a write happened.
func TestUnchangedDocumentIsNotRewritten(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 1}}); err != nil {
		t.Fatal(err)
	}
	first := inodeOf(t, path)

	for range 5 {
		if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := inodeOf(t, path); got != first {
		t.Fatalf("an unchanged document was rewritten (inode %d -> %d): five saves is ten fsyncs "+
			"on the sweep goroutine for no change on disk", first, got)
	}
	// The cursor is in the same document, so changing it writes.
	if err := s.SetJournalCursor("s=abc;i=1"); err != nil {
		t.Fatal(err)
	}
	if got := inodeOf(t, path); got == first {
		t.Fatal("a changed document was not written")
	}
	// The skip covers the whole document: setting the same cursor writes nothing.
	after := inodeOf(t, path)
	if err := s.SetJournalCursor("s=abc;i=1"); err != nil {
		t.Fatal(err)
	}
	if got := inodeOf(t, path); got != after {
		t.Fatal("a redundant cursor write rewrote the document")
	}

	// The skip must not leave the file behind the in-memory document.
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if s2.JournalCursor() != "s=abc;i=1" || s2.Logs()["/a.log"].Offset != 1 {
		t.Fatalf("on-disk document diverged from memory: cursor=%q logs=%+v", s2.JournalCursor(), s2.Logs())
	}
}

// The skip applies only to a document this process wrote: the file on disk may come from
// an older build or an editor, so its bytes may differ.
func TestFirstSaveOfAProcessAlwaysWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 1}}); err != nil {
		t.Fatal(err)
	}
	before := inodeOf(t, path)

	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.SetLogsOwned(s2.Logs()); err != nil {
		t.Fatal(err)
	}
	if got := inodeOf(t, path); got == before {
		t.Fatal("a freshly opened store skipped its first save; it has no evidence about the bytes " +
			"on disk, which may have come from another build entirely")
	}
}

// A failed write must record no identity: skipping the retry would leave stale offsets
// after a full disk.
func TestAFailedSaveRecordsNoIdentity(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permissions cannot make a write fail")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 1}}); err != nil {
		t.Fatal(err)
	}
	if !s.writtenValid {
		t.Fatal("a successful save recorded no identity, so every later save rewrites")
	}

	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 2}}); err == nil {
		t.Fatal("a save into a read-only directory reported success")
	}
	if s.writtenValid {
		t.Fatal("a FAILED save left an identity recorded: the store now believes a document it never " +
			"managed to rename is durable, and an unchanged save after it would skip")
	}

	// The next save recovers.
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLogsOwned(map[string]LogPos{"/a.log": {Offset: 2}}); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.Logs()["/a.log"].Offset; got != 2 {
		t.Fatalf("stored offset = %d, want 2", got)
	}
}

// The tailer builds a fresh map per save, so the store takes it without copying. Logs
// still copies, because callers use the result outside the mutex.
func TestSetLogsOwnedTakesTheMapAndStillHandsOutCopies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]LogPos{"/a.log": {Offset: 1, Pending: []Prefix{{Inode: 7, From: 0, To: 10}}}}
	if err := s.SetLogsOwned(m); err != nil {
		t.Fatal(err)
	}
	// Only pointer identity can tell a copy from the original.
	if reflect.ValueOf(s.doc.Logs).UnsafePointer() != reflect.ValueOf(m).UnsafePointer() {
		t.Fatal("SetLogsOwned copied the map: the tailer builds a fresh one on every save and drops " +
			"it on return, so that copy duplicates every entry and every Pending slice on the sweep " +
			"goroutine for nothing")
	}
	out := s.Logs()
	out["/a.log"].Pending[0].From = 99
	delete(out, "/a.log")
	if got := s.Logs()["/a.log"]; got.Offset != 1 || len(got.Pending) != 1 || got.Pending[0].From != 0 {
		t.Fatalf("a caller mutating the map Logs returned reached the store: %+v", got)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.Logs()["/a.log"]; got.Offset != 1 || len(got.Pending) != 1 || got.Pending[0].To != 10 {
		t.Fatalf("stored = %+v", got)
	}
}

func TestAFailedRenameIsReported(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "positions.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	// A file cannot be renamed onto a directory.
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.SetJournalCursor("c1"); err == nil {
		t.Error("the save reported success")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Errorf("entries = %v, %v; want the temp file removed", entries, err)
	}
}

// Upgrades and rollbacks share the positions file, so its bytes are fixed.
func TestTheOnDiskFormatIsStable(t *testing.T) {
	const want = `{"logs":{"/var/log/a.log":{"offset":7,"inode":3,"fpLen":5,"fpHash":9},` +
		`"/var/log/b.log":{"offset":1,"inode":0,"pending":[{"inode":2,"from":0,"to":-1}]}},` +
		`"journalCursor":"s=\u003ca\u003e\u0026;i=1","journalStart":1700000000000000}`
	path := filepath.Join(t.TempDir(), "positions.json")
	if err := os.WriteFile(path, []byte(want), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.Corrupt() {
		t.Fatal("the file was read as corrupt")
	}
	logs := s.Logs()
	if got := logs["/var/log/a.log"]; got.Offset != 7 || got.Inode != 3 || got.FingerprintLen != 5 || got.FingerprintHash != 9 {
		t.Errorf("a.log = %+v", got)
	}
	if got := logs["/var/log/b.log"].Pending; len(got) != 1 || got[0] != (Prefix{Inode: 2, To: -1}) {
		t.Errorf("b.log pending = %+v", got)
	}
	if got := s.JournalCursor(); got != "s=<a>&;i=1" {
		t.Errorf("cursor = %q", got)
	}
	if got := s.JournalStart(); got != 1700000000000000 {
		t.Errorf("journal start = %d", got)
	}
	if err := s.SetLogsOwned(logs); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != want {
		t.Errorf("rewritten as %s, %v\nwant %s", got, err, want)
	}
}
