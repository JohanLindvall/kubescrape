// SPDX-License-Identifier: MIT

package tailer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
)

// After a failed listing (an unmounted log dir, EIO), a save must keep the offsets of
// files it could not see: the next start would skip them to their end as history.
func TestFailedListingDoesNotWipeCheckpoints(t *testing.T) {
	posPath := filepath.Join(t.TempDir(), "pos.json")
	pos := mustOpenPositions(t, posPath)
	if err := pos.SetLogsOwned(map[string]positions.LogPos{
		"/var/log/containers/a.log": {Offset: 100, Inode: 1},
		"/var/log/containers/b.log": {Offset: 200, Inode: 2},
	}); err != nil {
		t.Fatal(err)
	}

	tl := New(Config{
		Dir: t.TempDir(), Positions: pos, PollInterval: time.Hour,
		FlushInterval: time.Hour, MetadataWait: time.Second, Metadata: fakeMeta{},
	})
	tl.lastListingOK = false // the scan could not list the sources
	tl.saveCheckpoints()

	if got := len(pos.Logs()); got != 2 {
		t.Fatalf("checkpoints after a failed-listing save = %d, want 2 preserved", got)
	}

	// A successful listing that sees no files still prunes.
	tl.lastListingOK = true
	tl.saveCheckpoints()
	if got := len(pos.Logs()); got != 0 {
		t.Fatalf("checkpoints after a successful empty listing = %d, want 0 (pruning must still work)", got)
	}
}

// A corrupt positions file decodes to nothing, like a first run. Existing files must be
// read again: "auto" would skip them to their end and lose the unshipped part.
func TestCorruptPositionsPrefersReReadOverSkip(t *testing.T) {
	posPath := filepath.Join(t.TempDir(), "pos.json")
	if err := os.WriteFile(posPath, []byte(`{"logs":{"a":{"offset":`), 0o600); err != nil {
		t.Fatal(err)
	}
	pos, err := positions.Open(posPath)
	if err != nil {
		t.Fatal(err)
	}
	if !pos.Corrupt() {
		t.Fatal("a file that failed to decode must report Corrupt, or it is indistinguishable from a first run")
	}
	if len(pos.Logs()) != 0 {
		t.Fatal("setup: expected an empty store")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F unshipped")

	tl := New(Config{
		Dir: dir, Positions: pos, PollInterval: time.Hour, FlushInterval: time.Hour,
		MetadataWait: time.Second, Metadata: fakeMeta{}, Exporter: &fakeExporter{},
	})
	tl.scanDir(tl.loadCheckpoints(), true)

	f := tl.files[path]
	if f == nil {
		t.Fatal("file not tracked")
	}
	if f.frontier() != 0 {
		t.Fatalf("committed = %d, want 0: a corrupt store must re-read, not skip to EOF", f.frontier())
	}
}

// If the startup listing fails, files found by a later pass must still resume at their
// stored offsets: otherwise the whole node is read again and the Pending segments are
// lost.
func TestFailedStartupListingStillResumesFromCheckpoints(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "containers")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F shipped", timeNowCRI()+" stdout F fresh")
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	shipped := int64(len(timeNowCRI()+" stdout F shipped") + 1)

	posPath := filepath.Join(base, "pos.json")
	pos := mustOpenPositions(t, posPath)
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: shipped, Inode: inodeOf(st),
		Pending: []positions.Prefix{{Inode: 4242, From: 10, To: 90}},
	}}); err != nil {
		t.Fatal(err)
	}

	// The first glob fails with EACCES. The file is untouched, so its identity still
	// matches once the listing recovers.
	unreadable(t, dir)

	tl := New(Config{
		Dir: dir, Positions: pos, PollInterval: time.Hour, FlushInterval: time.Hour,
		MetadataWait: time.Second, Metadata: fakeMeta{}, Exporter: &fakeExporter{},
	})
	tl.scanDir(tl.loadCheckpoints(), true)
	if tl.lastListingOK {
		t.Fatal("setup: the initial listing was expected to fail")
	}
	if len(tl.files) != 0 {
		t.Fatalf("setup: %d files tracked by a failed listing", len(tl.files))
	}

	readable(t, dir)
	tl.scanDir(nil, false) // the pass that finally sees the file

	f := tl.files[path]
	if f == nil {
		t.Fatal("file not discovered by the successful listing")
	}
	if f.frontier() != shipped {
		t.Fatalf("committed = %d, want %d: a file discovered after a failed startup listing re-ingests from byte 0", f.frontier(), shipped)
	}
	if len(f.segments) != 1 || f.segments[0].inode != 4242 {
		t.Fatalf("segments = %+v, want the checkpoint's one Pending prefix restored", f.segments)
	}
}

// -logs-unknown-files governs the files present at startup, which lasts until a listing
// succeeds. A file appearing after that is read whole.
func TestUnknownFilesPolicySurvivesAFailedStartupListing(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "containers")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F history")
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	unreadable(t, dir)

	tl := New(Config{
		Dir: dir, PollInterval: time.Hour, FlushInterval: time.Hour,
		UnknownFiles: "end",
		MetadataWait: time.Second, Metadata: fakeMeta{}, Exporter: &fakeExporter{},
	})
	tl.scanDir(tl.loadCheckpoints(), true)
	if tl.lastListingOK {
		t.Fatal("setup: the initial listing was expected to fail")
	}
	readable(t, dir)
	tl.scanDir(nil, false)

	f := tl.files[path]
	if f == nil {
		t.Fatal("file not discovered by the successful listing")
	}
	if f.frontier() != st.Size() {
		t.Fatalf("committed = %d, want %d: the startup file skipped by -logs-unknown-files=end was re-read instead", f.frontier(), st.Size())
	}

	// Created after a successful listing, so "end" must not skip its first lines.
	fresh := filepath.Join(dir, "pod2_ns1_app-fedcba9876543210.log")
	writeLines(t, fresh, timeNowCRI()+" stdout F first line")
	tl.scanDir(nil, false)
	if nf := tl.files[fresh]; nf == nil {
		t.Fatal("newly created file not discovered")
	} else if nf.frontier() != 0 {
		t.Fatalf("committed = %d, want 0: a file created while running is new, not history", nf.frontier())
	}
}

// twoSourceTailer has two plain sources, one per directory, and -logs-unknown-files=end.
func twoSourceTailer(t *testing.T, pos *positions.Store, healthy, broken string) *Tailer {
	t.Helper()
	return New(Config{
		Sources: []Source{
			{Name: "healthy", Include: []string{filepath.Join(healthy, "*.log")}},
			{Name: "broken", Include: []string{filepath.Join(broken, "*.log")}},
		},
		Positions:     pos,
		PollInterval:  time.Hour,
		FlushInterval: time.Hour,
		UnknownFiles:  "end",
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      &fakeExporter{},
	})
}

// Startup is per source: one whose glob keeps failing must not hold the others in it, or
// "end" would skip the first lines of files created under them.
func TestHealthySourceLeavesStartupWhileSiblingGlobFails(t *testing.T) {
	base := t.TempDir()
	healthy := filepath.Join(base, "healthy")
	broken := filepath.Join(base, "broken")
	for _, d := range []string{healthy, broken} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	unreadable(t, broken)

	tl := twoSourceTailer(t, nil, healthy, broken)
	tl.scanDir(tl.loadCheckpoints(), true)
	if tl.lastListingOK {
		t.Fatal("setup: the broken source's glob was expected to fail")
	}

	// Created after the healthy source's listing succeeded.
	fresh := filepath.Join(healthy, "app.log")
	writeLines(t, fresh, "first line")
	tl.scanDir(nil, false) // the broken source still fails
	if tl.lastListingOK {
		t.Fatal("setup: the broken source's glob recovered unexpectedly")
	}

	f := tl.files[fresh]
	if f == nil {
		t.Fatal("newly created file not discovered")
	}
	if f.frontier() != 0 {
		t.Fatalf("committed = %d, want 0: a file created while running was treated as startup history because a SIBLING source's glob is failing", f.frontier())
	}
}

// A source that could not list is still in its own startup when it recovers: stored
// offsets resume, and files without one obey -logs-unknown-files.
func TestFailedSourceKeepsItsOwnStartupPolicy(t *testing.T) {
	base := t.TempDir()
	healthy := filepath.Join(base, "healthy")
	broken := filepath.Join(base, "broken")
	for _, d := range []string{healthy, broken} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// One with a stored offset, one without.
	resumed := filepath.Join(broken, "resumed.log")
	history := filepath.Join(broken, "history.log")
	writeLines(t, resumed, "shipped", "unshipped")
	writeLines(t, history, "pre-existing")
	st, err := os.Stat(resumed)
	if err != nil {
		t.Fatal(err)
	}
	shipped := int64(len("shipped") + 1)
	histSize := func() int64 {
		hs, err := os.Stat(history)
		if err != nil {
			t.Fatal(err)
		}
		return hs.Size()
	}()

	pos := mustOpenPositions(t, filepath.Join(base, "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{
		resumed: {Offset: shipped, Inode: inodeOf(st)},
	}); err != nil {
		t.Fatal(err)
	}
	unreadable(t, broken)

	tl := twoSourceTailer(t, pos, healthy, broken)
	tl.scanDir(tl.loadCheckpoints(), true)
	if tl.lastListingOK {
		t.Fatal("setup: the broken source's glob was expected to fail")
	}
	if len(tl.files) != 0 {
		t.Fatalf("setup: %d files tracked while the only populated source could not list", len(tl.files))
	}
	// The healthy source leaves startup.
	tl.scanDir(nil, false)

	readable(t, broken)
	tl.scanDir(nil, false) // the pass that sees the broken source's files

	if f := tl.files[resumed]; f == nil {
		t.Fatal("checkpointed file not discovered by the recovered listing")
	} else if f.frontier() != shipped {
		t.Fatalf("committed = %d, want %d: a stored offset was not applied after the source's listing recovered", f.frontier(), shipped)
	}
	if f := tl.files[history]; f == nil {
		t.Fatal("checkpoint-less file not discovered by the recovered listing")
	} else if f.frontier() != histSize {
		t.Fatalf("committed = %d, want %d: the failed source's startup set was re-read instead of skipped by -logs-unknown-files=end", f.frontier(), histSize)
	}
}

// unreadable makes dir's listing fail with EACCES. An absent directory would not do: it
// lists as empty.
func unreadable(t *testing.T, dir string) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("running as root: permissions cannot make a listing fail")
	}
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) }) // or TempDir cleanup fails
}

func readable(t *testing.T, dir string) {
	t.Helper()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
}
