// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestPositionsStoreResume(t *testing.T) {
	dir := t.TempDir()
	posPath := filepath.Join(dir, "positions.json")
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.Positions, _ = positions.Open(posPath)
	stop := startTailer(t, tl)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F one",
		"2026-07-05T10:00:01Z stdout F two",
	)
	testsupport.WaitFor(t, "2 records", func() bool { return len(exp.get()) == 2 })
	stop() // shutdown persists offsets to the positions store

	if st, _ := positions.Open(posPath); len(st.Logs()) == 0 {
		t.Fatal("positions file has no log offsets after save")
	}

	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, "", exp2)
	tl2.cfg.Positions, _ = positions.Open(posPath)
	stop2 := startTailer(t, tl2)
	defer stop2()
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F three")
	testsupport.WaitFor(t, "only the new record", func() bool { return len(exp2.get()) == 1 })
	if got := exp2.get(); got[0] != "three" {
		t.Fatalf("resumed tailer re-read: %v", got)
	}
}

func TestCheckpointResume(t *testing.T) {
	dir := t.TempDir()
	cp := filepath.Join(t.TempDir(), "checkpoints.json")

	exp1 := &fakeExporter{}
	tl1 := newTestTailer(dir, cp, exp1)
	stop1 := startTailer(t, tl1)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F one",
		"2026-07-05T10:00:01Z stdout F two",
	)
	testsupport.WaitFor(t, "first run records", func() bool { return len(exp1.get()) == 2 })
	stop1()

	// Written while the agent is down.
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F three")

	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, cp, exp2)
	stop2 := startTailer(t, tl2)
	defer stop2()
	testsupport.WaitFor(t, "resumed record", func() bool { return len(exp2.get()) == 1 })
	if exp2.get()[0] != "three" {
		t.Fatalf("records = %v (history re-ingested?)", exp2.get())
	}
}

// A new file needs its checkpoint entry at once: killed before the periodic save, a
// restart would treat it as history and skip its unread lines.
func TestNewFileCheckpointedOnDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		chk := filepath.Join(t.TempDir(), "chk")
		exp := &fakeExporter{}
		tl := newTestTailer(dir, chk, exp)
		stop := startTailer(t, tl)
		defer stop()

		// Past the first housekeeping, so the next periodic save is about 10s away.
		time.Sleep(time.Second)
		writeLog(t, dir, timeNowCRI()+" stdout F hello")
		time.Sleep(time.Second)
		synctest.Wait()
		data, err := os.ReadFile(chk)
		if err != nil || !strings.Contains(string(data), logName) {
			t.Fatalf("no checkpoint entry a second after discovery, before the periodic save: %q, %v", data, err)
		}
	})
}

// A stat failure other than ENOENT does not prove absence, so a stored entry not yet
// applied must survive a save triggered by another file's discovery. Dropping it would
// lose the offset and its Pending segments.
func TestSaveKeepsUnappliedCheckpointForUnstattablePath(t *testing.T) {
	dir := t.TempDir()
	posPath := filepath.Join(t.TempDir(), "positions.json")

	loop := filepath.Join(dir, "loop.log")
	good := filepath.Join(dir, "app.log")

	// A previous run's offset for loop.log.
	seed := map[string]any{"logs": map[string]any{loop: map[string]any{"offset": 5, "inode": 42}}}
	data, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(posPath, data, 0o644); err != nil {
		t.Fatal(err)
	}

	// A self-referential symlink fails stat with ELOOP.
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatal(err)
	}
	writeLines(t, good, "hello")

	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.log")},
	}}, false)
	tl.cfg.Positions = mustOpenPositions(t, posPath)

	// The scan discovers app.log, which saves at once, and fails to stat loop.log.
	tl.scanDir(tl.loadCheckpoints(), true)

	if !tl.lastListingOK {
		t.Fatal("precondition: the listing should be OK (the glob lists the symlink by name)")
	}
	if _, ok := tl.checkpoints[loop]; !ok {
		t.Fatal("precondition: the unapplied entry must survive the in-memory prune")
	}
	if _, ok := tl.files[good]; !ok {
		t.Fatal("precondition: app.log should be tracked")
	}

	logs := mustOpenPositions(t, posPath).Logs()
	if _, ok := logs[loop]; !ok {
		t.Fatalf("stored offset destroyed by save: on-disk positions = %v", logs)
	}
	if _, ok := logs[good]; !ok {
		t.Fatalf("discovered file missing from save: on-disk positions = %v", logs)
	}
}

// A corrupt positions file loads as empty, and the next save overwrites it.
func TestCorruptPositionsFileIgnored(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "ckpt.json")
	if err := os.WriteFile(ckpt, []byte("{garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, ckpt)

	saved := tl.loadCheckpoints()
	if len(saved) != 0 {
		t.Fatalf("corrupt checkpoint yielded entries: %v", saved)
	}
	tl.scanDir(saved, true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F after")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()
	data, err := os.ReadFile(ckpt)
	if err != nil || strings.HasPrefix(string(data), "{garbage") {
		t.Fatalf("checkpoint not overwritten: %v %q", err, data)
	}
}

// A restart can reconstruct one unsaved hop from a stale checkpoint, but nothing on disk
// names the intermediate inode of a second. A save marshals and fsyncs the whole document
// on the one sweep goroutine. So there is one save per sweep, plus a forced one before a
// file would carry two unsaved hops.
func TestRotationHopsArePersistedPerSweepNotPerHop(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	posPath := filepath.Join(t.TempDir(), "pos.json")

	pending := func() int {
		s, err := positions.Open(posPath)
		if err != nil {
			t.Fatal(err)
		}
		return len(s.Logs()[path].Pending)
	}

	pos := mustOpenPositions(t, posPath)
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true) // empty dir: what follows is NEW, not history
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads the line without committing it
	f, ok := tl.files[path]
	if !ok {
		t.Fatal("setup: file not discovered")
	}

	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F two")
	tl.reopen(ctx, f, true, true)
	if n := pending(); n != 0 {
		t.Fatalf("a rotation hop rewrote the whole positions document synchronously (%d pending): "+
			"a storm pays one full marshal + two fsyncs per hop on the sweep goroutine", n)
	}
	tl.sweep(ctx, true)
	if pending() == 0 {
		t.Fatal("the sweep did not persist the rotation hop it recorded: a crash now has no on-disk " +
			"record of the rotated inode")
	}

	// The second hop must force the write.
	saved := pending()
	tl.reopen(ctx, f, true, true)
	tl.ingestChunk(ctx, f, []byte(timeNowCRI()+" stdout F three\n"), true)
	tl.reopen(ctx, f, true, true)
	if pending() <= saved {
		t.Fatalf("two unsaved hops of one file left only %d pending on disk (was %d): the "+
			"intermediate inode has no record and a crash loses it outright", pending(), saved)
	}
}

// The forced save must come after `committed` is reset: pairing the new inode with the old
// incarnation's offset would make a restart resume the replacement mid-file.
func TestReplacedWhileClosedHopSavePersistsTheResetOffset(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	posPath := filepath.Join(t.TempDir(), "pos.json")

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F "+strings.Repeat("a", 200))
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 1 }, "the first line exported")
	f := tl.files[path]
	if f.frontier() == 0 {
		t.Fatal("setup: nothing committed")
	}
	oldInode := f.inode

	// The fd is idle-closed, an earlier hop is still unsaved and a replacement is rotated
	// in.
	_ = f.f.Close()
	f.f = nil
	f.idleClosed = true
	f.hopUnsaved = true
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F new")
	newInode := inodeOfPath(t, path)

	if err := tl.ensureOpen(f); err != nil {
		t.Fatal(err)
	}
	stored, ok := mustOpenPositions(t, posPath).Logs()[path]
	if !ok {
		t.Fatal("the forced hop save wrote no entry for the file")
	}
	if stored.Inode != newInode || stored.Offset != 0 {
		t.Fatalf("persisted {Offset: %d, Inode: %d}, want {0, %d}: a restart would resume the replacement at "+
			"the old incarnation's offset", stored.Offset, stored.Inode, newInode)
	}
	if len(stored.Pending) != 1 || stored.Pending[0].Inode != oldInode {
		t.Fatalf("persisted Pending = %+v, want one entry for the rotated inode %d", stored.Pending, oldInode)
	}
}

// The new file's identity is stored by the sweep that opens it, also when the old one owes
// nothing. Until then the positions name only the old file, and if a crash and a second
// rotation come first, nothing leads to the file in between.
func TestRotationWithNothingOwedIsPersistedBySweep(t *testing.T) {
	for _, gap := range []bool{false, true} {
		t.Run(fmt.Sprintf("path absent for a sweep=%v", gap), func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			posPath := filepath.Join(t.TempDir(), "pos.json")
			exp := &fakeExporter{}
			start := func() *Tailer {
				tl := driveTailer(dir, exp)
				tl.goneGrace = time.Hour
				tl.cfg.Positions = mustOpenPositions(t, posPath)
				tl.scanDir(tl.loadCheckpoints(), true)
				return tl
			}

			tl := start()
			writeLog(t, dir, timeNowCRI()+" stdout F one")
			tl.scanDir(nil, false)
			tl.sweep(ctx, true)
			tl.flush(ctx)
			tl.saveCheckpoints()

			rotateAway(t, dir, 1)
			if gap {
				tl.sweep(ctx, true)
			}
			writeLog(t, dir, timeNowCRI()+" stdout F two")
			tl.sweep(ctx, true)

			// A crash, and a second rotation before the restarted agent looks.
			rotateAway(t, dir, 2)
			writeLog(t, dir, timeNowCRI()+" stdout F three")
			pass(ctx, start(), 3)

			if got, want := exp.get(), []string{"one", "two", "three"}; !slices.Equal(got, want) {
				t.Fatalf("exported %q, want %q", got, want)
			}
		})
	}
}

// A save fsyncs on the one sweep goroutine, so while the positions file cannot be written
// an identity left to save must not cause a save per sweep, let alone one per file.
func TestUnsavedIdentitiesDoNotRetryAFailingStore(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permissions cannot make a write fail")
	}
	const files = 20
	dir, posDir, ctx := t.TempDir(), t.TempDir(), context.Background()
	path := func(i int) string {
		return filepath.Join(dir, fmt.Sprintf("web-%d_prod_app-%064d.log", i, i))
	}
	line := func(i int, body string) { writeLines(t, path(i), timeNowCRI()+" stdout F "+body) }
	seq := 0
	rotateAll := func() {
		seq++
		for i := range files {
			if err := os.Rename(path(i), fmt.Sprintf("%s.%d", path(i), seq)); err != nil {
				t.Fatal(err)
			}
			line(i, "fresh")
		}
	}

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, filepath.Join(posDir, "pos.json"))
	tl.scanDir(tl.loadCheckpoints(), true)
	for i := range files {
		line(i, "first")
	}
	tl.scanDir(nil, false)
	settle := func() {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	settle()
	tl.saveCheckpoints()
	if err := os.Chmod(posDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(posDir, 0o755) })
	failedSaves := func(what string, atMost int, do func()) {
		t.Helper()
		before := obs.PositionsSaveErrors.Value()
		do()
		if got := obs.PositionsSaveErrors.Value() - before; got > float64(atMost) {
			t.Errorf("%s tried %v saves, want at most %d", what, got, atMost)
		}
	}

	failedSaves("a sweep with clean rotations", 1, func() { rotateAll(); settle() })
	if len(tl.files) != files || !tl.positionsOutage.Failing() {
		t.Fatalf("setup: %d files, failing=%v", len(tl.files), tl.positionsOutage.Failing())
	}
	failedSaves("ten quiet sweeps", 0, func() {
		for range 10 {
			settle()
		}
	})
	failedSaves("a second sweep with clean rotations", 0, func() { rotateAll(); settle() })
	failedSaves("a sweep whose rotations owe lines", 1, func() {
		for i := range files {
			line(i, "owed")
		}
		rotateAll()
		settle()
	})

	// The identities are still to be saved, and the next save that works does it.
	if err := os.Chmod(posDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tl.lastCheckpoint = time.Time{}
	tl.housekeeping(ctx)
	stored := mustOpenPositions(t, filepath.Join(posDir, "pos.json")).Logs()
	for i := range files {
		if got, want := stored[path(i)].Inode, inodeOfPath(t, path(i)); got != want {
			t.Errorf("file %d is stored with inode %d, want %d", i, got, want)
		}
	}
}

// The entry of a path that is gone at a restart is dropped, so nothing will ever read
// what it still owed. A pod deleted while the agent was down must not look like a loss.
func TestEntryDroppedAtRestartCountsWhatItOwed(t *testing.T) {
	remove := func(t *testing.T, dir string) {
		if err := os.RemoveAll(filepath.Join(dir, logName)); err != nil {
			t.Fatal(err)
		}
		rotated, err := filepath.Glob(filepath.Join(dir, logName) + ".*")
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range rotated {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
	}
	rename := func(t *testing.T, dir string) { rotateAway(t, dir, 9) }
	long := strings.Repeat("x", 2000) // longer than a fingerprint
	for _, tc := range []struct {
		name      string
		delivered []string // before the crash
		owed      []string // read before the crash, not delivered
		rotated   bool     // before anything was exported
		unread    []string // written while the agent is down
		then      func(*testing.T, string)
		want      float64
	}{
		{"renamed with undelivered lines", nil, []string{"one"}, false, nil, rename, 1},
		{"renamed with unread lines", []string{long}, nil, false, []string{"one"}, rename, 1},
		{"renamed with nothing owed", []string{"one"}, nil, false, nil, rename, 0},
		{"deleted with undelivered lines", nil, []string{"one"}, false, nil, remove, 1},
		{"deleted with two files owed", nil, []string{"one"}, true, nil, remove, 2},
		{"deleted with nothing owed", []string{"one"}, nil, false, nil, remove, 0},
		{"deleted without ever a line", nil, nil, false, nil, remove, 0},
		{"no longer selected", nil, []string{"one"}, false, nil, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, ctx := t.TempDir(), context.Background()
			posPath := filepath.Join(t.TempDir(), "pos.json")
			start := func() *Tailer {
				tl := driveTailer(dir, &fakeExporter{})
				tl.cfg.Positions = mustOpenPositions(t, posPath)
				return tl
			}
			write := func(lines []string) {
				for _, l := range lines {
					writeLog(t, dir, timeNowCRI()+" stdout F "+l)
				}
			}

			tl := start()
			tl.scanDir(tl.loadCheckpoints(), true)
			writeLines(t, filepath.Join(dir, logName))
			write(tc.delivered)
			tl.scanDir(nil, false)
			tl.sweep(ctx, true)
			tl.flush(ctx)
			write(tc.owed)
			tl.sweep(ctx, true)
			if tc.rotated {
				rotateAway(t, dir, 1)
				write(tc.owed)
				tl.sweep(ctx, true)
			}
			tl.saveCheckpoints()

			// A crash.
			write(tc.unread)
			if tc.then != nil {
				tc.then(t, dir)
			}
			tl = start()
			if tc.then == nil {
				tl.sources = compileSources([]Source{{Name: "other", Include: []string{filepath.Join(dir, "other*")}}}, dir, false)
			}
			before := obs.LogPrefixLost.Value()
			tl.scanDir(tl.loadCheckpoints(), true)
			tl.scanDir(nil, false)
			if got := obs.LogPrefixLost.Value() - before; got != tc.want {
				t.Errorf("counted %v losses, want %v", got, tc.want)
			}
		})
	}
}

// The offset of an archive counts decompressed bytes, its fingerprint compressed ones.
func TestEntryOfADeliveredArchiveDroppedAtRestartIsNoLoss(t *testing.T) {
	for _, name := range []string{"app.log.gz", "app.archive"} {
		t.Run(name, func(t *testing.T) {
			dir, ctx, exp := t.TempDir(), context.Background(), &fakeExporter{}
			path, posPath := filepath.Join(dir, name), filepath.Join(t.TempDir(), "pos.json")
			start := func() *Tailer {
				tl := newSourceTailer(exp, []Source{{Name: "archives", Include: []string{filepath.Join(dir, "*")}, Compressed: true}}, false)
				tl.cfg.Positions = mustOpenPositions(t, posPath)
				tl.scanDir(tl.loadCheckpoints(), true)
				return tl
			}
			writeGzip(t, path, "one")
			tl := start()
			tl.sweep(ctx, true)
			tl.flush(ctx)
			tl.saveCheckpoints()
			if got := len(exp.get()); got != 1 {
				t.Fatalf("setup: %d lines delivered, want 1", got)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			before := obs.LogPrefixLost.Value()
			start()
			if d := obs.LogPrefixLost.Value() - before; d != 0 {
				t.Errorf("counted %v losses, want 0", d)
			}
		})
	}
}
