// SPDX-License-Identifier: MIT

package tailer

// A positions save marshals the whole document and fsyncs twice on the one goroutine that
// reads every log file, so discoverySaveWindow coalesces a burst of discovery saves. An
// ordinary discovery still saves at once, a deferral is bounded, and rotation saves never
// wait: a restart cannot reconstruct a missing hop.

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// storedPending reads the file from scratch: the in-process store does not show what a
// crash would leave.
func storedPending(t *testing.T, posPath, logPath string) int {
	t.Helper()
	s, err := positions.Open(posPath)
	if err != nil {
		t.Fatal(err)
	}
	return len(s.Logs()[logPath].Pending)
}

func storedHas(t *testing.T, posPath, logPath string) bool {
	t.Helper()
	s, err := positions.Open(posPath)
	if err != nil {
		t.Fatal(err)
	}
	_, ok := s.Logs()[logPath]
	return ok
}

// Rotation saves must not go through the discovery window. initFile can reconstruct one
// unsaved hop, but nothing on disk names the intermediate inode of a second, so a crash
// would lose its tail.
func TestARotationHopIsPersistedInsideTheDiscoveryCoalescingWindow(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	posPath := filepath.Join(t.TempDir(), "pos.json")

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true) // empty dir: what follows is NEW
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false) // a discovery save, which opens the window
	tl.sweep(ctx, true)
	f, ok := tl.files[path]
	if !ok {
		t.Fatal("setup: file not discovered")
	}
	if time.Since(tl.lastCheckpoint) >= discoverySaveWindow {
		t.Fatalf("setup: the discovery save is already %v old, so this test is not exercising the window",
			time.Since(tl.lastCheckpoint))
	}

	// The first hop is recoverable and may wait for the sweep's closing save.
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F two")
	tl.reopen(ctx, f, true, true)
	tl.sweep(ctx, true)
	saved := storedPending(t, posPath, path)
	if saved == 0 {
		t.Fatal("setup: the sweep did not persist the first hop")
	}

	// The second hop must be on disk as soon as it is recorded.
	tl.reopen(ctx, f, true, true)
	tl.ingestChunk(ctx, f, []byte(timeNowCRI()+" stdout F three\n"), true)
	tl.reopen(ctx, f, true, true)
	if time.Since(tl.lastCheckpoint) >= discoverySaveWindow {
		t.Fatal("the hops took longer than the coalescing window; the test proves nothing")
	}
	if got := storedPending(t, posPath, path); got <= saved {
		t.Fatalf("two unsaved hops of one file left only %d pending on disk (was %d) while a discovery "+
			"save was fresh: the rotation saves have been folded into the discovery coalescing window, "+
			"and the intermediate inode a crash cannot reconstruct is gone", got, saved)
	}
}

// Outside a burst a discovery saves synchronously.
func TestAnOrdinaryDiscoveryIsStillPersistedImmediately(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	posPath := filepath.Join(t.TempDir(), "pos.json")

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true)
	// Outside the window, whatever the startup scan left here.
	tl.lastCheckpoint = time.Now().Add(-discoverySaveWindow)

	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	if !storedHas(t, posPath, path) {
		t.Fatal("a discovery outside the coalescing window was not persisted synchronously: every " +
			"ordinary discovery must still reach disk before the next thing can happen to the file")
	}
	if tl.discoveryUnsaved {
		t.Fatal("the discovery is still marked unsaved after a synchronous save")
	}
}

// Inside the window the save is deferred, and the housekeeping that follows every sweep
// bounds the deferral.
func TestADiscoveryBurstCoalescesAndIsFlushedByHousekeeping(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	posPath := filepath.Join(t.TempDir(), "pos.json")
	second := filepath.Join(dir, "pod2_ns1_app-fedcba9876543210.log")

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false) // saves at once and stamps lastCheckpoint
	if !storedHas(t, posPath, filepath.Join(dir, logName)) {
		t.Fatal("setup: the first discovery was not persisted")
	}

	// A second file while the first save is fresh.
	writeLines(t, second, timeNowCRI()+" stdout F two")
	tl.scanDir(nil, false)
	if _, ok := tl.files[second]; !ok {
		t.Fatal("setup: the second file was not discovered")
	}
	if storedHas(t, posPath, second) {
		t.Fatal("a discovery arriving inside the coalescing window was written anyway: a rolling " +
			"update pays one whole-node stall per new container log file")
	}
	if !tl.discoveryUnsaved {
		t.Fatal("a deferred discovery did not arm the flush flag, so nothing will ever write it")
	}

	// Housekeeping must not write before the window has elapsed either.
	tl.housekeeping(ctx)
	if storedHas(t, posPath, second) {
		t.Fatal("housekeeping flushed a deferred discovery before its window elapsed")
	}

	// Once it has, the next housekeeping writes.
	tl.lastCheckpoint = time.Now().Add(-discoverySaveWindow)
	tl.housekeeping(ctx)
	if !storedHas(t, posPath, second) {
		t.Fatalf("a coalesced discovery was never flushed: it would wait for the 10-second cadence, "+
			"which is what the immediate save exists to avoid (files on disk: %v)", storedPaths(t, posPath))
	}
	if tl.discoveryUnsaved {
		t.Fatal("the flush flag survived a successful save, so every later housekeeping pass re-saves")
	}
}

func storedPaths(t *testing.T, posPath string) []string {
	t.Helper()
	s, err := positions.Open(posPath)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for p := range s.Logs() {
		out = append(out, filepath.Base(p))
	}
	return out
}

// A deferred discovery stays armed until a save succeeds. While the store fails it must
// retry at the 10-second cadence, not every window, which would inflate
// kubescrape_positions_save_errors_total.
func TestAFailingStoreDoesNotRetryTheDeferredDiscoveryEveryWindow(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permissions cannot make a write fail")
	}
	dir := t.TempDir()
	posDir := t.TempDir()
	ctx := context.Background()

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, filepath.Join(posDir, "pos.json"))
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")

	if err := os.Chmod(posDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(posDir, 0o755) })
	tl.scanDir(nil, false) // discovers, saves, fails
	if !tl.positionsOutage.Failing() {
		t.Fatal("setup: the save into a read-only directory did not fail")
	}
	if !tl.discoveryUnsaved {
		t.Fatal("a failed save cleared the discovery flag, so the entry is lost until the next discovery")
	}

	before := obs.PositionsSaveErrors.Value()
	tl.lastCheckpoint = time.Now().Add(-discoverySaveWindow)
	for range 5 {
		tl.housekeeping(ctx)
	}
	if got := obs.PositionsSaveErrors.Value() - before; got != 0 {
		t.Fatalf("%v further save attempts inside the window while the store was failing: a persisting "+
			"read-only mount becomes a syscall storm on the sweep goroutine and a counter rate two "+
			"orders of magnitude above the condition", got)
	}

	// Recovery: the next cadence save writes it.
	if err := os.Chmod(posDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tl.saveCheckpoints()
	if tl.discoveryUnsaved || tl.positionsOutage.Failing() {
		t.Fatal("the successful save did not clear the deferred discovery")
	}
	if !storedHas(t, filepath.Join(posDir, "pos.json"), filepath.Join(dir, logName)) {
		t.Fatal("the deferred discovery never reached disk after the store recovered")
	}
}

// Run's shutdown save is unconditional, so a deferral cannot lose an entry on a graceful
// stop.
func TestShutdownAlwaysSavesADeferredDiscovery(t *testing.T) {
	dir := t.TempDir()
	posPath := filepath.Join(t.TempDir(), "pos.json")
	path := filepath.Join(dir, logName)

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")

	// Pretend a save just happened, to force the deferral.
	tl.lastCheckpoint = time.Now()
	tl.scanDir(nil, false)
	if storedHas(t, posPath, path) {
		t.Fatal("setup: the discovery was not deferred")
	}
	// The save the shutdown branch performs.
	tl.saveCheckpoints()
	if !storedHas(t, posPath, path) {
		t.Fatal("the final save skipped a deferred discovery; a graceful stop must persist everything " +
			"the coalescing window is still holding")
	}
	_ = os.Remove(posPath)
}
