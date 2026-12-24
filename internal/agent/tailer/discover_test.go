// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestPreexistingFileStartsAtEnd(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, "2026-07-05T09:59:59Z stdout F history")

	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F fresh")
	testsupport.WaitFor(t, "fresh record", func() bool { return len(exp.get()) == 1 })
	if exp.get()[0] != "fresh" {
		t.Fatalf("records = %v", exp.get())
	}
}

func TestWatchDeliversWithoutPolling(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.Watch = true
	tl.cfg.PollInterval = time.Hour // events must carry everything
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F via-events")
	testsupport.WaitFor(t, "event-driven record", func() bool { return len(exp.get()) == 1 })

	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F more-events")
	testsupport.WaitFor(t, "second event-driven record", func() bool { return len(exp.get()) == 2 })
}

func TestParseFileName(t *testing.T) {
	id, ns, ok := parseFileName("mypod_myns_app-abc123.log")
	if !ok || id != "abc123" || ns != "myns" {
		t.Fatalf("id=%q ns=%q ok=%v", id, ns, ok)
	}
	for _, bad := range []string{"noext", "nodash.log", "trailing-.log"} {
		if _, _, ok := parseFileName(bad); ok {
			t.Errorf("parseFileName(%q) should fail", bad)
		}
	}
}

// A file in an excluded namespace is never tracked, and the decision is counted. The
// sibling file proves that the scan and the read ran.
func TestExcludeNamespaces(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.ExcludeNamespaces = []string{"ns1"}
	tl.scanDir(tl.loadCheckpoints(), true)

	excluded := filepath.Join(dir, logName) // pod1_ns1_app-<id>.log
	included := filepath.Join(dir, "pod1_ns2_app-fedcba9876543210.log")
	before := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value()
	writeLines(t, excluded, "2026-07-05T10:00:00Z stdout F excluded")
	writeLines(t, included, "2026-07-05T10:00:00Z stdout F included")
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "included") }, "the non-excluded sibling's record")

	if _, tracked := tl.files[excluded]; tracked {
		t.Fatal("a file in an excluded namespace is tracked")
	}
	if _, tracked := tl.files[included]; !tracked {
		t.Fatal("positive control: the non-excluded sibling is not tracked")
	}
	if got := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value() - before; got != 1 {
		t.Fatalf("%s moved by %v, want exactly 1 (once per file, not per pass)", skipExcludedNS, got)
	}
	if got := exp.get(); slices.Contains(got, "excluded") {
		t.Fatalf("excluded namespace produced records: %v", got)
	}
}

// "auto": with entries in the checkpoint store, a file unknown at startup appeared while
// the agent was down, so it is read from the start.
func TestUnknownFileAutoReadsFromStart(t *testing.T) {
	dir := t.TempDir()
	chk := filepath.Join(t.TempDir(), "chk")

	// The first run stores an entry for one file.
	exp1 := &fakeExporter{}
	tl1 := newTestTailer(dir, chk, exp1)
	stop1 := startTailer(t, tl1)
	writeLog(t, dir, timeNowCRI()+" stdout F first-run")
	testsupport.WaitFor(t, "first run exported", func() bool { return len(exp1.get()) >= 1 })
	stop1()

	// While the agent is down a new file appears.
	otherName := "pod2_ns1_app-fedcba9876543210.log"
	other := filepath.Join(dir, otherName)
	if err := os.WriteFile(other, []byte(timeNowCRI()+" stdout F while-down\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, chk, exp2)
	stop2 := startTailer(t, tl2)
	defer stop2()
	testsupport.WaitFor(t, "content written while down is shipped", func() bool {
		return slices.Contains(exp2.get(), "while-down")
	})
}

// A listing between a rotation's rename and recreate marks the live file gone. The next
// listing must unmark it, or the sweep drops the file with its state and checkpoint.
func TestListingDuringRotationDoesNotDropFile(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	ctx := context.Background()

	tl.scanDir(nil, true) // initial scan: empty dir
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	path := filepath.Join(dir, logName)
	rotateAway(t, dir, 1)
	tl.scanDir(nil, false) // listing in the absent window: marks gone
	writeLog(t, dir, timeNowCRI()+" stdout F two")
	tl.scanDir(nil, false) // path is back: must clear gone

	tl.sweep(ctx, true)
	if _, ok := tl.files[path]; !ok {
		t.Fatal("file dropped after a listing raced the rename+recreate rotation")
	}
	tl.sweep(ctx, true) // reopen marked the file dirty; read the new inode
	tl.flush(ctx)
	got := exp.get()
	if len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("expected [one two] across the rotation, got %v", got)
	}
}

// As above, but no listing runs before the sweep: the sweep must stat the path itself and
// keep the file.
func TestGoneFileBackBeforeSweepSurvives(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	ctx := context.Background()

	tl.scanDir(nil, true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	path := filepath.Join(dir, logName)
	rotateAway(t, dir, 1)
	tl.scanDir(nil, false) // marks gone
	writeLog(t, dir, timeNowCRI()+" stdout F two")

	tl.sweep(ctx, true) // no listing between recreate and sweep
	if _, ok := tl.files[path]; !ok {
		t.Fatal("sweep dropped a file whose path was alive again")
	}
	tl.sweep(ctx, true) // reads the new inode
	tl.flush(ctx)
	got := exp.get()
	if len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("expected [one two] across the rotation, got %v", got)
	}

	// A deleted file is still dropped.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	if _, ok := tl.files[path]; ok {
		t.Fatal("genuinely deleted file was not dropped")
	}
}

// Dropping one of two files sharing a target dir keeps the watch, dropping both removes
// it. A discovery dir's watch is never removed: without events a rotation storm loses
// segments.
func TestUnwatchTargetRefcountAndScanDirInvariant(t *testing.T) {
	dir := t.TempDir()
	targetDir := filepath.Join(dir, "pods")
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"a.log", "b.log"} {
		if err := os.WriteFile(filepath.Join(targetDir, n), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	tl := driveTailer(dir, &fakeExporter{})
	tl.watcher = w
	tl.watchRefs = map[string]int{}
	tl.scanDirs = map[string]struct{}{}

	fa := &file{path: filepath.Join(targetDir, "a.log")}
	fb := &file{path: filepath.Join(targetDir, "b.log")}
	tl.watchTarget(fa)
	tl.watchTarget(fb)
	resolved := fa.targetDir // EvalSymlinks may canonicalize
	if resolved == "" || tl.watchRefs[resolved] != 2 {
		t.Fatalf("refs = %v, want 2 on %q", tl.watchRefs, resolved)
	}
	if !slices.Contains(w.WatchList(), resolved) {
		t.Fatalf("target dir not watched: %v", w.WatchList())
	}

	tl.unwatchTarget(fa)
	if tl.watchRefs[resolved] != 1 || !slices.Contains(w.WatchList(), resolved) {
		t.Fatalf("watch dropped with a file still registered: refs=%v list=%v", tl.watchRefs, w.WatchList())
	}
	tl.unwatchTarget(fb)
	if _, ok := tl.watchRefs[resolved]; ok {
		t.Fatalf("refs not cleaned: %v", tl.watchRefs)
	}
	if slices.Contains(w.WatchList(), resolved) {
		t.Fatalf("non-scan dir watch not removed: %v", w.WatchList())
	}
	if len(tl.byTargetDir) != 0 {
		t.Fatalf("byTargetDir not cleaned: %v", tl.byTargetDir)
	}

	// A discovery dir keeps its watch at refcount 0.
	tl.scanDirs[resolved] = struct{}{}
	tl.watchTarget(fa)
	tl.unwatchTarget(fa)
	if !slices.Contains(w.WatchList(), resolved) {
		t.Fatalf("SCAN-DIR INVARIANT BROKEN: discovery dir unwatched at refcount 0: %v", w.WatchList())
	}
}

// Opening or reading a FIFO blocks, which would wedge the one sweep goroutine.
func TestFIFOIsNeverTracked(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.log")},
	}}, false)

	tl.scanDir(tl.loadCheckpoints(), true) // files created later are new
	fifo := filepath.Join(dir, "pipe.log")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	writeLines(t, filepath.Join(dir, "real.log"), "hello")
	tl.scanDir(nil, false)
	done := make(chan struct{})
	go func() {
		tl.sweep(ctx, true) // would block on a tracked FIFO
		tl.flush(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("sweep wedged (FIFO opened)")
	}
	if _, tracked := tl.files[fifo]; tracked {
		t.Fatal("FIFO tracked")
	}
	if !slices.Contains(exp.get(), "hello") {
		t.Fatalf("regular file not exported alongside the FIFO: %v", exp.get())
	}
}

// The containerd source claims an excluded file, so a later catch-all source cannot tail
// it into a feedback loop.
func TestExcludedNamespaceNotResurrectedByLaterSource(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{
		{Name: "containers", Include: []string{filepath.Join(dir, "*.log")}, Containerd: true},
		{Name: "catchall", Include: []string{filepath.Join(dir, "*.log")}},
	}, false)
	tl.cfg.ExcludeNamespaces = []string{"ns1"}

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F feedback-loop") // pod1_ns1_...
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	if f, tracked := tl.files[filepath.Join(dir, logName)]; tracked {
		t.Fatalf("excluded file tracked by source %q", f.source.name)
	}
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("excluded namespace exported via catch-all: %v", got)
	}
}

// A source's own excludeNamespaces is a prohibition too: the denied file is claimed and
// skipped.
func TestSourceExcludedNamespaceNotResurrectedByLaterSource(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{
		{
			Name:              "containers",
			Include:           []string{filepath.Join(dir, "*.log")},
			Containerd:        true,
			ExcludeNamespaces: []string{"ns*"}, // logName is pod1_ns1_app-<id>.log
		},
		{Name: "catchall", Include: []string{filepath.Join(dir, "*.log")}},
	}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F feedback-loop")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	if f, tracked := tl.files[filepath.Join(dir, logName)]; tracked {
		t.Fatalf("source-excluded file tracked by source %q", f.source.name)
	}
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("source-excluded namespace exported via catch-all: %v", got)
	}
}

// An allowlist miss is routing, not prohibition: the file stays unclaimed for a later
// source.
func TestSourceAllowlistMissFallsThroughToLaterSource(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{
		{
			Name:       "prod-only",
			Include:    []string{filepath.Join(dir, "*.log")},
			Containerd: true,
			Namespaces: []string{"prod"}, // logName's namespace is ns1
		},
		{Name: "catchall", Include: []string{filepath.Join(dir, "*.log")}, Containerd: true},
	}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F routed")
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "routed") },
		"the allowlist-missed file collected by the later source")

	f := tl.files[filepath.Join(dir, logName)]
	if f == nil || f.source.name != "catchall" {
		t.Fatalf("file claimed by %v, want the later catchall source", f)
	}
}

// The first matching source claims the file and supplies its attributes.
func TestFirstMatchingSourceClaimsFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{
		{Name: "first", Include: []string{filepath.Join(dir, "*.log")}, Attributes: map[string]string{"who": "first"}},
		{Name: "second", Include: []string{filepath.Join(dir, "*.log")}, Attributes: map[string]string{"who": "second"}},
	}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, "app.log")
	writeLines(t, path, "hello")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	f := tl.files[path]
	if f == nil || f.source.name != "first" {
		t.Fatalf("file claimed by %q, want first", f.source.name)
	}
	if len(tl.files) != 1 {
		t.Fatalf("tracked files = %d, want 1", len(tl.files))
	}
	if !slices.Contains(exp.get(), "hello") {
		t.Fatal("record not exported")
	}
	exp.mu.Lock()
	who, okAttr := exp.resAttrs["who"]
	exp.mu.Unlock()
	if !okAttr || who != "first" {
		t.Fatalf("resource who = %v, want first", who)
	}
}

// The production layout: the watched dir holds symlinks into other directories. Events
// fire in the target dir, and a retarget must hand the watch over.
func TestSymlinkTargetDirEventsAndRetarget(t *testing.T) {
	linkDir := t.TempDir()
	dirB := t.TempDir()
	dirC := t.TempDir()
	exp := &fakeExporter{}
	tl := New(Config{
		Dir:           linkDir,
		Watch:         true,
		PollInterval:  time.Hour, // only events may drive delivery
		FlushInterval: 30 * time.Millisecond,
		BatchSize:     1000,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	tl.statusEvery = 0 // publish every sweep: the test waits on ReadPos
	stop := startTailer(t, tl)
	defer stop()

	target := filepath.Join(dirB, "0.log")
	writeLines(t, target, "") // exists before the link
	link := filepath.Join(linkDir, logName)
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	// (a) an append in the target dir, once it is watched: opening the file registers
	// the watch before the first read.
	testsupport.WaitFor(t, "the linked file read to its end", func() bool {
		fs := tl.Status()
		return len(fs) == 1 && fs[0].ReadPos == int64(len("\n"))
	})
	writeLines(t, target, "2026-07-05T10:00:00Z stdout F via-target-watch")
	testsupport.WaitFor(t, "append in the symlink target dir delivered by watch", func() bool { return slices.Contains(exp.get(), "via-target-watch") })

	// (b) the symlink is pointed into a new directory.
	if err := os.Rename(target, target+".1"); err != nil {
		t.Fatal(err)
	}
	newTarget := filepath.Join(dirC, "0.log")
	writeLines(t, newTarget, "2026-07-05T10:00:01Z stdout F via-new-dir")
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(newTarget, link); err != nil {
		t.Fatal(err)
	}
	// The retarget takes several sweeps and only events schedule them, so nudge with
	// events in the watched dir.
	deadline := time.Now().Add(5 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if slices.Contains(exp.get(), "via-new-dir") {
			return
		}
		nudge := filepath.Join(linkDir, "nudge")
		if err := os.WriteFile(nudge, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(nudge)
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("retargeted symlink never delivered from the new target dir: %v", exp.get())
}

// A transient stat failure must not mark a tracked file gone: its checkpoint would be
// deleted and the whole file read again.
func TestScanDirTransientStatFailureKeepsFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.log")},
	}}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, "app.log")
	writeLines(t, path, "committed-line")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil || !slices.Contains(exp.get(), "committed-line") {
		t.Fatal("precondition: file not shipped")
	}
	committed := f.frontier()

	// A symlink loop fails stat with ELOOP while the glob still lists the name.
	if err := os.Rename(path, path+".save"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	if f.gone {
		t.Fatal("transient stat failure marked a tracked file gone")
	}
	if _, tracked := tl.files[path]; !tracked || f.frontier() != committed {
		t.Fatalf("file dropped or checkpoint reset (tracked=%v committed=%d)", tracked, f.frontier())
	}
}

// A failed glob proves nothing about absent files, so that scan detects no gone files. It
// warns once, not per sweep.
func TestGlobFailureSuppressesGoneDetection(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.log")},
	}}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, "app.log")
	writeLines(t, path, "hello")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil {
		t.Fatal("file not tracked")
	}

	good := tl.sources
	tl.sources = []*compiledSource{{name: "broken", include: []string{"/tmp/["}}}
	tl.scanDir(nil, false)
	if f.gone {
		t.Fatal("failed glob marked tracked files gone")
	}
	if !tl.warnedListing {
		t.Fatal("glob failure not flagged for the warn-once")
	}

	// A good listing resets the warning and detects gone files again.
	tl.sources = good
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	if tl.warnedListing {
		t.Fatal("warn-once not reset by a good listing")
	}
	if !f.gone {
		t.Fatal("gone-detection did not resume after the good listing")
	}
}

// A tracked path replaced by a FIFO must not be reopened: the open blocks until there is a
// writer and wedges the one sweep goroutine.
func TestTrackedPathReplacedByFifoDoesNotWedgeSweep(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F before-fifo")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // fd held

	path := filepath.Join(dir, logName)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0o644); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 {
			tl.scanDir(nil, false)
			tl.sweep(ctx, true)
			tl.flush(ctx)
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("sweep wedged opening the FIFO")
	}
	if got := exp.get(); !slices.Contains(got, "before-fifo") {
		t.Fatalf("old inode's lines lost: %q", got)
	}
	if _, tracked := tl.files[path]; tracked {
		t.Fatal("the FIFO impostor was tracked")
	}
}

// The kernel drops a watch when its directory is deleted, with no event to key on. So
// retryScanWatches must re-register unconditionally, or a recreated dir falls back to
// polling.
func TestScanWatchRecoveredAfterDirRecreation(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "logs")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	tl := driveTailer(dir, &fakeExporter{})
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Skipf("fsnotify unavailable: %v", err)
	}
	defer func() { _ = w.Close() }()
	go func() { // drain so the watcher's event goroutine never blocks
		for range w.Events {
		}
	}()
	go func() {
		for range w.Errors {
		}
	}()
	tl.watcher = w
	tl.watchRefs = map[string]int{}
	tl.watchedScan = map[string]struct{}{}
	if err := w.Add(dir); err != nil {
		t.Fatal(err)
	}
	tl.watchedScan[dir] = struct{}{}

	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "fsnotify dropping the deleted dir's watch", func() bool { return !slices.Contains(w.WatchList(), dir) })
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	tl.retryScanWatches()
	if !slices.Contains(w.WatchList(), dir) {
		t.Fatal("recreated discovery dir left unwatched: discovery degraded to poll cadence")
	}
}

// A path the glob listed can vanish before the stat when a rotation is caught mid-scan.
// That ENOENT does not prove absence: pruning the checkpoint entry would lose the offset
// and the Pending segments.
func TestGlobListedButVanishedPathIsUnprovenAbsence(t *testing.T) {
	dir := t.TempDir()
	tl := driveTailer(dir, &fakeExporter{})
	tl.scanDir(tl.loadCheckpoints(), true)

	ghost := filepath.Join(dir, "ghost_ns1_app-ffffffff.log")
	sets := scanSets{seen: map[string]struct{}{}, unproven: map[string]struct{}{}}
	if tl.claimPath(tl.sources[0], ghost, &sets) {
		t.Fatal("a vanished path must not be tracked")
	}
	if _, ok := sets.unproven[ghost]; !ok {
		t.Fatal("glob-listed-but-ENOENT path not marked unproven: this scan would prune its checkpoint entry")
	}
	if _, ok := sets.seen[ghost]; ok {
		t.Fatal("an unstattable path must not count as PRESENT: that suppresses gone-marking of a tracked file")
	}
}

// The glob lists a dangling symlink forever, so sparing its checkpoint must not also
// suppress gone-marking: the file would hold its fd and the unlinked inode's disk space
// for the process lifetime. The tracked file goes; the unconsumed entry stays.
func TestDanglingSymlinkGoesWhileItsCheckpointStays(t *testing.T) {
	dir := t.TempDir()
	targets := t.TempDir()

	target := filepath.Join(targets, "0.log")
	writeLines(t, target, timeNowCRI()+" stdout F hello")
	link := filepath.Join(dir, logName)
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	tl := driveTailer(dir, &fakeExporter{})
	tl.scanDir(tl.loadCheckpoints(), true)
	f, ok := tl.files[link]
	if !ok {
		t.Fatal("setup: the symlinked container log was not discovered")
	}
	if f.f != nil {
		t.Fatal("setup: this fixture never sweeps, so discovery must be the only gone-detector")
	}

	// Dangling too, but untracked and with a stored offset.
	ghostTarget := filepath.Join(targets, "1.log")
	ghost := filepath.Join(dir, "other_ns1_app-ffffffffffffffff.log")
	writeLines(t, ghostTarget, "x")
	if err := os.Symlink(ghostTarget, ghost); err != nil {
		t.Fatal(err)
	}
	tl.checkpoints = map[string]checkpoint{ghost: {Offset: 7, Inode: 42}}

	// The symlinks stay, so the glob keeps listing both paths.
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(ghostTarget); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)

	if !f.gone {
		t.Fatal("a permanently dangling symlink was not marked gone: its fd, its unlinked inode, " +
			"its files-map entry and its checkpoint entry pin for the process lifetime")
	}
	if _, ok := tl.checkpoints[ghost]; !ok {
		t.Fatal("an unstattable path's stored offset was pruned: a recreated path would read from " +
			"zero and its Pending prefixes — the only route back to a rotated inode's tail — are gone")
	}
}

// Discovery skips the stat of an open tracked file because the sweep does it. That is only
// sound while the sweep's own ENOENT marks the file gone.
func TestVanishedPathOfAnOpenFileIsReleased(t *testing.T) {
	dir := t.TempDir()
	targets := t.TempDir()
	ctx := context.Background()

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true) // empty dir: what follows is NEW, not history

	target := filepath.Join(targets, "0.log")
	writeLines(t, target, timeNowCRI()+" stdout F hello")
	link := filepath.Join(dir, logName)
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "hello") },
		"the symlinked log being read")
	if f := tl.files[link]; f == nil || f.f == nil {
		t.Fatal("setup: the file must be tracked with an open fd")
	}

	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool { _, ok := tl.files[link]; return !ok },
		"the file whose path stopped resolving being drained and released")
}

// Archives never replay segments, so a Pending entry restored onto one would be owed
// forever. This happens when a path is later matched by a `compressed: true` source.
func TestCompressedFileRestoresNoPendingSegments(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, "app.log.gz")
	writeGzip(t, path, "arc-one", "arc-two")

	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: 424242, From: 0, To: 100}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)

	f, ok := tl.files[path]
	if !ok {
		t.Fatal("setup: the archive was not discovered")
	}
	if n := len(f.segments); n != 0 {
		t.Fatalf("a compressed file restored %d Pending segment(s) nothing will ever feed: "+
			"settledGone can never fire and the stale list is rewritten on every save", n)
	}
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "arc-one") },
		"the archive still being read")
}

// A listing and the sweep's own stat can both withdraw a gone verdict, and both must clear
// all of it (file.resurrect). A leftover goneEnd measures the new stream against the old
// one's end.
func TestBothResurrectPathsWithdrawTheWholeGoneVerdict(t *testing.T) {
	for _, tc := range []struct {
		name string
		// withdraw drives the path that must clear the verdict; the file is on disk.
		withdraw func(tl *Tailer, f *file)
	}{
		{"listing (claimPath)", func(tl *Tailer, _ *file) { tl.scanDir(nil, false) }},
		{"sweep's stat of a gone file", func(tl *Tailer, _ *file) { tl.sweep(context.Background(), true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			exp := &fakeExporter{}
			tl := newTestTailer(dir, "", exp)
			writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
			tl.scanDir(tl.loadCheckpoints(), true)
			f := tl.files[filepath.Join(dir, logName)]
			if f == nil {
				t.Fatal("setup: file not tracked")
			}

			f.gone = true
			f.goneEnd = 12345
			f.goneStalledSince = time.Now().Add(-time.Hour)

			tc.withdraw(tl, f)

			if f.gone {
				t.Fatal("gone not cleared for a path that is back on disk")
			}
			if f.goneEnd != 0 {
				t.Fatalf("goneEnd = %d, want 0: it pins the PREVIOUS incarnation's EOF, and the live "+
					"file's offsets are measured against it forever (settledGone never fires)", f.goneEnd)
			}
			if !f.goneStalledSince.IsZero() {
				t.Fatalf("goneStalledSince = %v, want the zero time: a later gone episode reads the stale "+
					"stamp as an already-spent budget and gives up on sight", f.goneStalledSince)
			}
		})
	}
}

// Discovery consumes the stored position. A dangling symlink's entry is spared by the
// scan-time prune, so applying it a second time would skip the new file's first bytes
// (inode reused) or count a loss that never happened.
func TestDiscoveryConsumesTheStoredCheckpoint(t *testing.T) {
	dir := t.TempDir()
	targets := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	link := filepath.Join(dir, logName)

	// Fully shipped before this run started.
	target := filepath.Join(targets, "0.log")
	// Equal-length timestamps, so the stale offset lands on a line boundary of the
	// replacement.
	writeLines(t, target, "2026-07-05T10:00:00Z stdout F old-one", "2026-07-05T10:00:01Z stdout F old-two")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(link)
	if err != nil {
		t.Fatal(err)
	}
	if err := pos.SetLogsOwned(map[string]positions.LogPos{link: {
		Offset: st.Size(), Inode: inodeOfPath(t, link),
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("setup: a fully shipped file re-delivered %v", got)
	}

	// The symlink stays, so the prune spares its consumed entry.
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool { _, tracked := tl.files[link]; return !tracked },
		"the file whose path stopped resolving being released")

	// The same line lengths: the old offset would land just past the first two lines.
	prefixBefore := obs.LogPrefixLost.Value()
	writeLines(t, target,
		"2026-07-05T11:00:00Z stdout F new-one",
		"2026-07-05T11:00:01Z stdout F new-two",
		"2026-07-05T11:00:02Z stdout F new-three")
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "new-three") },
		"the recreated file being read")

	for _, want := range []string{"new-one", "new-two"} {
		if got := exp.get(); !slices.Contains(got, want) {
			t.Fatalf("the recreated file's line %q was skipped as if shipped: exported %v "+
				"(a consumed checkpoint entry was applied a second time)", want, got)
		}
	}
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: a recreated path re-initialised from its predecessor's "+
			"identity synthesizes a rotated segment for an incarnation that never rotated", got, prefixBefore)
	}
}
