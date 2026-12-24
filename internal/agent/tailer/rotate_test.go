// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestMultilineJoinsAcrossRotation(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, nil)
	holdAcrossRotation(tl)
	stop := startTailer(t, tl)
	defer stop()

	path := filepath.Join(dir, logName)
	// Warm up so the file is open: its fd survives the rename below.
	writeLog(t, dir, timeNowCRI()+" stdout F first")
	testsupport.WaitFor(t, "warmup record", func() bool { return len(exp.get()) == 1 })

	// The trace begins in this inode and continues in the next.
	start, rest := panicLines()
	writeLines(t, path, start...)
	rotateAway(t, dir, 1)
	writeLines(t, path, rest...)

	testsupport.WaitFor(t, "the line after the trace", func() bool { return hasRecord(exp.get(), "normal line") })
	if j, n := panicRecords(exp); j != 1 || n != 1 {
		t.Fatalf("panic joined=%d count=%d (want 1/1 — not split): %q", j, n, exp.get())
	}
}

func TestMultilineRecoversPrefixAfterRestart(t *testing.T) {
	dir := t.TempDir()

	start, rest := panicLines()
	oldPath := filepath.Join(dir, "0.log.rotated")
	writeLines(t, oldPath, start...)
	oldSt, err := os.Stat(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	oldFh, err := os.Open(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	oldFp, err := computeFingerprint(oldFh, min(1024, oldSt.Size()))
	_ = oldFh.Close()
	if err != nil {
		t.Fatal(err)
	}

	writeLines(t, filepath.Join(dir, logName), rest...)

	// The checkpoint a crash would have left: committed 0 on the new inode, with a pending
	// prefix naming the rotated file.
	posPath := filepath.Join(dir, "positions.json")
	seed, _ := positions.Open(posPath)
	if err := seed.SetLogsOwned(map[string]positions.LogPos{
		filepath.Join(dir, logName): {
			Offset: 0, Inode: 0,
			Pending: []positions.Prefix{{
				Inode: inodeOfPath(t, oldPath), FingerprintLen: oldFp.Len, FingerprintHash: oldFp.Hash,
				From: 0, To: oldSt.Size(),
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, mustOpenPositions(t, posPath))
	stop := startTailer(t, tl)
	defer stop()

	testsupport.WaitFor(t, "trace reconstructed from rotated prefix + new inode", func() bool { j, _ := panicRecords(exp); return j == 1 })
	if j, n := panicRecords(exp); j != 1 || n != 1 {
		t.Fatalf("prefix recovery joined=%d count=%d (want 1/1): %q", j, n, exp.get())
	}
}

func TestMultilineJoinsAcrossDoubleRotation(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, nil)
	holdAcrossRotation(tl)
	tl.statusEvery = 0 // publish every sweep: the test waits on ReadPos
	stop := startTailer(t, tl)
	defer stop()

	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F first")
	testsupport.WaitFor(t, "warmup record", func() bool { return len(exp.get()) == 1 })

	// Part A in inode0, B in inode1, C (with the terminator) in inode2.
	a, b, c := panicLines3()
	base := obs.LogRotations.Value()
	writeLines(t, path, a...)
	rotateAway(t, dir, 1)
	writeLines(t, path, b...)
	// The join only works across rotations the tailer observes, so wait until it has read
	// B from inode1 before rotating again.
	testsupport.WaitFor(t, "first rotation observed", func() bool { return obs.LogRotations.Value() >= base+1 })
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "part B read from the second inode", func() bool {
		fs := tl.Status()
		return len(fs) == 1 && fs[0].ReadPos == st.Size()
	})
	rotateAway(t, dir, 2)
	writeLines(t, path, c...)

	testsupport.WaitFor(t, "the line after the trace", func() bool { return hasRecord(exp.get(), "normal line") })
	if j, n := panicRecords(exp); j != 1 || n != 1 {
		t.Fatalf("panic joined=%d count=%d (want 1/1 across two rotations): %q", j, n, exp.get())
	}
}

func TestMultilineRecoversAcrossDoubleRotation(t *testing.T) {
	dir := t.TempDir()
	a, b, c := panicLines3()

	old1 := filepath.Join(dir, "0.log.1")
	old2 := filepath.Join(dir, "0.log.2")
	writeLines(t, old1, a...)
	writeLines(t, old2, b...)
	writeLines(t, filepath.Join(dir, logName), c...) // current inode

	pend := func(path string) positions.Prefix {
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		fh, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		fp, err := computeFingerprint(fh, min(1024, st.Size()))
		_ = fh.Close()
		if err != nil {
			t.Fatal(err)
		}
		return positions.Prefix{Inode: inodeOf(st), FingerprintLen: fp.Len, FingerprintHash: fp.Hash, From: 0, To: st.Size()}
	}

	posPath := filepath.Join(dir, "positions.json")
	seed, _ := positions.Open(posPath)
	if err := seed.SetLogsOwned(map[string]positions.LogPos{
		filepath.Join(dir, logName): {
			// Oldest first, the order they must be replayed in.
			Pending: []positions.Prefix{pend(old1), pend(old2)},
		},
	}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, mustOpenPositions(t, posPath))
	stop := startTailer(t, tl)
	defer stop()

	testsupport.WaitFor(t, "trace reconstructed from two rotated prefixes + new inode", func() bool { j, _ := panicRecords(exp); return j == 1 })
	if j, n := panicRecords(exp); j != 1 || n != 1 {
		t.Fatalf("double-rotation recovery joined=%d count=%d (want 1/1): %q", j, n, exp.get())
	}
}

func TestExportFailureRewinds(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{fail: 3} // one full retry cycle fails
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F precious")
	// The file is rewound and read again, and the next export succeeds.
	testsupport.WaitFor(t, "record after retry", func() bool { return len(exp.get()) == 1 })
	if exp.get()[0] != "precious" {
		t.Fatalf("records = %v", exp.get())
	}
}

func TestRotation(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F before")
	testsupport.WaitFor(t, "pre-rotation record", func() bool { return len(exp.get()) == 1 })

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F after")
	testsupport.WaitFor(t, "post-rotation record", func() bool { return len(exp.get()) == 2 })
	if got := exp.get(); got[1] != "after" {
		t.Fatalf("records = %v", got)
	}
}

func TestRotationDrainsOldFile(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	holdAcrossRotation(tl)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F before")
	testsupport.WaitFor(t, "pre-rotation record", func() bool { return len(exp.get()) == 1 })

	// A late line reaches the renamed file, from a writer that has not reopened yet. It
	// must not be lost.
	path := filepath.Join(dir, logName)
	rotateAway(t, dir, 1)
	old, err := os.OpenFile(path+".1", os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fmt.Fprintln(old, "2026-07-05T10:00:01Z stdout F late")
	_ = old.Close()
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F after")

	testsupport.WaitFor(t, "all records across rotation", func() bool { return len(exp.get()) == 3 })
	got := exp.get()
	if got[1] != "late" || got[2] != "after" {
		t.Fatalf("records = %v", got)
	}
}

func TestDeletionDrainsRemainder(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F first")
	testsupport.WaitFor(t, "first record", func() bool { return len(exp.get()) == 1 })

	// Append and remove back to back: whichever sweep sees it, the final drain must
	// deliver the line.
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F last")
	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "record drained on deletion", func() bool { return len(exp.get()) == 2 })
	if got := exp.get(); got[1] != "last" {
		t.Fatalf("records = %v", got)
	}
}

// A deleted file is drained and then dropped from tracking.
func TestFileDeletionDrainsAndDrops(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, timeNowCRI()+" stdout F before-delete")
	testsupport.WaitFor(t, "first record", func() bool { return len(exp.get()) == 1 })

	// The sweep may not have read this line before the file is removed, so the drop path
	// must drain the fd.
	writeLog(t, dir, timeNowCRI()+" stdout F final-words")
	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "final line drained after deletion", func() bool {
		return slices.Contains(exp.get(), "final-words")
	})

	// The drain adds no duplicates.
	got := exp.get()
	if len(got) != 2 || got[0] != "before-delete" || got[1] != "final-words" {
		t.Fatalf("records = %q", got)
	}
}

// A rename rotation drains the whole unread remainder of the old inode, not a
// byte-budgeted prefix.
func TestRotationDrainsFullBacklog(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, filepath.Join(t.TempDir(), "chk"), exp)
	tl.cfg.MaxBytesPerSweep = 1024 // far below the backlog
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, timeNowCRI()+" stdout F first")
	testsupport.WaitFor(t, "first line exported", func() bool { return len(exp.get()) >= 1 })

	// Far over MaxBytesPerSweep, and rotated before the tailer can catch up.
	var lines []string
	for i := range 120 {
		lines = append(lines, timeNowCRI()+" stdout F backlog-"+strings.Repeat("y", 100)+"-"+strconv.Itoa(i))
	}
	writeLog(t, dir, lines...)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F post-rotate")

	testsupport.WaitFor(t, "all 120 backlog lines exported", func() bool {
		recs := exp.get()
		n := 0
		for _, r := range recs {
			if strings.HasPrefix(r, "backlog-") {
				n++
			}
		}
		return n == 120
	})
}

// A rotation during an outage: the flush after it fails with no fd open for the new inode.
// The rewind must still arm the old inode's segment for replay, or its lines exist nowhere
// once the batch is purged.
func TestRotationDuringOutageKeepsDrainedTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	// A file created after the initial scan is new, so it is read from the top.
	tl.scanDir(tl.loadCheckpoints(), true)

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F precious")
	tl.scanDir(nil, false)

	// exportWithRetry makes 3 attempts per flush, so two flushes fail.
	exp.fail = 6

	tl.sweep(ctx, true) // reads "precious"
	tl.flush(ctx)       // fails and rewinds

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F after")

	tl.sweep(ctx, true) // re-reads "precious" and handles the rotation
	tl.flush(ctx)       // fails with no fd open: the rewind must arm the segment

	if exp.fail != 0 {
		t.Fatalf("test setup: %d failures left unconsumed", exp.fail)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads "after"
	tl.flush(ctx)       // succeeds and retires the segments

	// Every further chance to redeliver.
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	if !slices.Contains(got, "after") {
		t.Fatalf("post-rotation line missing: %v", got)
	}
	if !slices.Contains(got, "precious") {
		t.Fatalf("AT-LEAST-ONCE VIOLATED: pre-rotation line lost; exported = %v", got)
	}
}

// A file deleted during an outage must stay tracked with its fd open until its offsets are
// committed: if the drain's export fails, the unlinked inode is the only copy.
func TestDeletionDuringOutageKeepsDrainedTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F precious")
	tl.scanDir(nil, false)

	exp.fail = 6 // the next two flushes fail (3 attempts each)

	tl.sweep(ctx, true) // reads "precious"
	tl.flush(ctx)       // fails and rewinds

	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // marks the file gone
	tl.sweep(ctx, true)    // drains "precious" from the unlinked fd
	tl.flush(ctx)          // fails: the file and fd must survive this

	if exp.fail != 0 {
		t.Fatalf("test setup: %d failures left unconsumed", exp.fail)
	}
	for range 3 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	if got := exp.get(); !slices.Contains(got, "precious") {
		t.Fatalf("AT-LEAST-ONCE VIOLATED: deleted file's drained tail lost; exported = %v", got)
	}
}

func openFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("/proc unavailable: %v", err)
	}
	return len(ents)
}

// A segment holds its fd until an export succeeds, so an outage spanning many rotations
// must not accumulate them without bound: they use up RLIMIT_NOFILE and keep deleted
// files' disk space from being reclaimed.
func TestCarriedPrefixFdsBounded(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 1 << 20} // the collector stays down
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F line-0")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	base := openFDs(t)
	const rotations = 25
	for i := 1; i <= rotations; i++ {
		rotateAway(t, dir, i)
		writeLog(t, dir, fmt.Sprintf("2026-07-05T10:00:%02dZ stdout F line-%d", i, i))
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx) // fails: nothing commits, so nothing releases
	}

	f := tl.files[path]
	held := 0
	for _, c := range f.segments {
		if c.fd != nil {
			held++
		}
	}
	after := openFDs(t)
	t.Logf("carried segments=%d retained fds=%d, /proc/self/fd: %d -> %d", len(f.segments), held, base, after)
	if held > 4 || after-base > 4 {
		t.Fatalf("FD LEAK: %d rotations during one outage retained %d fds (open fds %d -> %d); "+
			"f.segments is unbounded and its fds are only released on a successful export",
			rotations, held, base, after)
	}
}

// A rotation hop must reach the checkpoint when it happens, not at the periodic save:
// after a crash nothing else leads to the rotated inode.
func TestCarriedHopPersistedAtRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	posPath := filepath.Join(dir, "positions.json")

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, posPath)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F precious")
	tl.scanDir(nil, false)
	exp.mu.Lock()
	exp.fail = 1 << 30 // collector outage
	exp.mu.Unlock()
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails and rewinds

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F second")
	tl.sweep(ctx, true) // re-reads "precious", detects the rotation and records the hop
	// A crash: no shutdown save, no periodic one.

	exp2 := &fakeExporter{}
	tl2 := driveTailer(dir, exp2)
	tl2.cfg.Positions = mustOpenPositions(t, posPath)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	driveUntil(t, ctx, tl2, func() bool {
		got := exp2.get()
		return slices.Contains(got, "precious") && slices.Contains(got, "second")
	}, "rotated tail recovered across crash (hop persisted)")
}

// A rotated-away inode's unterminated last line can never be completed. It is dropped and
// must be counted.
func TestTornFinalLineAtRotationCounted(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, []byte("2026-07-05T10:00:00Z stdout F whole\n2026-07-05T10:00:01Z stdout F torn-fragm"), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	before := obs.LogTornFinalLines.Value()
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F next")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		if slices.Contains(exp.get(), "next") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := obs.LogTornFinalLines.Value(); got != before+1 {
		t.Fatalf("LogTornFinalLines = %v, want %v", got, before+1)
	}
	if got := exp.get(); !slices.Contains(got, "whole") || !slices.Contains(got, "next") {
		t.Fatalf("surrounding lines lost: %v", got)
	}
}

// No entry ever covers a torn tail, so the segment's owed range must end at the last fed
// line. Otherwise it never retires, holding its fd and checkpoint entry.
func TestSegmentWithTornTailRetires(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, []byte("2026-07-05T10:00:00Z stdout F whole\n2026-07-05T10:00:01Z stdout F torn-fragm"), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads whole + the fragment (pending)

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F next")
	f := tl.files[path]
	driveUntil(t, ctx, tl, func() bool {
		return len(f.segments) == 0 && slices.Contains(exp.get(), "next")
	}, "torn-tail segment retires once its fed lines commit")
}

// A trailing blank line is never fed either, so the same applies.
func TestSegmentWithTrailingBlankLineRetires(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.log")},
	}}, false)

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, "app.log")
	writeLines(t, path, "line-1", "")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeLines(t, path, "line-2")
	f := tl.files[path]
	driveUntil(t, ctx, tl, func() bool {
		return len(f.segments) == 0 && slices.Contains(exp.get(), "line-2")
	}, "blank-tail segment retires once its fed lines commit")
}

// Rotation 1 records segment A, a failed flush purges A's re-fed lines, then rotation 2
// lands. The rotation must not mark A as fed: its lines must still ship without a restart.
func TestOlderSegmentSurvivesMidOutageDoubleRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F a-1")
	tl.scanDir(nil, false)
	exp.mu.Lock()
	exp.fail = 1 << 30 // outage
	exp.mu.Unlock()
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails and rewinds

	rotateAway(t, dir, 1) // rotation 1: segment A recorded
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F b-1")
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails; the rewind purges A's re-fed lines

	tl.sweep(ctx, true)   // re-feeds A, reads b-1
	rotateAway(t, dir, 2) // rotation 2 during the outage
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F c-1")
	tl.sweep(ctx, true)
	tl.flush(ctx) // still failing

	exp.mu.Lock()
	exp.fail = 0 // collector recovers
	exp.mu.Unlock()
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "a-1") && slices.Contains(got, "b-1") && slices.Contains(got, "c-1")
	}, "all three rotations' lines delivered in-process after recovery")
}

// A flush failing mid-drain rewinds the fd being drained. The drain must abort until the
// next sweep: looping would burn export attempts and hold the goroutine that serves every
// file.
func TestRotationDrainAbortsOnMidDrainFailure(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 2         // the drain flushes mid-way
	tl.cfg.MaxBytesPerSweep = 40 // about one line per read, so the drain owns the backlog

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F a-1",
		"2026-07-05T10:00:01Z stdout F a-2",
		"2026-07-05T10:00:02Z stdout F a-3",
		"2026-07-05T10:00:03Z stdout F a-4",
	)
	tl.scanDir(nil, false)
	exp.mu.Lock()
	exp.fail = 1 << 30
	exp.mu.Unlock()

	tl.sweep(ctx, true) // reads one line; the rest stays unread
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:04Z stdout F b-1")

	before := func() int {
		exp.mu.Lock()
		defer exp.mu.Unlock()
		return exp.attempts
	}()
	tl.sweep(ctx, true) // the drain reads a-2..a-4 and reaches BatchSize
	// The flush fails and rewinds the drained fd, so the drain must abort.
	after := func() int {
		exp.mu.Lock()
		defer exp.mu.Unlock()
		return exp.attempts
	}()
	// An aborted drain costs at most a couple of flushes of 3 attempts each.
	if attempts := after - before; attempts > 12 {
		t.Fatalf("one sweep burned %d export attempts (drain livelock)", attempts)
	}

	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "a-1") && slices.Contains(got, "a-4") && slices.Contains(got, "b-1")
	}, "rotation completes and delivers everything after recovery")
}

// After a rotation while the agent was down, the checkpoint names an identity the path no
// longer has. The rotated file holds the remainder, recovered through an open-ended
// segment.
func TestRotationWhileDownRecoversRemainder(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "positions.json")

	exp := &fakeExporter{}
	tl := newTestTailer(dir, ckpt, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F shipped")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()
	if got := exp.get(); !slices.Contains(got, "shipped") {
		t.Fatalf("precondition: %v", got)
	}

	// While the agent is down a line lands and the runtime rotates.
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F written-while-down")
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F after-restart")

	rotations := obs.LogRotations.Value()
	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, ckpt, exp2)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	driveUntil(t, ctx, tl2, func() bool {
		got := exp2.get()
		return slices.Contains(got, "written-while-down") && slices.Contains(got, "after-restart")
	}, "while-down remainder recovered from the rotated file")
	// Counted like a rotation observed live.
	if got := obs.LogRotations.Value() - rotations; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v across a rotation-while-down, want 1", got)
	}
	// The open-ended segment retires, its `to` pinned at EOF.
	f := tl2.files[filepath.Join(dir, logName)]
	driveUntil(t, ctx, tl2, func() bool { return len(f.segments) == 0 },
		"synthetic segment retires after recovery")
	// The shipped prefix is not sent again.
	for _, r := range exp2.get() {
		if r == "shipped" {
			t.Fatalf("committed prefix re-shipped: %v", exp2.get())
		}
	}
}

// An open-ended replay pins `to` at the last fed line on reaching EOF, so an unterminated
// fragment after it is never read again. It must be counted like the fd-held drain's torn
// final line.
func TestOpenEndedReplayCountsATornFinalLine(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "positions.json")
	path := filepath.Join(dir, logName)

	exp := &fakeExporter{}
	tl := newTestTailer(dir, ckpt, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F shipped")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	// While the agent is down: a whole line, an unfinished fragment and a rotation.
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString("2026-07-05T10:00:01Z stdout F written-while-down\n2026-07-05T10:00:02Z stdout F torn-fragm"); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:03Z stdout F after-restart")

	torn := obs.LogTornFinalLines.Value()
	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, ckpt, exp2)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	f := tl2.files[path]
	driveUntil(t, ctx, tl2, func() bool {
		got := exp2.get()
		return slices.Contains(got, "written-while-down") && slices.Contains(got, "after-restart") &&
			len(f.segments) == 0
	}, "the while-down remainder recovered and its segment retired")
	if got := obs.LogTornFinalLines.Value() - torn; got != 1 {
		t.Fatalf("kubescrape_log_torn_final_lines_total moved by %v, want 1 for the rotated file's unterminated final line", got)
	}
	for _, r := range exp2.get() {
		if strings.Contains(r, "torn-fragm") {
			t.Fatalf("the unterminated fragment was exported as a record: %q", r)
		}
	}
}

// The rotated file was pruned before the restart: count the loss and retire the segment.
func TestRotationWhileDownPrunedCountsAndRetires(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "positions.json")

	exp := &fakeExporter{}
	tl := newTestTailer(dir, ckpt, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F shipped")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F written-while-down")
	rotateAway(t, dir, 1)
	if err := os.Remove(filepath.Join(dir, logName+".1")); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F after-restart")

	lostBefore := obs.LogPrefixLost.Value()
	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, ckpt, exp2)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	f := tl2.files[filepath.Join(dir, logName)]
	driveUntil(t, ctx, tl2, func() bool {
		return slices.Contains(exp2.get(), "after-restart") && len(f.segments) == 0
	}, "pruned while-down segment counted and retired")
	if got := obs.LogPrefixLost.Value(); got != lostBefore+1 {
		t.Fatalf("LogPrefixLost = %v, want %v", got, lostBefore+1)
	}
}

// A rotation between initFile's stat and the first open, which metadata backoff can
// stretch to minutes. ensureOpen must record the old incarnation as an open-ended segment,
// not reset committed to zero. An idle-close reopen takes the same path.
func TestRotationBeforeFirstOpenRecoversCheckpointedRemainder(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "positions.json")

	exp := &fakeExporter{}
	tl := newTestTailer(dir, ckpt, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F shipped")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()
	if got := exp.get(); !slices.Contains(got, "shipped") {
		t.Fatalf("precondition: %v", got)
	}

	// While down, one more line lands on the same inode.
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F written-while-down")

	// initFile's stat still sees the checkpointed inode, so it synthesizes no segment.
	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, ckpt, exp2)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	// The runtime rotates before the first sweep opens the file.
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F after-rotation")

	driveUntil(t, ctx, tl2, func() bool {
		got := exp2.get()
		return slices.Contains(got, "written-while-down") && slices.Contains(got, "after-rotation")
	}, "checkpointed remainder recovered from the rotated file")
	f := tl2.files[filepath.Join(dir, logName)]
	driveUntil(t, ctx, tl2, func() bool { return len(f.segments) == 0 },
		"synthetic segment retires after recovery")
	for _, r := range exp2.get() {
		if r == "shipped" {
			t.Fatalf("committed prefix re-shipped: %v", exp2.get())
		}
	}
}

// Two rotations in one outage: recording the second hop must keep the first, whose lines
// are not committed. The next failed export purges them from the batch, and then the
// segment is their only source.
func TestSecondRotationKeepsCarriedPrefix(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true) // later files are new

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	tl.scanDir(nil, false)

	exp.fail = 3 * 4 // the next four flushes fail (3 attempts each)

	tl.sweep(ctx, true) // reads "one"
	tl.flush(ctx)       // fails and rewinds

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F two")

	tl.sweep(ctx, true) // re-reads "one"; rotation: segments=[A]
	tl.flush(ctx)       // fails; the rewind clears segmentsFed
	if len(tl.files[path].segments) != 1 {
		t.Fatalf("setup: segments = %+v, want the rotated-away inode A", tl.files[path].segments)
	}

	tl.sweep(ctx, true) // re-feeds A and reads "two"
	tl.flush(ctx)       // fails and rewinds

	rotateAway(t, dir, 2)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F three")

	tl.sweep(ctx, true) // re-feeds A, re-reads "two"; second rotation
	tl.flush(ctx)       // fails; the rewind purges "one" and "two" from the batch

	if exp.fail != 0 {
		t.Fatalf("test setup: %d export failures left unconsumed", exp.fail)
	}
	// Every chance to redeliver.
	for range 4 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	if !slices.Contains(got, "three") {
		t.Fatalf("post-rotation line missing: %v", got)
	}
	if !slices.Contains(got, "two") {
		t.Fatalf("second-generation line lost: %v", got)
	}
	if !slices.Contains(got, "one") {
		t.Fatalf("AT-LEAST-ONCE VIOLATED: first-generation line lost across two rotations; exported = %v", got)
	}
}

// Runtimes delete rotated files, so an owed segment must keep its inode's fd: findRotated
// by name is only for after a restart.
func TestCarriedPrefixSurvivesRotatedFileDeletion(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	tl.scanDir(nil, false)

	exp.fail = 3 * 2 // two failing flushes
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails and rewinds

	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F two")
	tl.sweep(ctx, true) // rotation: segments=[A]
	tl.flush(ctx)       // fails; A must be read again

	// The runtime prunes the rotated file before it is read again.
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}

	if exp.fail != 0 {
		t.Fatalf("test setup: %d export failures left unconsumed", exp.fail)
	}
	for range 3 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	if !slices.Contains(got, "two") {
		t.Fatalf("post-rotation line missing: %v", got)
	}
	if !slices.Contains(got, "one") {
		t.Fatalf("AT-LEAST-ONCE VIOLATED: rotated-away line lost after its rotated file was deleted; exported = %v", got)
	}
}

// The checkpoint names a rotated inode that no longer exists. The loss is counted
// (obs.LogPrefixLost) and the new inode's lines still ship.
func TestMissingRotatedPrefixCountedAndSkipped(t *testing.T) {
	dir := t.TempDir()

	start, rest := panicLines()
	oldPath := filepath.Join(dir, "0.log.rotated")
	writeLines(t, oldPath, start...)
	oldSt, err := os.Stat(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	oldFh, err := os.Open(oldPath)
	if err != nil {
		t.Fatal(err)
	}
	oldFp, err := computeFingerprint(oldFh, min(1024, oldSt.Size()))
	_ = oldFh.Close()
	if err != nil {
		t.Fatal(err)
	}
	writeLines(t, filepath.Join(dir, logName), rest...)

	posPath := filepath.Join(dir, "positions.json")
	seed, _ := positions.Open(posPath)
	if err := seed.SetLogsOwned(map[string]positions.LogPos{
		filepath.Join(dir, logName): {
			Offset: 0, Inode: 0,
			Pending: []positions.Prefix{{
				Inode: inodeOfPath(t, oldPath), FingerprintLen: oldFp.Len, FingerprintHash: oldFp.Hash,
				From: 0, To: oldSt.Size(),
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(oldPath); err != nil {
		t.Fatal(err)
	}

	lostBefore := obs.LogPrefixLost.Value()
	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, mustOpenPositions(t, posPath))
	stop := startTailer(t, tl)
	defer stop()

	testsupport.WaitFor(t, "new inode's lines despite the lost prefix", func() bool { return len(exp.get()) > 0 })
	if got := obs.LogPrefixLost.Value(); got != lostBefore+1 {
		t.Fatalf("LogPrefixLost = %v, want %v (the pruned prefix must be counted)", got, lostBefore+1)
	}
}

// A file deleted during an outage with a rotated segment still owed: the gone path must
// replay the segment itself, and settledGone must not release its fd before the lines are
// exported.
func TestGoneFileDeliversCarriedPrefix(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	tl.scanDir(nil, false)

	exp.fail = 3 * 4 // the next four flushes fail (3 attempts each)

	tl.sweep(ctx, true) // reads "one"
	tl.flush(ctx)       // fails and rewinds

	// Inode A becomes a segment; inode B holds "two".
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F two")
	tl.sweep(ctx, true) // re-reads "one"; rotation: segments=[A]
	tl.flush(ctx)       // fails; the rewind clears segmentsFed
	if len(tl.files[path].segments) != 1 {
		t.Fatalf("setup: segments = %+v, want the rotated-away inode A", tl.files[path].segments)
	}

	// Opens inode B and reads "two".
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails and rewinds
	if f := tl.files[path]; f.f == nil {
		t.Fatal("setup: inode B's fd not held before deletion")
	}

	// Both files vanish by name; only the held fds reach the bytes.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path + ".1"); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // marks it gone

	for range 5 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	got := exp.get()
	for _, want := range []string{"one", "two"} {
		if !slices.Contains(got, want) {
			t.Fatalf("line %q lost after deletion during outage; exported = %v", want, got)
		}
	}
}

// A deleted file's unterminated last line can never be completed. It must ship and the
// file settle, or the pending bytes hold the fd and the entry forever.
func TestGoneFileUnterminatedTailDeliversAndSettles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{
		Name:    "plain",
		Include: []string{filepath.Join(dir, "*.txt")},
	}}, false)
	path := filepath.Join(dir, "app.txt")

	tl.scanDir(tl.loadCheckpoints(), true)
	if err := os.WriteFile(path, []byte("done line\nunterminated tail"), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // gone
	for range 4 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	if !slices.Contains(got, "unterminated tail") {
		t.Fatalf("unterminated tail lost: %v", got)
	}
	if _, tracked := tl.files[path]; tracked {
		t.Fatal("gone file with unterminated tail never settled (fd/map leak)")
	}
}

// goneEnd is the fed boundary, not readPos: a trailing blank line never commits, so
// readPos would hold the fd and the entry forever.
func TestGoneFileWithTrailingBlankLineSettles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newSourceTailer(exp, []Source{{Name: "plain", Include: []string{dir + "/*.log"}}}, false)
	path := filepath.Join(dir, "app.log")
	tl.scanDir(tl.loadCheckpoints(), true) // a file present at the initial scan would be skipped to its end
	writeLines(t, path, "a", "b", "")      // trailing blank: never fed
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 2 }, "both lines exported")

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool {
		tl.scanDir(nil, false)
		_, tracked := tl.files[path]
		return !tracked
	}, "gone file released despite the never-fed trailing blank")
}

// Rate-dropped lines at the tail are never fed either, so the file must settle once
// everything fed has committed.
func TestGoneFileWithRateDroppedTailSettles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.RateLimit = 2
	tl.cfg.RateBurst = 2
	tl.cfg.RateDrop = true

	tl.scanDir(tl.loadCheckpoints(), true)
	rateLines(t, dir, 0, 6) // burst 2: the tail lines are dropped
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) >= 2 }, "burst lines exported")

	path := filepath.Join(dir, logName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool {
		tl.scanDir(nil, false)
		_, tracked := tl.files[path]
		return !tracked
	}, "gone file released despite rate-dropped tail bytes")
}

// Without metadata the restored segments cannot be attributed. The loss is counted once
// and the file released, not reported again every sweep.
func TestUnresolvedGoneFileWithSegmentsSettlesOnce(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// The checkpoint of an earlier incarnation, with an incomplete Pending segment.
	posPath := filepath.Join(t.TempDir(), "pos.json")
	pos := mustOpenPositions(t, posPath)
	path := filepath.Join(dir, logName)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F seed")
	ino := inodeOfPath(t, path)
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: ino,
		Pending: []positions.Prefix{{Inode: ino + 999, From: 0, To: 100}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.Metadata = &flakyMeta{fails: 1 << 30} // never resolves
	unresolvedBefore := obs.LogUnresolvedLost.Value()
	prefixBefore := obs.LogPrefixLost.Value()

	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(ctx, true) // tracked, unresolved, segments restored
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool {
		tl.scanDir(nil, false)
		_, tracked := tl.files[path]
		return !tracked
	}, "unresolved gone file with segments released")

	if got := obs.LogUnresolvedLost.Value(); got != unresolvedBefore+1 {
		t.Fatalf("LogUnresolvedLost = %v, want exactly %v (one count, not one per sweep)", got, unresolvedBefore+1)
	}
	if got := obs.LogPrefixLost.Value(); got != prefixBefore+1 {
		t.Fatalf("LogPrefixLost = %v, want %v (the retired segment)", got, prefixBefore+1)
	}
}

// A rotated file shorter than its recorded range (truncated while the agent was down): the
// missing tail is counted lost and the segment retires, or it waits for an offset no
// commit can reach.
func TestSegmentShorterThanRangeRetires(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	posPath := filepath.Join(t.TempDir(), "pos.json")
	pos := mustOpenPositions(t, posPath)
	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F short")
	rotated := inodeOfPath(t, path)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F shipped")
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// The live file is caught up; the segment claims a range far past the rotated file's
	// end.
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: st.Size(), Inode: inodeOf(st),
		Pending: []positions.Prefix{{Inode: rotated, From: 0, To: 1000}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	prefixBefore := obs.LogPrefixLost.Value()

	tl.scanDir(tl.loadCheckpoints(), true)
	driveUntil(t, ctx, tl, func() bool {
		f, tracked := tl.files[path]
		return tracked && len(f.segments) == 0
	}, "short segment retired")

	if got := obs.LogPrefixLost.Value(); got != prefixBefore+1 {
		t.Fatalf("LogPrefixLost = %v, want %v (the unreachable tail)", got, prefixBefore+1)
	}
	if got := exp.get(); len(got) != 1 || got[0] != "short" {
		t.Fatalf("fed prefix must still deliver: %v", got)
	}
}

// An aborted drain clears only once an export succeeds, so a second rotation can arrive
// during it. The file at the path must be recorded all the same, or the middle incarnation
// is lost uncounted.
func TestSecondRotationDuringAbortedDrainKeepsTheMiddleIncarnation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 2
	tl.cfg.MaxBytesPerSweep = 40

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F a-1",
		"2026-07-05T10:00:01Z stdout F a-2",
		"2026-07-05T10:00:02Z stdout F a-3",
		"2026-07-05T10:00:03Z stdout F a-4",
	)
	tl.scanDir(nil, false)
	exp.mu.Lock()
	exp.fail = 1 << 30 // the collector is down
	exp.mu.Unlock()

	tl.sweep(ctx, true) // reads part of A

	// First rotation: draining A aborts because its flush fails.
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:04Z stdout F b-1", "2026-07-05T10:00:05Z stdout F b-2")
	tl.sweep(ctx, true)

	// Second rotation, during the abort: B moves aside, C appears.
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:06Z stdout F c-1")
	tl.sweep(ctx, true)

	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "a-4") && slices.Contains(got, "b-1") &&
			slices.Contains(got, "b-2") && slices.Contains(got, "c-1")
	}, "every incarnation is delivered after the aborted rotation recovers")

	got := exp.get()
	for _, want := range []string{"a-1", "a-2", "a-3", "a-4", "b-1", "b-2", "c-1"} {
		if !slices.Contains(got, want) {
			t.Errorf("%q never arrived: an incarnation was lost across the aborted rotation", want)
		}
	}
}

// An unterminated last line ends at the real EOF. Counting a terminator that is not in the
// file would put the stored offset past EOF, and a resurrected or restarted file would
// read as truncated and ship again whole.
func TestGoneDrainAccountsUnterminatedLineAtRealEOF(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)
	content := timeNowCRI() + " stdout F one\n" + timeNowCRI() + " stdout F two"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // "two" stays pending, unterminated

	f := tl.files[path]
	rotateAway(t, dir, 1)
	tl.scanDir(nil, false) // gone
	tl.sweep(ctx, true)    // drain, flush, settle

	size := int64(len(content))
	if f.readPos != size || f.frontier() != size || f.goneEnd != size {
		t.Fatalf("readPos=%d committed=%d goneEnd=%d, want all %d: a synthetic byte leaked into the offsets",
			f.readPos, f.frontier(), f.goneEnd, size)
	}
	if got := exp.get(); !slices.Contains(got, "two") {
		t.Fatalf("unterminated final line not delivered: %q", got)
	}
	if _, tracked := tl.files[path]; tracked {
		t.Fatal("drained gone file did not settle")
	}
}

// A rotation that drains the stages leaves a replay's lines in the unflushed batch, so it
// must keep the segment's fedTo: reset, the next sweep would deliver them twice. Only
// discarding those lines may reset it.
//
// Here the byte budget cuts a replay, and the tail is renamed before it finishes.
func TestRotationKeepsAnUnflushedReplayFeedFrontier(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	// Equal lengths, so a one-line budget stops every pass on a line boundary and never
	// uses the overrun escape.
	base := timeNowCRI() + " stdout F "
	l1, l2, l3 := base+"seg-one__", base+"seg-two__", base+"seg-thr__"
	rot := path + ".1"
	writeLines(t, rot, l1, l2, l3)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")

	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.MaxBytesPerSweep = len(l1) + 1 // one segment line per pass
	tl.scanDir(tl.loadCheckpoints(), true)

	// Nothing is flushed until the end, so `committed` stays 0 and only fedTo keeps a
	// resumed pass off lines already fed.
	tl.sweep(ctx, true) // feeds l1; the tail stays gated
	rotateAway(t, dir, 2)
	writeLog(t, dir, timeNowCRI()+" stdout F tail-two")
	tl.sweep(ctx, true) // feeds l2, then handles the rotation of the gated tail
	tl.sweep(ctx, true) // resumes the replay
	tl.flush(ctx)

	for _, want := range []string{"seg-one__", "seg-two__"} {
		n := 0
		for _, r := range exp.get() {
			if r == want {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("%q exported %d times: the rotation dropped the replay's feed frontier, so the "+
				"resumed pass re-read lines already sitting in the unflushed batch (exported %v)",
				want, n, exp.get())
		}
	}
}

// A rotation that does not carry the pipeline leaves older segments' replay frontiers
// (fedTo, skipTo, discarding) and `fed` alone: what was live still is. The new segment's
// lines were just fed, so it is fed either way. claim reads those flags.
func TestNonCarryRotationSettlesSegmentFeedStateExactly(t *testing.T) {
	for _, wasFed := range []bool{true, false} {
		t.Run(fmt.Sprintf("wasFed=%v", wasFed), func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			path := filepath.Join(dir, logName)
			if err := os.WriteFile(path, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			tl := driveTailer(dir, &fakeExporter{})
			tl.scanDir(nil, true)
			f := tl.files[path]
			if f == nil {
				t.Fatal("file not tracked")
			}

			older := &segment{
				id: f.tail, inode: 7, committed: 10, to: 100,
				fedTo: 40, skipTo: 60, discarding: true, fed: wasFed,
			}
			f.ledger.newIncarnation()
			f.segments = []*segment{older}
			f.segmentsFed = wasFed
			// A complete line at the tail: owed bytes for the segment, nothing buffered,
			// so the pipeline is not carried.
			raw := "2026-07-05T10:00:00.000000000Z stdout F live"
			tl.feedLine(ctx, f, raw, 0, int64(len(raw)+1), time.Now())
			if _, buffered := f.watermark(); buffered {
				t.Fatal("test setup: nothing may be buffered, or the rotation carries")
			}

			tl.reopen(ctx, f, true, true)
			if len(f.segments) != 2 {
				t.Fatalf("segments = %d after a rename with owed bytes, want 2", len(f.segments))
			}
			if older.fedTo != 40 || older.skipTo != 60 || !older.discarding {
				t.Fatalf("older segment's frontiers = fedTo %d skipTo %d discarding %v, want 40/60/true: "+
					"a drained rebuild must not purge them", older.fedTo, older.skipTo, older.discarding)
			}
			if older.fed != wasFed {
				t.Fatalf("older segment fed = %v, want %v as before the rotation", older.fed, wasFed)
			}
			if !f.segments[1].fed {
				t.Fatal("the new segment is not fed, though its lines are in the batch")
			}
			if f.segmentsFed != wasFed {
				t.Fatalf("segmentsFed = %v, want %v", f.segmentsFed, wasFed)
			}
		})
	}
}

// While a segment is owed the tail is not read, since the joiner would fuse fragments
// across the gap. A source that stays unreadable (EACCES, EMFILE, EIO) must not stop the
// file forever: past the stall limit the segment is counted lost and retired.
func TestUnreadableSegmentEventuallyReleasesTheTailGate(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	rot := path + ".1"
	writeLines(t, rot, timeNowCRI()+" stdout F rotated-line")
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")

	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.stallLimit = 10 * time.Millisecond
	tl.scanDir(tl.loadCheckpoints(), true)

	f, ok := tl.files[path]
	if !ok || len(f.segments) != 1 {
		t.Fatal("setup: the checkpointed segment was not restored")
	}
	// A write-only handle fails every read, which openSegmentSource treats as transient.
	wo, err := os.OpenFile(rot, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wo.Close() })
	f.segments[0].fd = wo

	lost := obs.LogPrefixLost.Value()
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "tail-one") },
		"the live tail collecting again once the unreadable segment is given up on")
	if obs.LogPrefixLost.Value() <= lost {
		t.Fatal("the abandoned segment's lines were not counted lost")
	}
}

// A gone file whose drain ends in a read error at the same place every sweep still
// settles: the readable prefix commits, and LogDrainErrors reports the tail. An
// overlapping outage must not spend the stall budget, which a rewind and commit progress
// both reset.
func TestGoneDrainStableErrorBoundarySettles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.stallLimit = 10 * time.Millisecond // any two charged cycles would give up
	tl.cfg.MaxBytesPerSweep = 6           // exactly "a-one\n" decompressed

	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "a-one", "a-two", "a-three")
	// Trailing garbage after the member: every drain fails at the same decompressed
	// offset.
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("this is not a gzip member")); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()

	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads a-one only; the gzip reader is retained mid-read
	tl.flush(ctx)
	if got := exp.get(); !slices.Equal(got, []string{"a-one"}) {
		t.Fatalf("first sweep = %v, want [a-one]", got)
	}

	prefixBefore := obs.LogPrefixLost.Value()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	exp.fail = 6 // two gone-drain flushes fail before one succeeds
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { _, tracked := tl.files[path]; return !tracked },
		"the gone archive settling despite its corrupt tail")

	got := exp.get()
	for _, want := range []string{"a-two", "a-three"} {
		if !slices.Contains(got, want) {
			t.Fatalf("readable line %q lost to a premature give-up: %v", want, got)
		}
	}
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: a settling drain must not be given up on", got, prefixBefore)
	}
}

// The first drain pins goneEnd, its flush fails, and the retry's reads fail below that
// boundary for good. Commit can then never reach goneEnd, so past the stall limit the file
// is given up on: one LogPrefixLost, the entry released, the checkpoint pruned.
func TestGoneDrainRegressingErrorBoundaryGivesUp(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.stallLimit = 10 * time.Millisecond
	tl.scanDir(tl.loadCheckpoints(), true)

	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx) // "one" is committed
	f := tl.files[path]
	if f == nil || f.frontier() == 0 {
		t.Fatal("setup: first line not committed")
	}

	writeLog(t, dir, timeNowCRI()+" stdout F two")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	exp.fail = 6        // the next two flushes fail (3 attempts each)
	tl.sweep(ctx, true) // reads "two"; the stat after it marks the file gone
	tl.flush(ctx)       // fails and rewinds
	tl.sweep(ctx, true) // the gone drain re-reads "two" and pins goneEnd; its flush fails
	if f.goneEnd <= f.frontier() {
		t.Fatalf("setup: goneEnd=%d not pinned above committed=%d", f.goneEnd, f.frontier())
	}

	// Reads now fail for good, as on bad sectors, so the boundary is below goneEnd.
	_ = f.f.Close() // release() closes it again; that error is ignored

	prefixBefore := obs.LogPrefixLost.Value()
	driveUntil(t, ctx, tl, func() bool { _, tracked := tl.files[path]; return !tracked },
		"the wedged gone file being given up on")

	if got := obs.LogPrefixLost.Value() - prefixBefore; got != 1 {
		t.Fatalf("give-up counted %v times, want exactly once", got)
	}
	if got := exp.get(); slices.Contains(got, "two") {
		t.Fatalf("the unreadable remainder was reported lost yet exported: %v", got)
	}
	tl.scanDir(nil, false)
	tl.saveCheckpoints()
	if _, ok := pos.Logs()[path]; ok {
		t.Fatal("the given-up file's checkpoint line was not pruned")
	}
}

// A sweep can land between a rotation's rename and create. The gone verdict must wait out
// goneGrace so that the recreated path resurrects the file and carries the multiline
// group: finalizing at once would split the trace.
func TestGoneGraceJoinsAMultilineGroupAcrossARotationGap(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newMultilineTailer(dir, "", exp, nil)
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	tl.scanDir(nil, true)
	start, rest := panicLines()
	writeLines(t, path, start...)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // the trace's first frames are buffered

	rotateAway(t, dir, 1)
	tl.scanDir(nil, false) // the listing lands in the gap: gone
	tl.sweep(ctx, true)    // the gone branch's stat still fails: drainGone
	tl.flush(ctx)
	if _, ok := tl.files[path]; !ok {
		t.Fatal("the file was released inside the grace")
	}
	if _, n := panicRecords(exp); n != 0 {
		t.Fatalf("the group was closed inside the grace: %q", exp.get())
	}

	writeLines(t, path, rest...)
	tl.sweep(ctx, true) // the path is back: resurrect, rotate, carry the group
	tl.sweep(ctx, true)
	tl.stopPipeline(ctx, tl.files[path])
	tl.flush(ctx)
	if j, n := panicRecords(exp); j != 1 || n != 1 {
		t.Fatalf("panic joined=%d count=%d (want 1/1 — not split): %q", j, n, exp.get())
	}
}

// Once the verdict has held for goneGrace the file drains, its unterminated last line
// included, and is released.
func TestGoneGraceStillSettlesADeletedFile(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.goneGrace = time.Hour
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	tl.scanDir(nil, true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(timeNowCRI() + " stdout F two") // unterminated
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	if _, ok := tl.files[path]; !ok {
		t.Fatal("the file was released inside the grace")
	}

	tl.files[path].goneSince = time.Now().Add(-2 * time.Hour) // the grace has passed
	tl.sweep(ctx, true)
	if _, ok := tl.files[path]; ok {
		t.Fatal("a file gone past its grace was not released")
	}
	if got := exp.get(); !slices.Equal(got, []string{"one", "two"}) {
		t.Fatalf("exported %q, want [one two]: the drained tail must ship", got)
	}
}

// Nothing sweeps after the final sweep and a vanished file cannot be read after a restart,
// so it must not wait out the grace.
func TestGoneGraceIsSkippedByTheFinalSweep(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.goneGrace = time.Hour
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	tl.scanDir(nil, true)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(timeNowCRI() + " stdout F last") // unterminated
	_ = f.Close()
	if err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)

	tl.stopping = true
	tl.sweep(ctx, true)
	if _, ok := tl.files[path]; ok {
		t.Fatal("the final sweep held a vanished file for the grace")
	}
	if got := exp.get(); !slices.Equal(got, []string{"last"}) {
		t.Fatalf("exported %q, want [last]", got)
	}
}

// rewriteInPlace is copytruncate. Every rewrite gets its own mtime, which the kernel's
// clock does not promise.
func rewriteInPlace(t *testing.T, dir string, lines ...string) {
	t.Helper()
	path := filepath.Join(dir, logName)
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, lines...)
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	later := st.ModTime().Add(time.Second)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
}

// A file rewound to its start is read from offset 0 again, where the bytes read cannot
// show that it was truncated meanwhile. If its old identity is kept, the next sweep takes
// the new content for a rewrite and drops what was appended to it.
func TestTruncationBeforeTheFirstReadIsNoticed(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 3}
	tl := driveTailer(dir, exp)
	tl.scanDir(nil, true)

	writeLog(t, dir, timeNowCRI()+" stdout F old")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails, and rewinds to 0

	rewriteInPlace(t, dir, timeNowCRI()+" stdout F new-one")
	tl.sweep(ctx, true)
	tl.flush(ctx)
	writeLog(t, dir, timeNowCRI()+" stdout F new-two")
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F next")
	pass(ctx, tl, 2)

	if got, want := exp.get(), []string{"new-one", "new-two", "next"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
}

// Between two sweeps the log is truncated, rewritten and then renamed away or replaced.
// The descriptor is then the only way to the new content, which starts at offset 0.
func TestTruncatedThenRenamedFileIsReadFromItsStart(t *testing.T) {
	long := strings.Repeat("x", 200)
	for name, tc := range map[string]struct {
		rewritten     []string
		replaced      bool
		noticedByScan bool // that the path is gone
	}{
		"renamed, noticed by discovery":   {rewritten: []string{long + "-1", "2"}, noticedByScan: true},
		"renamed, noticed by the read":    {rewritten: []string{long + "-1", "2"}},
		"replaced":                        {rewritten: []string{long + "-1", "2"}, replaced: true},
		"replaced, shorter than was read": {rewritten: []string{"1"}, replaced: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			exp := &fakeExporter{}
			tl := driveTailer(dir, exp)
			tl.scanDir(nil, true)
			writeLog(t, dir, timeNowCRI()+" stdout F old-one", timeNowCRI()+" stdout F old-two")
			tl.scanDir(nil, false)
			tl.sweep(ctx, true)
			tl.flush(ctx)

			var lines []string
			for _, l := range tc.rewritten {
				lines = append(lines, timeNowCRI()+" stdout F "+l)
			}
			rewriteInPlace(t, dir, lines...)
			rotateAway(t, dir, 1)
			want := slices.Concat([]string{"old-one", "old-two"}, tc.rewritten)
			if tc.replaced {
				writeLog(t, dir, timeNowCRI()+" stdout F next")
				want = append(want, "next")
			}
			if tc.noticedByScan {
				tl.scanDir(nil, false)
			}
			for range 3 {
				tl.sweep(ctx, true)
				tl.flush(ctx)
			}
			if got := exp.get(); !slices.Equal(got, want) {
				t.Fatalf("exported %q, want %q", got, want)
			}
		})
	}
}

// A failed export while the log is read puts its owed segments back in line for replay.
// If the log turns out to be renamed in the same pass, draining it would deliver its
// lines ahead of theirs.
func TestRotationDoesNotDrainAheadOfReArmedSegments(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(nil, true)

	writeLog(t, dir, timeNowCRI()+" stdout F a-1")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F b-1")
	tl.sweep(ctx, true) // a-1 is owed by a segment, not yet exported

	tl.cfg.BatchSize = 3 // reached while reading b
	exp.fail = 3
	writeLog(t, dir, timeNowCRI()+" stdout F b-2", timeNowCRI()+" stdout F b-3")
	rotateAway(t, dir, 2)
	writeLog(t, dir, timeNowCRI()+" stdout F c-1")
	pass(ctx, tl, 4)

	if got, want := exp.get(), []string{"a-1", "b-1", "b-2", "b-3", "c-1"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
}

// A file paused by the rate limit flushes before it reads. If that export fails, the pass
// must still notice that the log was renamed, or a second rename loses the file in between.
func TestFailedExportOfAPausedFileDoesNotHideARotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.RateLimit, tl.cfg.RateBurst = 0.001, 1
	tl.scanDir(nil, true)

	writeLog(t, dir, timeNowCRI()+" stdout F a-1", timeNowCRI()+" stdout F a-2")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // a-1 spends the only token, a-2 waits

	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F b-1")
	tl.cfg.RateLimit = 0 // the pause ends
	tl.cfg.BatchSize = 2
	exp.fail = 3
	tl.sweep(ctx, true) // a-2 completes the batch, whose export fails

	rotateAway(t, dir, 2)
	writeLog(t, dir, timeNowCRI()+" stdout F c-1")
	pass(ctx, tl, 4)

	if got, want := exp.get(), []string{"a-1", "a-2", "b-1", "c-1"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
}
