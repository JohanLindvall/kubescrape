// SPDX-License-Identifier: MIT

package tailer

// Tests for replaying incomplete segments after a restart.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// replaySegment can retire the segment it is replaying, which compacts f.segments and nils
// the vacated tail. feedSegments must not range over the live slice, and the second
// segment must still be replayed.
func TestFeedSegmentsSurvivesRetireDuringReplay(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)
	writeLog(t, dir, timeNowCRI()+" stdout F live")
	ino := inodeOfPath(t, path)

	rot := path + ".1"
	writeLines(t, rot, timeNowCRI()+" stdout F rotated-line")
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}

	// Pending[0] names a pruned inode and is retired mid-loop; Pending[1] is recoverable.
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: ino,
		Pending: []positions.Prefix{
			{Inode: rotIno + 999999, From: 0, To: 50},
			{Inode: rotIno, From: 0, To: rst.Size()},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic in sweep/feedSegments: %v", r)
			}
		}()
		tl.sweep(ctx, true)
	}()
	tl.flush(ctx)

	if got := exp.get(); !slices.Contains(got, "rotated-line") {
		t.Fatalf("the still-recoverable segment was skipped after an earlier one retired: exported %v", got)
	}
}

// Recovery must not depend on a non-zero offset: a checkpoint is stored at discovery, so
// with exports failing since startup the whole rotated inode is unshipped at offset 0.
func TestRotationWhileDownRecoveredAtZeroOffset(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	// The previous incarnation was read but never committed.
	writeLog(t, dir, timeNowCRI()+" stdout F unshipped-old")
	oldIno := inodeOfPath(t, path)
	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := fh.Stat()
	fp, err := computeFingerprint(fh, min(int64(1024), st.Size()))
	if err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: oldIno,
		FingerprintLen: fp.Len, FingerprintHash: fp.Hash,
	}}); err != nil {
		t.Fatal(err)
	}

	// The agent is down: a rename rotation, then a fresh log at the path.
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F new-incarnation")

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)
	for range 5 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	if !slices.Contains(got, "new-incarnation") {
		t.Fatalf("new inode not read: %v", got)
	}
	if !slices.Contains(got, "unshipped-old") {
		t.Fatalf("rotated-while-down inode's uncommitted content lost: exported %v", got)
	}
}

// While the byte budget leaves part of a segment owed, the tail must not be read: the
// joiner would fuse fragments across the gap. A resumed pass continues from the fed
// frontier, not the committed one, or the buffered fragment would be fed twice.
func TestBudgetCutReplayDefersTailRead(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	l1 := timeNowCRI() + " stdout F old-one"
	l2 := timeNowCRI() + " stdout P frag-a"
	l3 := timeNowCRI() + " stdout F frag-b"
	rot := path + ".1"
	writeLines(t, rot, l1, l2, l3)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	// The budget ends the pass right after the P fragment, with its run open.
	tl.cfg.MaxBytesPerSweep = len(l1) + len(l2) + 2
	tl.scanDir(tl.loadCheckpoints(), true)

	driveUntil(t, ctx, tl, func() bool {
		all := strings.Join(exp.get(), "\x00")
		return strings.Contains(all, "old-one") && strings.Contains(all, "frag-b") &&
			strings.Contains(all, "tail-one")
	}, "segment and tail content delivered")

	for _, r := range exp.get() {
		if strings.Contains(r, "frag-a") && strings.Contains(r, "tail-one") {
			t.Fatalf("old-segment fragment fused with the tail line: %q", r)
		}
		if strings.Contains(r, "frag-afrag-a") {
			t.Fatalf("budget-resumed replay re-fed a buffered fragment: %q", r)
		}
	}
	if got := exp.get(); !slices.Contains(got, "tail-one") {
		t.Fatalf("tail line not delivered standalone: %q", got)
	}
}

// A segment line too long for one pass must not wedge the replay. The discard frontier
// (skipTo, discarding) is kept on the segment, so each pass moves past what it discarded
// and the rest is delivered.
func TestReplayOversizedLineDoesNotWedgeSegment(t *testing.T) {
	_, exp := replayOversizedSegment(t)
	for _, r := range exp.get() {
		if strings.Contains(r, "xxxx") {
			t.Fatalf("a fragment of the discarded oversized line was exported: %.80q", r)
		}
	}
}

// An oversized line discarded in a replay must show in the file's own Oversized tally:
// kubescrape_log_oversized_dropped_total does not name the file.
func TestReplayedOversizedLineIsNamedPerFile(t *testing.T) {
	before := obs.LogOversizedDropped.Value()
	f, _ := replayOversizedSegment(t)
	if got := obs.LogOversizedDropped.Value() - before; got != 1 {
		t.Fatalf("kubescrape_log_oversized_dropped_total moved by %v, want 1 (once per LINE)", got)
	}
	if f.oversized != 1 {
		t.Fatalf("file.oversized = %d after the replay dropped one oversized line, want 1", f.oversized)
	}
}

// replayOversizedSegment checkpoints a segment with one line no single pass can finish,
// and drives the tailer until the rest and the live tail are delivered and the segment has
// retired.
func replayOversizedSegment(t *testing.T) (*file, *fakeExporter) {
	t.Helper()
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	l1 := timeNowCRI() + " stdout F seg-head"
	huge := timeNowCRI() + " stdout F " + strings.Repeat("x", 200_000)
	l3 := timeNowCRI() + " stdout F seg-tail"
	rot := path + ".1"
	writeLines(t, rot, l1, huge, l3)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F live-tail")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	// The discard escape fires at MaxEntryBytes+oversizeSlack (4160), and the budget is
	// far below the oversized line.
	tl.cfg.MaxEntryBytes = 64
	tl.cfg.MaxBytesPerSweep = 512
	tl.scanDir(tl.loadCheckpoints(), true)
	f := tl.files[path]
	if f == nil {
		t.Fatal("file not tracked")
	}

	driveUntil(t, ctx, tl, func() bool {
		all := strings.Join(exp.get(), "\x00")
		return strings.Contains(all, "seg-tail") && strings.Contains(all, "live-tail") &&
			len(f.segments) == 0
	}, "oversized-line segment replayed past the discard, remainder delivered, segment retired")
	return f, exp
}

// A vanished file must not be drained while a segment replay is unfinished: its lines are
// newer than the segment's remainder, and the joiner would fuse fragments across the gap.
func TestGoneDrainWaitsForAnUnfinishedSegmentReplay(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	// Fixed width, because a budget taken from one line would overshoot a shorter one and
	// the overrun rule would finish the replay too early. Near now, because the CRI stage
	// ages the fragment run by the lines' own clock.
	ts := time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z")
	l1 := ts + " stdout F old-line"
	l2 := ts + " stdout P frag-one"
	l3 := ts + " stdout F frag-two"
	if len(l1) != len(l2) || len(l2) != len(l3) {
		t.Fatalf("setup: the segment's lines must be equal length for a one-line-per-pass budget (%d/%d/%d)",
			len(l1), len(l2), len(l3))
	}
	rot := path + ".1"
	writeLines(t, rot, l1, l2, l3)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, ts+" stdout F tail-one")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	// One line per pass, on a line boundary: old-line, then the P fragment that opens the
	// run, then the one that closes it.
	tl.cfg.MaxBytesPerSweep = len(l1) + 1
	// The run stays open across three sweeps, which the default age-out could tear on a
	// loaded machine.
	tl.cfg.MultilineTimeout = time.Minute
	tl.scanDir(tl.loadCheckpoints(), true)

	tl.sweep(ctx, true) // pass 1: old-line; the tail is not read
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil {
		t.Fatal("setup: file not tracked")
	}
	if len(f.segments) == 0 || f.segmentsFed {
		t.Fatalf("setup: want an unfinished replay (segments=%d fed=%v)", len(f.segments), f.segmentsFed)
	}

	// Deleted with its line unread: only our fd reaches it.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)

	// The replay is still unfinished here, so the drain must wait.
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if f.segmentsFed {
		t.Fatalf("setup: the replay finished inside the first gone drain, so the guard never faced an "+
			"unfinished one (budget=%d, line=%d bytes, segment=%d bytes)",
			tl.cfg.MaxBytesPerSweep, len(l1)+1, rst.Size())
	}
	for _, r := range exp.get() {
		if strings.Contains(r, "tail-one") {
			t.Fatalf("the gone inode's line was drained while the segment still owed %q: exported %q "+
				"— fused into the open fragment run, a record that existed in no file (all: %v)",
				l3, r, exp.get())
		}
	}

	driveUntil(t, ctx, tl, func() bool { _, tracked := tl.files[path]; return !tracked },
		"the gone file draining once its segment replay finished")

	got := exp.get()
	for _, r := range got {
		if strings.Contains(r, "frag-one") && strings.Contains(r, "tail-one") {
			t.Fatalf("the gone inode's line was drained into the segment's open fragment run: %q "+
				"— a record that existed in no file (exported %v)", r, got)
		}
	}
	for _, want := range []string{"old-line", "frag-onefrag-two", "tail-one"} {
		if !slices.Contains(got, want) {
			t.Fatalf("%q not delivered: %v", want, got)
		}
	}
}

// The stall budget is for a source that cannot be read. A pass purged by a rewind makes no
// progress either, but there the collector is stuck: charging it would retire a readable
// segment and count its lines lost.
func TestFailedExportsDoNotSpendTheSegmentStallBudget(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	rot := path + ".1"
	writeLines(t, rot,
		timeNowCRI()+" stdout F seg-one",
		timeNowCRI()+" stdout F seg-two")
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.BatchSize = 1                  // flushes, and so rewinds, inside the replay pass
	tl.stallLimit = 10 * time.Millisecond // any two charged passes would give up
	tl.scanDir(tl.loadCheckpoints(), true)

	// Each pass is purged by the rewind its own flush triggers.
	prefixBefore := obs.LogPrefixLost.Value()
	exp.mu.Lock()
	exp.fail = 1 << 20
	exp.mu.Unlock()
	for range 4 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		time.Sleep(5 * time.Millisecond)
	}
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: the segment was given up on because failed exports kept "+
			"re-owing its range — its source was readable the whole time", got, prefixBefore)
	}

	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "seg-one") && slices.Contains(got, "seg-two") &&
			slices.Contains(got, "tail-one")
	}, "the segment and the tail delivered once the collector recovered")
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: nothing was lost", got, prefixBefore)
	}
}

// stallSpent runs both stall budgets, chargeStall and chargeGoneStall. A resetting pass
// zeroes the clock, the first charging pass arms it, and one that finds it stallLimit old
// reports it spent.
func TestStallClockIsOneStateMachine(t *testing.T) {
	tl := &Tailer{stallLimit: time.Minute}
	var since time.Time
	if _, spent := tl.stallSpent(&since, false); spent || since.IsZero() {
		t.Fatalf("first charging pass: spent=%v armed=%v, want armed and not spent", spent, !since.IsZero())
	}
	if _, spent := tl.stallSpent(&since, false); spent {
		t.Fatal("the clock reported spent inside the limit")
	}
	since = time.Now().Add(-2 * time.Minute)
	if stalled, spent := tl.stallSpent(&since, false); !spent || stalled < 2*time.Minute {
		t.Fatalf("a clock 2m old against a 1m limit: stalled=%v spent=%v, want >=2m and spent", stalled, spent)
	}
	if _, spent := tl.stallSpent(&since, true); spent || !since.IsZero() {
		t.Fatalf("a resetting pass: spent=%v cleared=%v, want not spent and cleared", spent, since.IsZero())
	}
}

// rotatedLookup restores a checkpoint that owes "rotated-line" from a rotated
// file and "tail-one" from the live one. The files live in targetDir, behind the
// symlink the source globs, so its permissions do not affect discovery.
func rotatedLookup(t *testing.T) (tl *Tailer, exp *fakeExporter, targetDir, rotated string) {
	t.Helper()
	dir, targetDir := t.TempDir(), t.TempDir()
	live := filepath.Join(targetDir, "0.log")
	rotated = live + ".1"
	writeLines(t, rotated, timeNowCRI()+" stdout F rotated-line")
	writeLines(t, live, timeNowCRI()+" stdout F tail-one")
	path := filepath.Join(dir, logName)
	if err := os.Symlink(live, path); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(rotated)
	if err != nil {
		t.Fatal(err)
	}
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Inode:   inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: inodeOf(st), To: st.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}
	exp = &fakeExporter{}
	tl = driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)
	return tl, exp, targetDir, rotated
}

// chmod skips the test as root, which permissions do not bind.
func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("permissions do not bind root")
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// A failure to look for a rotated file says nothing about whether it exists:
// its lines wait, and so does the live file, until the lookup works again.
func TestRotatedFileLookupFailureIsRetried(t *testing.T) {
	for _, tc := range []struct {
		name            string
		broken, working os.FileMode
		target          func(dir, rotated string) string
	}{
		{"unlistable directory", 0o311, 0o755, func(dir, _ string) string { return dir }},
		{"unopenable file", 0, 0o644, func(_, rotated string) string { return rotated }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tl, exp, dir, rotated := rotatedLookup(t)
			target := tc.target(dir, rotated)
			chmod(t, target, tc.broken)
			t.Cleanup(func() { chmod(t, target, tc.working) })

			lost := obs.LogPrefixLost.Value()
			for range 3 {
				tl.sweep(ctx, true)
				tl.flush(ctx)
			}
			if got := obs.LogPrefixLost.Value() - lost; got != 0 {
				t.Fatalf("a failed lookup counted %v lost segments, want 0", got)
			}
			if got := exp.get(); len(got) != 0 {
				t.Fatalf("exported %v ahead of the rotated file's lines", got)
			}

			chmod(t, target, tc.working)
			driveUntil(t, ctx, tl, func() bool { return len(exp.get()) >= 2 }, "both files delivered")
			if got := exp.get(); !slices.Equal(got, []string{"rotated-line", "tail-one"}) {
				t.Fatalf("exported %v, want the rotated line and then the live one", got)
			}
			if got := obs.LogPrefixLost.Value() - lost; got != 0 {
				t.Fatalf("a recovered segment was counted lost %v times", got)
			}
		})
	}
}

func TestRotatedFileLookupFailureIsBounded(t *testing.T) {
	ctx := context.Background()
	tl, exp, dir, _ := rotatedLookup(t)
	tl.stallLimit = 10 * time.Millisecond
	chmod(t, dir, 0o311)
	t.Cleanup(func() { chmod(t, dir, 0o755) })

	lost := obs.LogPrefixLost.Value()
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("exported %v before the stall limit", got)
	}
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "tail-one") }, "the live file collected again")
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if got := obs.LogPrefixLost.Value() - lost; got != 1 {
		t.Fatalf("the segment given up on was counted %v times, want 1", got)
	}
}

// An entry that vanishes during the lookup is not a failure to look, so a file
// that is really gone does not hold the live one back.
func TestAbsentRotatedFileIsReportedAtOnce(t *testing.T) {
	ctx := context.Background()
	tl, exp, dir, rotated := rotatedLookup(t)
	if err := os.Remove(rotated); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "nowhere"), filepath.Join(dir, "dangling")); err != nil {
		t.Fatal(err)
	}
	lost := obs.LogPrefixLost.Value()
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := obs.LogPrefixLost.Value() - lost; got != 1 {
		t.Fatalf("counted %v lost segments, want 1", got)
	}
	if got := exp.get(); !slices.Equal(got, []string{"tail-one"}) {
		t.Fatalf("exported %v, want the live file read in the same sweep", got)
	}
}

// An entry that cannot be checked matters only when no other entry matches.
func TestUncheckableNeighbourDoesNotHideTheRotatedFile(t *testing.T) {
	ctx := context.Background()
	tl, exp, dir, _ := rotatedLookup(t)
	closed := t.TempDir()
	chmod(t, closed, 0)
	t.Cleanup(func() { chmod(t, closed, 0o755) })
	if err := os.Symlink(filepath.Join(closed, "x"), filepath.Join(dir, "0-first")); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); !slices.Equal(got, []string{"rotated-line", "tail-one"}) {
		t.Fatalf("exported %v, want both files in one sweep", got)
	}
}

// The budget may cut a replay after a record that spans two segments, and the file may
// rotate in the same sweep. Only that record can claim the first segment, so the rotation
// must leave it fed, or it stays pending for good.
func TestRotationDuringABudgetCutReplayKeepsFedSegmentsClaimable(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))

	const ts = "2026-07-05T10:00:00Z"
	first := []string{ts + " stdout P split-"}
	second := []string{ts + " stdout F record", ts + " stdout F rest-1", ts + " stdout F rest-2"}
	var owed []positions.Prefix
	for i, lines := range [][]string{first, second} {
		rotated := fmt.Sprintf("%s.%d", path, i+1)
		writeLines(t, rotated, lines...)
		owed = append(owed, positions.Prefix{Inode: inodeOfPath(t, rotated), To: fileSize(t, rotated)})
	}
	writeLog(t, dir, ts+" stdout F live")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {Inode: inodeOfPath(t, path), Pending: owed}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.MaxBytesPerSweep = len(first[0]) + 1 // one line per pass: all lines have the same length
	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(ctx, true) // opens the file; the replay ends after the spanning record
	rotateAway(t, dir, 3)
	writeLog(t, dir, ts+" stdout F next")
	tl.sweep(ctx, true) // rest-1, then the rotation
	tl.flush(ctx)       // settles the spanning record before the replay goes on
	pass(ctx, tl, 6)
	tl.saveCheckpoints()

	if got, want := exp.get(), []string{"split-record", "rest-1", "rest-2", "live", "next"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
	if pending := pos.Logs()[path].Pending; len(pending) != 0 {
		t.Fatalf("still owed after everything was delivered: %+v", pending)
	}
}

// A rotated file may end in a line that was never finished. When the byte budget is spent
// within that line, its end is still the end of the replay: waiting for more would hold the
// live log back until the stall limit and report the line as a lost file.
func TestReplayEndsAtATornLineLongerThanTheBudget(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))

	rotated := path + ".1"
	writeLines(t, rotated, timeNowCRI()+" stdout F whole")
	fh, err := os.OpenFile(rotated, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString(timeNowCRI() + " stdout F torn " + strings.Repeat("x", 1000)); err != nil {
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F live")
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Inode: inodeOfPath(t, path), Pending: []positions.Prefix{{Inode: inodeOfPath(t, rotated), To: -1}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.MaxBytesPerSweep = 500
	torn, lost := obs.LogTornFinalLines.Value(), obs.LogPrefixLost.Value()
	tl.scanDir(tl.loadCheckpoints(), true)
	pass(ctx, tl, 3)

	if got, want := exp.get(), []string{"whole", "live"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
	if torn, lost := obs.LogTornFinalLines.Value()-torn, obs.LogPrefixLost.Value()-lost; torn != 1 || lost != 0 {
		t.Fatalf("counted %v torn lines and %v lost files, want 1 and 0", torn, lost)
	}
}
