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

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

func TestTailAndExport(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	// The file appears after start, so it is read from the top.
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F hello",
		"2026-07-05T10:00:01Z stderr F oops",
		"2026-07-05T10:00:02Z stdout P multi ",
		"2026-07-05T10:00:03Z stdout F line",
	)
	testsupport.WaitFor(t, "3 log records", func() bool { return len(exp.get()) == 3 })

	got := exp.get()
	if got[0] != "hello" || got[1] != "oops" || got[2] != "multi line" {
		t.Fatalf("records = %v", got)
	}

	writeLog(t, dir, "2026-07-05T10:00:04Z stdout F more")
	testsupport.WaitFor(t, "4th record", func() bool { return len(exp.get()) == 4 })
}

// The debounce must not re-arm per event: under sustained writes it would never fire,
// sweeps would fall back to polling, and a rename rotation shorter than the poll interval
// would lose whole segments.
func TestEventSweepsNotStarvedByContinuousWrites(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := New(Config{
		Dir:           dir,
		Watch:         true,
		PollInterval:  time.Hour, // events must carry the test alone
		FlushInterval: 50 * time.Millisecond,
		BatchSize:     1000,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	stop := startTailer(t, tl)
	defer stop()

	writerCtx, cancelWriter := context.WithCancel(t.Context())
	defer cancelWriter() // before the stop() deferred above; t.Context() ends only after it
	go func() {
		for i := 0; writerCtx.Err() == nil; i++ {
			writeLog(t, dir, timeNowCRI()+" stdout F line"+strconv.Itoa(i))
			time.Sleep(2 * time.Millisecond)
		}
	}()

	testsupport.WaitFor(t, "event-driven sweep exports under sustained writes", func() bool { return len(exp.get()) > 0 })
}

// A caught-up idle file's fd closes through housekeeping, the production wiring, and
// reopens on activity without loss or duplication. The release itself is asserted: later
// delivery works with the fd open too.
func TestIdleCloseReleasesAndReopens(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = 200 * time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F before-idle")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "before-idle") },
		"first line exported")
	f := tl.files[path]

	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.housekeeping(ctx)
	if f.f != nil || !f.idleClosed {
		t.Fatalf("housekeeping did not idle-close a caught-up file past IdleClose: fd held=%v idleClosed=%v",
			f.f != nil, f.idleClosed)
	}

	writeLog(t, dir, timeNowCRI()+" stdout F after-idle")
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "after-idle") },
		"file reopened and resumed after idle close")
	if f.f == nil || f.idleClosed {
		t.Fatalf("activity did not reopen the idle-closed file: fd held=%v idleClosed=%v", f.f != nil, f.idleClosed)
	}
	if got := exp.get(); len(got) != 2 {
		t.Fatalf("records = %v, want exactly before-idle and after-idle (no loss, no duplication)", got)
	}
}

// drop drains and releases a vanished file at once. Production uses drainGone and release,
// so the fd outlives a failed export.
func (t *Tailer) drop(f *file) {
	t.drainGone(context.Background(), f)
	t.release(f)
}

// idleFile tracks and resolves a file holding `content`, caught up to `committed`.
func idleFile(t *testing.T, tl *Tailer, dir, content string, committed int64) *file {
	t.Helper()
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	f := &file{
		path:        path,
		source:      &compiledSource{name: "containers", containerd: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[path] = f
	if err := tl.ensureOpen(f); err != nil {
		t.Fatal(err)
	}
	f.committed, f.readPos, f.lineStart = committed, committed, committed
	if _, err := f.f.Seek(committed, 0); err != nil {
		t.Fatal(err)
	}
	return f
}

// The held fd is the only handle to an unlinked inode's unread tail, which is why
// -logs-idle-close is off by default.
func TestDropRecoversUnlinkedTailWithFDHeld(t *testing.T) {
	dir := t.TempDir()
	tl := newTestTailer(dir, "", &fakeExporter{})
	first := timeNowCRI() + " stdout F first\n"
	f := idleFile(t, tl, dir, first, int64(len(first)))

	last := timeNowCRI() + " stdout F LAST-LINE\n"
	fh, err := os.OpenFile(f.path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString(last); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	if err := os.Remove(f.path); err != nil {
		t.Fatal(err)
	}

	tl.drop(f)
	if !emitted(tl, "LAST-LINE") {
		t.Fatalf("fd held: unread tail of the unlinked inode was NOT recovered; batch=%v", bodies(tl))
	}
}

// The accepted cost of -logs-idle-close: once the fd is released, an unlinked inode's tail
// is lost.
func TestIdleCloseForfeitsUnlinkedTail(t *testing.T) {
	dir := t.TempDir()
	tl := newTestTailer(dir, "", &fakeExporter{})
	first := timeNowCRI() + " stdout F first\n"
	f := idleFile(t, tl, dir, first, int64(len(first)))

	_ = f.f.Close()
	f.f = nil

	last := timeNowCRI() + " stdout F LAST-LINE\n"
	fh, err := os.OpenFile(f.path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString(last); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	if err := os.Remove(f.path); err != nil {
		t.Fatal(err)
	}

	tl.drop(f)
	if emitted(tl, "LAST-LINE") {
		t.Fatal("the unlinked tail was recovered without an fd — if this now works, " +
			"idle-close no longer forfeits the guarantee and the default can be revisited")
	}
}

// The rate burst defaults to 2x the limit.
func TestNewConfigDefaults(t *testing.T) {
	tl := New(Config{Dir: "/tmp", RateLimit: 5, Metadata: fakeMeta{}, Exporter: nullExporter{}})
	if tl.cfg.RateBurst != 10 {
		t.Errorf("RateBurst = %v, want 10 (2x RateLimit)", tl.cfg.RateBurst)
	}
	if tl.cfg.BatchSize <= 0 {
		t.Errorf("BatchSize = %d, want a positive default", tl.cfg.BatchSize)
	}
	if tl.cfg.MaxEntryBytes <= 0 || tl.cfg.MaxBytesPerSweep <= 0 {
		t.Errorf("size defaults missing: MaxEntryBytes=%d MaxBytesPerSweep=%d", tl.cfg.MaxEntryBytes, tl.cfg.MaxBytesPerSweep)
	}
}

// The deadline never closes a file with uncommitted data, a rate-limit pause or unread
// bytes on disk.
func TestIdleCloseGuards(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)

	// (a) uncommitted data.
	exp.mu.Lock()
	exp.fail = 3
	exp.mu.Unlock()
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails and rewinds to committed=0
	f := tl.files[path]
	tl.sweep(ctx, true) // re-reads: readPos > committed
	if f.readPos == f.frontier() {
		t.Fatalf("precondition: want uncommitted data (readPos=%d committed=%d)", f.readPos, f.frontier())
	}
	time.Sleep(5 * time.Millisecond)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f == nil {
		t.Fatal("idle-close pulled the fd of a file with uncommitted data")
	}

	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	tl.flush(ctx)
	if f.readPos != f.frontier() {
		t.Fatalf("file not caught up (readPos=%d committed=%d)", f.readPos, f.frontier())
	}

	// (b) bytes written after the last sweep: closeIdleFiles stats the file again.
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F unswept")
	time.Sleep(5 * time.Millisecond)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f == nil {
		t.Fatal("idle-close pulled the fd with unread bytes on disk")
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)

	// (c) a rate-limit pause.
	f.limited = true
	time.Sleep(5 * time.Millisecond)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f == nil {
		t.Fatal("idle-close pulled the fd of a rate-limit paused file")
	}
	f.limited = false

	// Control: with every guard clear, the deadline closes the fd.
	time.Sleep(5 * time.Millisecond)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f != nil {
		t.Fatal("idle-close kept the fd of a fully-caught-up idle file")
	}
	// Activity reopens it, verifying identity again.
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F reopened")
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); !slices.Contains(got, "reopened") {
		t.Fatalf("closed idle file never reopened: %v", got)
	}
}

// closeIdle drives one file through idle-close.
func closeIdle(t *testing.T, tl *Tailer, ctx context.Context, path string, f *file) {
	t.Helper()
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true) // picks up the aged mtime
	tl.flush(ctx)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f != nil {
		t.Fatal("precondition: idle fd not closed")
	}
	if !f.idleClosed {
		t.Fatal("precondition: idleClosed not marked")
	}
}

// Polling must not reopen an idle-closed file: closeIdleFiles runs less often than the
// poll, so the fd would be open most of the time. An append still reopens it.
func TestIdleClosedFileStaysClosedAcrossPollSweeps(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	closeIdle(t, tl, ctx, path, f)

	// (a) no activity.
	for range 5 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		if f.f != nil {
			t.Fatal("a poll sweep reopened an idle-closed file with no activity")
		}
	}

	// (b) an append.
	writeLog(t, dir, timeNowCRI()+" stdout F after-idle")
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "after-idle") },
		"append after idle-close delivered")
}

// After a rename rotation with no fd held, the stat gate sees another inode at the path.
// It must fall through to ensureOpen, which records the old incarnation as a segment and
// replays its remainder.
func TestIdleClosedRotationRecovered(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	closeIdle(t, tl, ctx, path, f)

	// The writer appends a last line, the file is rotated away and a new one appears.
	writeLog(t, dir, timeNowCRI()+" stdout F final-before-rotate")
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F after-rotate")
	rotations := obs.LogRotations.Value()

	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "final-before-rotate") && slices.Contains(got, "after-rotate")
	}, "rotation while idle-closed recovered through the replaced arm")
	driveUntil(t, ctx, tl, func() bool { return len(f.segments) == 0 },
		"open-ended segment retired after recovery")
	// Counted like every other rotation.
	if got := obs.LogRotations.Value() - rotations; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v across a rotation handled by ensureOpen's "+
			"replaced arm, want 1", got)
	}
}

// A copytruncate while idle-closed keeps the inode but changes the head. There is no
// rotated copy to replay, so an open-ended segment would report a loss for a file that was
// fully caught up.
func TestIdleClosedCopytruncateIsNotALoss(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	closeIdle(t, tl, ctx, path, f)

	lost, rotations := obs.LogPrefixLost.Value(), obs.LogRotations.Value()
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F fresh-after-copytruncate")
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "fresh-after-copytruncate") },
		"the rewritten file's content delivered")

	if got := obs.LogPrefixLost.Value() - lost; got != 0 {
		t.Fatalf("kubescrape_log_prefix_lost_total moved by %v for an idle-closed, caught-up file rewritten in place", got)
	}
	if got := obs.LogRotations.Value() - rotations; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v, want 1", got)
	}
	if len(f.segments) != 0 {
		t.Fatalf("an in-place rewrite recorded %d segment(s) under the live inode; findRotated can never resolve one",
			len(f.segments))
	}
}

// After a restart, a same-inode head mismatch may also be a rename, a prune and inode
// reuse while the agent was down, so the checkpointed remainder counts as lost.
func TestInPlaceRewriteFoundAtRestartIsStillCountedLost(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	tl.scanDir(nil, false)
	path := filepath.Join(dir, logName)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	// No fd, but not an idle close: a restart before the first open.
	_ = f.f.Close()
	f.f = nil

	lost, rotations := obs.LogPrefixLost.Value(), obs.LogRotations.Value()
	if err := os.WriteFile(path, []byte(timeNowCRI()+" stdout F rewritten\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := tl.ensureOpen(f); err != nil {
		t.Fatal(err)
	}
	if got := obs.LogPrefixLost.Value() - lost; got != 1 {
		t.Fatalf("kubescrape_log_prefix_lost_total moved by %v, want 1 through the restart door", got)
	}
	if got := obs.LogRotations.Value() - rotations; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v, want 1", got)
	}
	if len(f.segments) != 0 || f.frontier() != 0 || f.readPos != 0 {
		t.Fatalf("segments=%d committed=%d readPos=%d, want no segment and a restart at zero",
			len(f.segments), f.frontier(), f.readPos)
	}
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "rewritten") },
		"the rewritten file's content delivered")
}

// Bytes that never entered the pipeline can never commit, so the guard compares fedEnd()
// with committed, not readPos: otherwise the fd is held forever.
//
// The tail is the prefix of an oversized line whose discard window is still open. The
// frontier absorbs blank and rate-dropped tails instead, because those end at a line
// boundary (TestBlankTrailingLineAdvancesTheCommitFrontier).
func TestIdleCloseWithNeverFedTrailingBytes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond
	tl.cfg.MaxEntryBytes = 1024

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)
	// An over-cap line with no terminator.
	if err := os.WriteFile(path, []byte(strings.Repeat("y", tl.cfg.MaxEntryBytes+oversizeSlack+1)), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if !f.discarding {
		t.Fatal("precondition: the oversized prefix was not discarded")
	}
	if f.readPos == f.frontier() {
		t.Fatalf("precondition: want never-fed trailing bytes (readPos=%d committed=%d)",
			f.readPos, f.frontier())
	}

	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f != nil {
		t.Fatal("a caught-up file with never-fed trailing bytes never idle-closed")
	}
}

// The reopen must resume an open discard window. Restarting at `committed`, the line's
// start, could count the one line as dropped and also export it truncated.
func TestIdleCloseResumesAnOpenDiscardWindow(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.IdleClose = time.Millisecond
	tl.cfg.MaxEntryBytes = 1024

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)
	oversized := obs.LogOversizedDropped.Value()
	if err := os.WriteFile(path, []byte(strings.Repeat("y", tl.cfg.MaxEntryBytes+oversizeSlack+1)), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if !f.discarding {
		t.Fatal("precondition: the oversized prefix was not discarded")
	}
	closeIdle(t, tl, ctx, path, f)

	// The writer completes the line, then writes a normal one.
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString("yyyy\n" + timeNowCRI() + " stdout F after-oversized\n"); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "after-oversized") },
		"the line after the oversized one delivered")

	for _, r := range exp.get() {
		if strings.HasPrefix(r, "yyyy") {
			t.Fatalf("the dropped oversized line was exported after the idle reopen (%d bytes)", len(r))
		}
	}
	if got := obs.LogOversizedDropped.Value() - oversized; got != 1 {
		t.Fatalf("kubescrape_log_oversized_dropped_total moved by %v for ONE oversized line, want 1", got)
	}
}

// allowLine grants whole tokens, so a burst below 1 never grants: every file would wedge
// in pause mode and lose everything in drop mode.
func TestSubOneRateBurstIsFlooredToGrantable(t *testing.T) {
	for _, cfg := range []Config{
		{RateLimit: 0.4},               // derived burst would be 0.8
		{RateLimit: 2, RateBurst: 0.5}, // explicit sub-1 burst
	} {
		cfg.Dir = t.TempDir()
		cfg.Metadata = fakeMeta{}
		cfg.Exporter = &fakeExporter{}
		tl := New(cfg)
		if tl.cfg.RateBurst < 1 {
			t.Fatalf("RateLimit=%v: RateBurst=%v cannot hold one token, so no line is ever granted",
				cfg.RateLimit, tl.cfg.RateBurst)
		}
		if !tl.allowLine(&file{}, time.Now()) {
			t.Fatalf("RateLimit=%v RateBurst=%v: first line refused", cfg.RateLimit, tl.cfg.RateBurst)
		}
	}
}

// The replay runs from readFile, whose idle stat gate returns early for an unchanged file.
// Releasing the fd would strand the rest of the segment until the next write, which a
// stopped container never makes.
func TestIdleCloseKeepsTheFdWhileARotatedSegmentIsOwed(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	// The rotated inode, checkpointed as an owed Pending range.
	rot := path + ".1"
	// Fixed-width timestamps, so that the byte budget from the first line holds for the
	// rest; RFC3339Nano trims zeros.
	var segLines []string
	for i := range 6 {
		segLines = append(segLines, fmt.Sprintf("2026-07-05T10:00:%02dZ stdout F seg-%d", i, i))
	}
	writeLines(t, rot, segLines...)
	rotIno := inodeOfPath(t, rot)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}

	// The live tail is already shipped, so only the segment keeps the fd.
	writeLog(t, dir, timeNowCRI()+" stdout F tail-one")
	tst, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: tst.Size(), Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: rotIno, From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.cfg.IdleClose = time.Millisecond
	tl.cfg.MaxBytesPerSweep = len(segLines[0]) + 1 // one segment line per sweep
	tl.scanDir(tl.loadCheckpoints(), true)

	tl.sweep(ctx, true) // the replay's first pass
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil {
		t.Fatal("setup: file not tracked")
	}
	if len(f.segments) == 0 || f.segmentsFed {
		t.Fatalf("setup: want an unfinished replay (segments=%d fed=%v)", len(f.segments), f.segmentsFed)
	}
	if f.readPos != f.frontier() || f.readPos != tst.Size() {
		t.Fatalf("setup: tail not caught up (readPos=%d committed=%d size=%d)", f.readPos, f.frontier(), tst.Size())
	}

	// Clear every other idle-close guard.
	old := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.lastIdleScan = time.Time{}
	tl.closeIdleFiles()
	if f.f == nil {
		t.Fatal("idle-close pulled the fd of a file with a rotated segment still owed: " +
			"readFile's idle stat gate now returns before feedSegments, so the replay never resumes")
	}

	// The segment finishes with no further writes to the file.
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "seg-5")
	}, "the rest of the rotated segment being replayed while the live file stays idle")
}
