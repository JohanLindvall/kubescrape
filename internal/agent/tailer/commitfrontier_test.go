// SPDX-License-Identifier: MIT

// The commit frontier over bytes that were read but never fed: rate-dropped, blank and
// discarded oversized lines. No entry ever covers them, so a trailing run would otherwise
// never commit.
package tailer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
)

// dropTailer's bucket grants exactly one line; the rest are dropped.
func dropTailer(t testing.TB, cfg Config) (*Tailer, *file) {
	t.Helper()
	cfg.RateLimit, cfg.RateBurst, cfg.RateDrop = 1, 1, true
	return benchTailer(t, cfg)
}

// A frozen frontier would count the dropped bytes as lag for the file's life, and a
// restart would deliver lines already dropped.
func TestRateDroppedTailAdvancesTheCommitFrontier(t *testing.T) {
	ctx := context.Background()
	tl, f := dropTailer(t, Config{})

	ts := timeNowCRI()
	kept := ts + " stdout F kept"
	chunk := []byte(kept + "\n" +
		ts + " stdout F dropped-1\n" +
		ts + " stdout F dropped-2\n")
	tl.ingestChunk(ctx, f, chunk, false)

	// The kept line is not exported yet, so the frontier must not cross it.
	if !emitted(tl, "kept") {
		t.Fatalf("precondition: the granted line was not fed: %v", bodies(tl))
	}
	if f.frontier() != 0 {
		t.Fatalf("committed = %d before the export, want 0: the skipped tail jumped "+
			"the frontier over a record that has not shipped", f.frontier())
	}

	tl.flush(ctx)
	if f.frontier() != f.readPos {
		t.Fatalf("committed = %d, want readPos %d: the trailing rate-dropped lines "+
			"are uncommittable, so the checkpoint froze below them", f.frontier(), f.readPos)
	}

	// The bucket is empty, so the whole chunk is dropped and no export will run: only
	// consume can move the frontier.
	tl.ingestChunk(ctx, f, []byte(ts+" stdout F dropped-3\n"+ts+" stdout F dropped-4\n"), false)
	if f.frontier() != f.readPos {
		t.Fatalf("committed = %d, want readPos %d: an all-dropped read left the "+
			"frontier behind with no export coming to move it", f.frontier(), f.readPos)
	}
}

// The frontier may cross skipped bytes only once every line fed before them is exported.
// Crossing a buffered group would lose it in a crash.
func TestSkippedTailNeverCommitsOverABufferedGroup(t *testing.T) {
	ctx := context.Background()
	tl, f := dropTailer(t, Config{Multiline: true})

	ts := timeNowCRI()
	// The granted line opens a stack-trace group that stays buffered; the rest is dropped.
	chunk := []byte(ts + " stderr F panic: boom\n" +
		ts + " stdout F dropped-1\n" +
		ts + " stdout F dropped-2\n")
	tl.ingestChunk(ctx, f, chunk, false)

	if _, buffered := f.watermark(); !buffered {
		t.Fatal("precondition: nothing is buffered, so this proves nothing")
	}
	if f.frontier() != 0 {
		t.Fatalf("committed = %d, want 0: the frontier crossed a buffered group's "+
			"bytes, so a crash here would skip lines that were never exported", f.frontier())
	}

	// Only once the group is exported may the frontier reach the end.
	tl.stopPipeline(ctx, f)
	tl.flush(ctx)
	if f.frontier() != f.readPos {
		t.Fatalf("committed = %d, want readPos %d", f.frontier(), f.readPos)
	}
}

// A blank line produces no record that could commit its byte.
func TestBlankTrailingLineAdvancesTheCommitFrontier(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{})

	tl.ingestChunk(ctx, f, []byte(timeNowCRI()+" stdout F one\n\n"), false)
	tl.flush(ctx)
	if f.frontier() != f.readPos {
		t.Fatalf("committed = %d, want readPos %d: a trailing blank line froze the frontier",
			f.frontier(), f.readPos)
	}
}

// The frontier may only name a line boundary, so it must not move while the discard window
// is open: a restart would export the rest of the line as a record.
func TestDiscardedOversizedTailAdvancesTheCommitFrontier(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{MaxEntryBytes: 1024})

	// The first piece opens the discard window, the second closes it.
	tl.ingestChunk(ctx, f, []byte(strings.Repeat("y", tl.cfg.MaxEntryBytes+oversizeSlack+1)), false)
	if !f.discarding {
		t.Fatal("precondition: the oversized prefix was not discarded")
	}
	if f.frontier() != 0 {
		t.Fatalf("committed = %d while the discard window is open, want 0: that offset "+
			"is mid-LINE and a restart resuming there exports the line's remainder", f.frontier())
	}

	tl.ingestChunk(ctx, f, []byte("tail-of-the-oversized-line\n"), false)
	if f.discarding {
		t.Fatal("precondition: the terminator did not close the discard window")
	}
	if f.frontier() != f.readPos {
		t.Fatalf("committed = %d, want readPos %d: a discarded oversized tail froze the frontier",
			f.frontier(), f.readPos)
	}
}

// End to end: the checkpoint covers the drops, they are not lag, and a restart does not
// deliver them.
func TestRateDroppedTailIsNotReDeliveredAfterRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	cp := filepath.Join(t.TempDir(), "positions.json")
	path := filepath.Join(dir, logName)

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, cp)
	tl.cfg.RateLimit, tl.cfg.RateBurst, tl.cfg.RateDrop = 1, 1, true

	// Discovered after the startup scan, so it is read whole.
	tl.scanDir(tl.loadCheckpoints(), true)
	rateLines(t, dir, 0, 20)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	first := exp.get()
	if len(first) != 1 {
		t.Fatalf("precondition: want exactly the one granted line, got %v", first)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := tl.files[path].frontier(); got != st.Size() {
		t.Fatalf("committed = %d, want the file size %d", got, st.Size())
	}

	// Bytes discarded on purpose are not lag.
	tl.publishStatus()
	for _, fs := range tl.Status() {
		if fs.Path == path && fs.Lag != 0 {
			t.Fatalf("lag = %d for a fully rate-dropped file, want 0 (phantom backlog)", fs.Lag)
		}
	}

	exp2 := &fakeExporter{}
	tl2 := driveTailer(dir, exp2)
	tl2.cfg.Positions = mustOpenPositions(t, cp)
	tl2.cfg.RateLimit, tl2.cfg.RateBurst, tl2.cfg.RateDrop = 1, 1, true
	tl2.scanDir(tl2.loadCheckpoints(), true)
	tl2.sweep(ctx, true)
	tl2.flush(ctx)
	if got := exp2.get(); len(got) != 0 {
		t.Fatalf("the restart re-delivered %v: lines this fleet already dropped were "+
			"shipped as new because the checkpoint never crossed them", got)
	}
}

// -logs-batch-size flushes after that many entries, so it must be checked while reading
// and not once per file.
func TestBatchSizeIsTheFlushThreshold(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 50

	tl.scanDir(tl.loadCheckpoints(), true)
	const lines = 500 // about 23 KiB: one sweep reads it all
	rateLines(t, dir, 0, lines)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	sizes := exp.batchSizes()
	for i, n := range sizes {
		if n > tl.cfg.BatchSize {
			t.Fatalf("export %d carried %d records against -logs-batch-size %d (all: %v)",
				i, n, tl.cfg.BatchSize, sizes)
		}
	}
	if len(sizes) < lines/tl.cfg.BatchSize {
		t.Fatalf("%d exports for %d lines at a batch size of %d, want >= %d (all: %v)",
			len(sizes), lines, tl.cfg.BatchSize, lines/tl.cfg.BatchSize, sizes)
	}
	if got := len(exp.get()); got != lines {
		t.Fatalf("delivered %d of %d records", got, lines)
	}
}

// A flush failing inside the read loop rewinds the file and purges its pipeline, so the
// loop must stop: reading on would feed the same bytes into the batch that just failed.
func TestFailedMidReadFlushStopsThePass(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	exp.fail = 3 // exportWithRetry's whole budget, so the flush fails and rewinds
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 50

	tl.scanDir(tl.loadCheckpoints(), true)
	const lines = 500
	rateLines(t, dir, 0, lines)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	if exp.attempts != 3 {
		t.Fatalf("%d export attempts in the sweep whose first flush failed, want exactly 3: "+
			"the read loop kept going over the rewound fd", exp.attempts)
	}
	f := tl.files[filepath.Join(dir, logName)]
	if f.readPos != f.frontier() {
		t.Fatalf("readPos = %d, committed = %d: the pass did not stop at the rewind",
			f.readPos, f.frontier())
	}

	// The re-read delivers every line exactly once.
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) >= lines }, "the rewound backlog re-delivered")
	got := exp.get()
	if len(got) != lines {
		t.Fatalf("delivered %d records for %d lines (duplicates from the retried pass?)", len(got), lines)
	}
	if !slices.Contains(got, "line-000") || !slices.Contains(got, "line-499") {
		t.Fatal("the rewound range was not fully re-read")
	}
}

// closeOnFirstExport fails one exportWithRetry budget and closes the tailed file's fd, so
// the rewind's Seek fails and drops the handle.
type closeOnFirstExport struct {
	fakeExporter
	fd   func() *os.File
	left int
}

func (c *closeOnFirstExport) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if c.left > 0 {
		c.left--
		if fh := c.fd(); fh != nil {
			_ = fh.Close()
		}
		return errors.New("collector down")
	}
	return c.fakeExporter.ExportLogs(ctx, ld)
}

// With no fd, the stored inode and fingerprint are the only route to a rotated-away
// incarnation, through ensureOpen. The rotation check must not run: it clears them, and
// the uncommitted range is lost uncounted.
func TestRewindWithoutAnFdLeavesTheRotationToEnsureOpen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)

	exp := &closeOnFirstExport{}
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 5
	exp.fd = func() *os.File {
		if f := tl.files[path]; f != nil {
			return f.f
		}
		return nil
	}

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F first")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // opens the fd and commits "first"
	tl.flush(ctx)
	f := tl.files[path]
	inode, fp := f.inode, f.fp
	if inode == 0 || fp.Len == 0 {
		t.Fatal("precondition: the file has no recorded identity")
	}

	rateLines(t, dir, 0, 20)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F after-rotate")

	exp.left = 3 // one exportWithRetry budget
	tl.sweep(ctx, true)
	if f.inode != inode || f.fp != fp {
		t.Fatalf("the rotated-away identity was replaced (inode %d -> %d) while no fd was "+
			"held: nothing can name that incarnation again and its 20 appended lines "+
			"are lost uncounted", inode, f.inode)
	}
	if f.f != nil {
		t.Fatal("precondition: the rewind did not drop the fd, so this proves nothing")
	}

	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "line-019") && slices.Contains(got, "after-rotate")
	}, "the rotated-away remainder recovered through ensureOpen's replaced arm")
}

// A rewind closes the gzip reader, so a flush failing mid-read must stop the archive loop.
// Reading on would dereference nil, or mark the rewound file consumed. The stream is over
// one 64 KiB read, so the loop iterates.
func TestArchiveFailedMidReadFlushDoesNotReadAClosedReader(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	exp.fail = 3
	tl := newArchiveTailer(dir, exp)
	tl.cfg.BatchSize = 50
	tl.retryBackoff = time.Millisecond

	const lines = 2000
	body := make([]string, 0, lines)
	for i := range lines {
		body = append(body, "archived line "+strconv.Itoa(i)+" "+strings.Repeat("x", 80))
	}
	writeGzip(t, filepath.Join(dir, "app.log.gz"), body...)

	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(ctx, true) // must not read the closed gzip reader
	tl.flush(ctx)

	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) >= lines }, "the archive re-read after the failed flush")
	if got := len(exp.get()); got != lines {
		t.Fatalf("delivered %d records for %d archived lines", got, lines)
	}
}
