// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"compress/gzip"
	"context"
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

func TestCompressedSourceReadWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		exp := &fakeExporter{}
		// Multiline is on, to show that archives use the pipeline too.
		tl := newSourceTailer(exp, []Source{{
			Name:    "archives",
			Include: []string{filepath.Join(dir, "*.log.gz")},
		}}, true)
		stop := startTailer(t, tl)
		defer stop()

		// An archive that appears is read in full, not skipped to the end like a plain file.
		writeGzip(t, filepath.Join(dir, "old.log.gz"),
			"line one",
			"Traceback (most recent call last):",
			`  File "x.py", line 3, in <module>`,
			"    raise RuntimeError('boom')",
			"line after")

		testsupport.WaitFor(t, "3 records (line + joined traceback + line)", func() bool { return len(exp.get()) == 3 })
		got := exp.get()
		if got[0] != "line one" || got[2] != "line after" {
			t.Fatalf("records = %q", got)
		}
		if !strings.Contains(got[1], "Traceback") || !strings.Contains(got[1], "raise RuntimeError") {
			t.Fatalf("traceback not joined from archive: %q", got[1])
		}

		// The archive is read once, however many sweeps follow.
		time.Sleep(200 * time.Millisecond)
		if n := len(exp.get()); n != 3 {
			t.Fatalf("archive re-read: %d records", n)
		}
	})
}

// An archive is read to EOF, its export fails (so the fd is retained) and another archive
// takes the path. The old fd's lines and the replacement's must both ship.
func TestReplacedArchiveAfterFailedExportIsRead(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 50} // a sustained outage
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-1", "old-2")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads to EOF; the export fails and rewinds, fd retained
	tl.flush(ctx)
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("nothing should have been exported during the outage, got %v", got)
	}

	// The old inode survives only through the retained fd.
	time.Sleep(20 * time.Millisecond)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeGzip(t, path, "new-1", "new-2")

	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()

	for range 4 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	t.Logf("EXPORTED: %v", got)
	want := map[string]bool{"old-1": false, "old-2": false, "new-1": false, "new-2": false}
	for _, g := range got {
		if _, ok := want[g]; ok {
			want[g] = true
		}
	}
	for line, seen := range want {
		if !seen {
			t.Errorf("line %q never exported (got %v)", line, got)
		}
	}
}

// An archive rewritten in place while its lines sit in the batch must restart under a
// fresh tail segment id. With the old id, committing them would put `committed` past the
// new stream's readPos and a rewind or restart would skip its lines.
func TestInPlaceRewrittenArchiveDoesNotCommitStaleOffsets(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	long := strings.Repeat("x", 40)
	writeGzip(t, path, long+"-1", long+"-2", long+"-3") // ~130 decompressed bytes
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // old stream in the batch, deliberately NOT flushed

	// Shorter content, so that a stale commit shows as committed > readPos.
	writeGzip(t, path, "new-1", "new-2")
	tl.sweep(ctx, true) // restarts and reads the replacement
	tl.flush(ctx)

	f := tl.files[path]
	if f == nil {
		t.Fatal("file not tracked")
	}
	if f.frontier() > f.readPos {
		t.Fatalf("committed = %d > readPos = %d: the old stream's offsets were committed into the replacement's offset space",
			f.frontier(), f.readPos)
	}
	got := exp.get()
	for _, want := range []string{"new-1", "new-2"} {
		if !slices.Contains(got, want) {
			t.Fatalf("replacement line %q missing from exports: %v", want, got)
		}
	}
}

// Only an allowed line clears f.limited, and the restart discards the pending ones. So the
// restart must clear the flag, or the file is never read again.
func TestInPlaceRewrittenArchiveClearsRateLimitPause(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.RateLimit = 1 // the burst covers one line; the next pauses the file
	tl.cfg.RateBurst = 1

	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-1", "old-2", "old-3")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	f := tl.files[path]
	if f == nil || !f.limited {
		t.Fatalf("precondition: file should be paused by the rate limit (limited=%v)", f != nil && f.limited)
	}

	writeGzip(t, path, "new-1") // rewritten in place while paused

	driveUntil(t, ctx, tl, func() bool { refillTokens(tl); return slices.Contains(exp.get(), "new-1") },
		"replacement line exported (file not wedged)")
}

// At EOF with lines still pending, a paused archive must keep retrying them: the done
// short-circuit must not leave refilled tokens unused.
func TestRateLimitedArchiveTailIsNotStarvedByDoneShortCircuit(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.RateLimit = 5
	tl.cfg.RateBurst = 1

	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "line-1", "line-2", "line-3")
	tl.scanDir(nil, false)

	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "line-3") },
		"archive tail exported (not starved by the done short-circuit)")
}

// logrotate renames a new inode over the path while the tailer retains the old fd after a
// failed export. The retained fd must not stand in for the path: the replacement must be
// read, and the old file's EOF must not mark it consumed.
func TestArchiveReplacementRead(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{fail: 1} // one failed export, so the fd is retained
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-1", "old-2")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx) // fails: rewind, fd retained, gz reader dropped

	// A new inode is renamed over the path.
	time.Sleep(20 * time.Millisecond)
	other := filepath.Join(dir, "next.tmp")
	writeGzip(t, other, "new-1", "new-2")
	if err := os.Rename(other, path); err != nil {
		t.Fatal(err)
	}

	for range 5 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	t.Logf("EXPORTED: %v", got)
	// The old inode's lines ship from the retained fd, and so must the new file's.
	for _, want := range []string{"old-1", "old-2", "new-1", "new-2"} {
		if !slices.Contains(got, want) {
			t.Errorf("line %q never exported (got %v)", want, got)
		}
	}
}

// Rewritten in place, the archive keeps its inode and the fd is reused. Discarding
// `committed` bytes of the new content would skip its first lines and start mid-line, so
// the reuse must check identity.
func TestArchiveRewriteInPlaceDetected(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.MaxBytesPerSweep = 40 // read across several sweeps
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-aaaaaaaaaaaaaaa", "old-bbbbbbbbbbbbbbb", "old-ccccccccccccccc", "old-ddddddddddddddd")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // a partial read
	tl.flush(ctx)       // commits mid-archive
	if f := tl.files[path]; f.frontier() == 0 {
		t.Fatalf("setup: expected a partial commit, committed=%d", f.frontier())
	}

	// Same inode, entirely new content.
	time.Sleep(20 * time.Millisecond)
	writeGzip(t, path, "new-1", "new-2", "new-3", "new-4")

	for range 8 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	t.Logf("EXPORTED: %v", got)
	for _, want := range []string{"new-1", "new-2", "new-3", "new-4"} {
		if !slices.Contains(got, want) {
			t.Errorf("replacement archive line %q never exported: the reuse path resumed at the "+
				"stale decompressed offset (got %v)", want, got)
		}
	}
}

// Reopening discards the pending lines, and only an allowed line clears the pause. So the
// reopen must clear it, or the file wedges with a full token bucket. Here the pause lands
// at EOF and the archive then grows.
func TestPausedArchiveReopenDoesNotWedge(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.RateLimit = 1
	tl.cfg.RateBurst = 1

	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "a-1", "a-2", "a-3")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // reads to EOF and pauses
	tl.flush(ctx)

	// The head stays intact, so this is growth and not a rewrite.
	appendGzip(t, path, "b-1")

	driveUntil(t, ctx, tl, func() bool {
		refillTokens(tl)
		got := exp.get()
		return slices.Contains(got, "a-3") && slices.Contains(got, "b-1")
	}, "the paused archive drains after the reopen (file not wedged)")
}

// A non-gzip file is quarantined under its current identity, so it is not reopened and
// warned about every sweep. A valid rewrite recovers.
func TestNonGzipArchiveQuarantinedUntilRewritten(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)

	path := filepath.Join(dir, "bad.log.gz")
	if err := os.WriteFile(path, []byte("this is not gzip"), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(tl.loadCheckpoints(), true)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	f := tl.files[path]
	if f == nil || !f.archiveEOF {
		t.Fatalf("non-gzip archive not quarantined (archiveEOF=%v)", f != nil && f.archiveEOF)
	}

	// The new identity lifts the quarantine.
	time.Sleep(10 * time.Millisecond)
	writeGzip(t, path, "recovered")
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "recovered") },
		"rewritten archive recovers from quarantine")
}

// The fd must be held until the archive's entries are committed: if the export fails and
// the file is then deleted, the fd is the only way to read them again.
func TestCompressedArchiveSurvivesDeletionAfterFailedExport(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "old.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "arch-one", "arch-two", "arch-three")
	tl.scanDir(nil, false)

	exp.fail = 3 // the first flush's 3 attempts fail

	tl.sweep(ctx, true) // reads the whole archive
	tl.flush(ctx)       // fails and rewinds

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	if exp.fail != 0 {
		t.Fatalf("test setup: %d export failures left unconsumed", exp.fail)
	}
	for range 4 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	for _, want := range []string{"arch-one", "arch-two", "arch-three"} {
		if !slices.Contains(got, want) {
			t.Fatalf("AT-LEAST-ONCE VIOLATED: %q lost (archive deleted after a failed export); exported = %v",
				want, got)
		}
	}
	if strings.Join(got, ",") == "" {
		t.Fatal("nothing exported at all")
	}
}

// An archive that grows after it was read to the end: the new member must be delivered.
func TestCompressedArchiveGrowsAfterFirstRead(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "grow.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "g-one", "g-two")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	// Concatenated gzip members are one valid stream.
	appendGzip(t, path, "g-three")

	for range 3 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if got := exp.get(); !slices.Contains(got, "g-three") {
		t.Fatalf("appended archive member not delivered; exported = %v", got)
	}
}

// With the trailer cut off, what decodes is still exported.
func TestCompressedTruncatedArchiveExportsPrefix(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "cut.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "c-one", "c-two", "c-three")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-8], 0o644); err != nil { // drop the CRC and size
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if got := exp.get(); !slices.Contains(got, "c-one") || !slices.Contains(got, "c-three") {
		t.Fatalf("truncated archive: decodable prefix not exported; got = %v", got)
	}
}

// Once everything is committed the fd is released at EOF, and idle sweeps do not reopen
// it.
func TestConsumedArchiveReleasesFd(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "only-line")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.sweep(ctx, true) // EOF settling sweep

	f := tl.files[path]
	if f == nil {
		t.Fatal("archive not tracked")
	}
	if !slices.Contains(exp.get(), "only-line") {
		t.Fatalf("archive line missing: %v", exp.get())
	}
	if !f.archiveEOF {
		t.Fatal("archive not marked done")
	}
	if f.f != nil || f.gz != nil {
		t.Fatalf("consumed archive retains fd (f=%v gz=%v)", f.f != nil, f.gz != nil)
	}
	before := f.readPos
	tl.sweep(ctx, true)
	if f.readPos != before || f.f != nil {
		t.Fatal("idle sweep reopened a consumed archive")
	}
}

// After a partial commit and an unlink, resuming from the retained fd must discard exactly
// the committed prefix.
func TestArchiveRetainedFdResumeSkipsCommittedPrefix(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	// One decompressed line is about 8 bytes, so the sweep reads line A only.
	tl.cfg.MaxBytesPerSweep = 8

	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "line-A", "line-B", "line-C")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); !slices.Equal(got, []string{"line-A"}) {
		t.Fatalf("first sweep = %v, want [line-A]", got)
	}

	// The export fails: the reader is closed, the fd retained.
	exp.mu.Lock()
	exp.fail = 3 * 4
	exp.mu.Unlock()
	tl.cfg.MaxBytesPerSweep = 1 << 20
	tl.sweep(ctx, true)
	tl.flush(ctx)

	// The retained fd is now the only handle.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		got := exp.get()
		if slices.Contains(got, "line-B") && slices.Contains(got, "line-C") {
			counts := map[string]int{}
			for _, r := range got {
				counts[r]++
			}
			if counts["line-A"] != 1 {
				t.Fatalf("committed prefix not skipped exactly (line-A x%d): %v", counts["line-A"], got)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("archive remainder never shipped from the retained fd: %v", exp.get())
}

// Trailing garbage after a valid member: deliver what decoded, count the loss and settle,
// instead of retrying the same error every sweep with the fd held.
func TestCorruptArchiveTailSettlesCounted(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	writeGzip(t, path, "one", "two")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("this is not gzip")); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	errsBefore := obs.LogArchiveErrors.Value()

	tl.scanDir(tl.loadCheckpoints(), true)
	driveUntil(t, ctx, tl, func() bool {
		fl, tracked := tl.files[path]
		return tracked && fl.archiveEOF && fl.f == nil && fl.gz == nil
	}, "corrupt archive settled and released")

	if got := exp.get(); len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("decoded prefix must deliver: %v", got)
	}
	if got := obs.LogArchiveErrors.Value(); got != errsBefore+1 {
		t.Fatalf("LogArchiveErrors = %v, want %v (loss must be visible, once)", got, errsBefore+1)
	}
}

// writeGzipRaw writes exactly content as one member; writeGzip adds line terminators.
func writeGzipRaw(t *testing.T, path, content string) {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// An unterminated last line keeps the fd while it is pending. Deletion turns it into a
// record, and if that record's flush fails the fd is the only way to read it again.
func TestUnterminatedArchiveTailSurvivesDeletionAndFailedExport(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	writeGzipRaw(t, path, "done-line\ntorn-tail")
	tl.scanDir(tl.loadCheckpoints(), true)

	// The terminated line ships; the torn tail stays pending and holds the fd.
	driveUntil(t, ctx, tl, func() bool {
		f := tl.files[path]
		return f != nil && f.archiveEOF && slices.Contains(exp.get(), "done-line")
	}, "terminated prefix delivered and archive at EOF")
	f := tl.files[path]
	tl.sweep(ctx, true) // runs the release gate
	if f.f == nil {
		t.Fatal("fd released while an unterminated fragment sat in pending: deletion would lose it")
	}

	// The gone drain's first flush (3 attempts) fails.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	exp.mu.Lock()
	exp.fail = 3
	exp.mu.Unlock()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && !slices.Contains(exp.get(), "torn-tail") {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
		time.Sleep(20 * time.Millisecond)
	}
	if !slices.Contains(exp.get(), "torn-tail") {
		t.Fatalf("torn tail lost after deletion + failed export; exported = %v", exp.get())
	}
	driveUntil(t, ctx, tl, func() bool { return f.f == nil && f.gz == nil },
		"gone archive settled and its fd released")
}

// The release gates compare against the fed boundary, not readPos: trailing bytes that
// never feed never commit, so readPos would hold the fd for the file's life.
func TestArchiveFdReleasedDespiteUnfeedableTrailingBytes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	writeGzip(t, path, "hello", "") // decompresses to "hello\n\n": the blank line never feeds
	tl.scanDir(tl.loadCheckpoints(), true)

	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "hello") },
		"archive content delivered")
	f := tl.files[path]
	driveUntil(t, ctx, tl, func() bool { return f.f == nil && f.gz == nil },
		"archive fd released despite the unfed trailing blank line")
}

// Consumed while its path is already gone: re-reading from `committed` would feed again
// the lines still in the batch.
func TestConsumedArchiveAwaitingCommitIsNotRefed(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	writeGzip(t, path, "a-1")
	tl.scanDir(tl.loadCheckpoints(), true)

	tl.cfg.MaxBytesPerSweep = 2
	tl.sweep(ctx, true) // mid-read: fd and reader held
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.cfg.MaxBytesPerSweep = 1 << 20
	tl.sweep(ctx, true) // EOF from the held fd; the path is gone
	tl.sweep(ctx, true) // must not reopen: the data is fed, awaiting its flush
	tl.sweep(ctx, true)
	tl.flush(ctx)

	n := 0
	for _, r := range exp.get() {
		if r == "a-1" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("archive line delivered %d times: re-fed while awaiting its flush", n)
	}
}

// Offsets mean nothing in a different stream, so the old remainder is unavoidably lost
// when an archive is replaced while the agent is down. It must be counted.
func TestArchiveReplacedWhileDownCountsLostRemainder(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, "app.log.gz")

	// The previous run committed mid-stream.
	writeGzip(t, path, "old-one", "old-two", "old-three")
	oldIno := inodeOfPath(t, path)
	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	st, err := fh.Stat()
	if err != nil {
		t.Fatal(err)
	}
	fp, err := computeFingerprint(fh, min(int64(1024), st.Size()))
	_ = fh.Close()
	if err != nil {
		t.Fatal(err)
	}
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	if err := pos.SetLogsOwned(map[string]positions.LogPos{path: {
		Offset: int64(len("old-one\n")), Inode: oldIno,
		FingerprintLen: fp.Len, FingerprintHash: fp.Hash,
	}}); err != nil {
		t.Fatal(err)
	}

	// The first new line is as long as the committed prefix, so an offset that failed to
	// reset would skip it whole.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeGzip(t, path, "new-one", "new-two")

	prefixBefore, rotationsBefore := obs.LogPrefixLost.Value(), obs.LogRotations.Value()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.Positions = pos
	tl.scanDir(tl.loadCheckpoints(), true)
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "new-one") && slices.Contains(got, "new-two")
	}, "the replacement archive being read from zero")
	for range 3 { // idle sweeps must not re-count
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if got := obs.LogPrefixLost.Value() - prefixBefore; got != 1 {
		t.Fatalf("replaced-archive loss counted %v times, want exactly once", got)
	}
	// A handled replacement counts as a rotation.
	if got := obs.LogRotations.Value() - rotationsBefore; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v for an archive replaced while down, want 1", got)
	}
}

// First discovery has no prior identity, so nothing was lost.
func TestArchiveFirstDiscoveryDoesNotCountLoss(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, "app.log.gz")
	writeGzip(t, path, "fresh-one")

	prefixBefore := obs.LogPrefixLost.Value()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	tl.scanDir(tl.loadCheckpoints(), true)
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "fresh-one") },
		"the fresh archive being read")
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: first discovery has nothing to lose", got, prefixBefore)
	}
}

// Everything fed had committed before the fd was released, so the replacement loses
// nothing.
func TestConsumedArchiveReplacementDoesNotCountLoss(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "a-one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.sweep(ctx, true) // fd released, archive done
	f := tl.files[path]
	if f == nil || !f.archiveEOF || f.f != nil {
		t.Fatal("setup: archive not consumed and settled")
	}

	// Two lines, so the size differs and the done short-circuit reopens.
	other := filepath.Join(dir, "next.tmp")
	writeGzip(t, other, "b-one", "b-two")
	if err := os.Rename(other, path); err != nil {
		t.Fatal(err)
	}

	prefixBefore := obs.LogPrefixLost.Value()
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "b-two") },
		"the replacement archive being read")
	if got := obs.LogPrefixLost.Value(); got != prefixBefore {
		t.Fatalf("LogPrefixLost = %v, want %v: a fully shipped archive's replacement is not a loss", got, prefixBefore)
	}
}

// When another archive takes a gone one's path, goneEnd must be cleared: it is an offset
// in the old stream. Kept, it either reports a loss that never happened at the next
// deletion or holds the entry, fd and checkpoint for the process lifetime.
func TestResurrectedArchiveDoesNotInheritThePreviousStreamsGoneEnd(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.1.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-1", "old-2", "old-3")
	exp.mu.Lock()
	exp.fail = 1 << 20 // the collector is down: nothing commits
	exp.mu.Unlock()
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil {
		t.Fatal("setup: archive not tracked")
	}

	// The drain reads it again from the retained fd and pins goneEnd at that stream's EOF.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // proves absence: gone
	tl.sweep(ctx, true)    // pins goneEnd; its flush fails
	oldEnd := f.goneEnd
	if oldEnd == 0 {
		t.Fatalf("setup: goneEnd not pinned (committed=%d readPos=%d gone=%v)", f.frontier(), f.readPos, f.gone)
	}
	if _, tracked := tl.files[path]; !tracked {
		t.Fatal("setup: the gone archive was released before its data shipped")
	}

	// A smaller archive takes the name, and the listing resurrects the tracked file.
	writeGzip(t, path, "new-1")
	tl.scanDir(nil, false)
	if f.gone {
		t.Fatal("setup: the reappeared path did not resurrect the file")
	}

	// The collector recovers: the old stream ships from the retained fd, then the file
	// restarts on the replacement.
	exp.mu.Lock()
	exp.fail = 0
	exp.mu.Unlock()
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "old-3") && slices.Contains(got, "new-1")
	}, "both streams delivered")

	// Now the path goes for good.
	errsBefore := obs.LogArchiveErrors.Value()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	for range 20 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if _, tracked := tl.files[path]; tracked {
		t.Fatalf("the deleted archive is still tracked (committed=%d goneEnd=%d, inherited from a stream that ended at %d): "+
			"entry, fd and checkpoint pinned for the process lifetime with no counter moving",
			f.frontier(), f.goneEnd, oldEnd)
	}
	if got := obs.LogArchiveErrors.Value(); got != errsBefore {
		t.Fatalf("LogArchiveErrors = %v, want %v: every record was delivered, so the loss alarm is false "+
			"(committed=%d measured against a previous stream's goneEnd=%d)", got, errsBefore, f.frontier(), oldEnd)
	}
}

// Rewriting in place mid-read destroys the unread remainder. It must be counted as a loss:
// the rotation counter also moves for every ordinary rotation.
func TestArchiveRewrittenInPlaceCountsTheLostRemainder(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")

	tl.scanDir(tl.loadCheckpoints(), true)
	writeGzip(t, path, "old-one", "old-two", "old-three")
	tl.scanDir(nil, false)

	// The first line ships; the rest is unread.
	tl.cfg.MaxBytesPerSweep = len("old-one\n")
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil || f.f == nil || f.archiveEOF {
		t.Fatalf("setup: archive not held mid-read (tracked=%v archiveEOF=%v)", f != nil, f != nil && f.archiveEOF)
	}
	if got := exp.get(); !slices.Contains(got, "old-one") || slices.Contains(got, "old-three") {
		t.Fatalf("setup: want only the first line shipped, got %v", got)
	}

	time.Sleep(10 * time.Millisecond) // a distinguishable mtime
	writeGzip(t, path, "new-one")
	prefixBefore := obs.LogPrefixLost.Value()

	tl.cfg.MaxBytesPerSweep = 1 << 20
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "new-one") },
		"the rewritten archive being read from zero")
	for range 3 { // idle sweeps must not re-count
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	if got := exp.get(); slices.Contains(got, "old-three") {
		t.Fatalf("setup no longer models a loss: the old remainder was delivered after all (%v)", got)
	}
	if got := obs.LogPrefixLost.Value() - prefixBefore; got != 1 {
		t.Fatalf("LogPrefixLost moved %v times, want exactly 1: the old stream's unread remainder "+
			"(%q, %q) was destroyed with only LogRotations — which every ordinary rotation moves — to show for it",
			got, "old-two", "old-three")
	}
}

// A consumed archive replaced by one that yields no line and then deleted owes
// nothing, so it settles without reporting a loss.
func TestArchiveReplacedByOneWithoutLinesSettlesWhenDeleted(t *testing.T) {
	for name, replace := range map[string]func(t *testing.T, path string){
		"empty archive": func(t *testing.T, path string) { writeGzip(t, path) },
		"not an archive": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("this is not gzip"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			exp := &fakeExporter{}
			tl := newArchiveTailer(dir, exp)
			path := filepath.Join(dir, "app.log.gz")
			writeGzip(t, path, "old-1", "old-2")
			tl.scanDir(tl.loadCheckpoints(), true)
			for range 3 {
				tl.sweep(ctx, true)
				tl.flush(ctx)
			}
			if got := exp.get(); !slices.Equal(got, []string{"old-1", "old-2"}) {
				t.Fatalf("setup: exported %q", got)
			}

			archiveBefore, prefixBefore := obs.LogArchiveErrors.Value(), obs.LogPrefixLost.Value()
			next := filepath.Join(dir, "next.tmp")
			replace(t, next)
			if err := os.Rename(next, path); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				tl.sweep(ctx, true)
				tl.flush(ctx)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			tl.scanDir(nil, false)
			for range 10 {
				tl.sweep(ctx, true)
				tl.flush(ctx)
			}

			if _, tracked := tl.files[path]; tracked {
				t.Error("the deleted archive is still tracked")
			}
			if got := obs.LogArchiveErrors.Value() - archiveBefore; got != 0 {
				t.Errorf("LogArchiveErrors moved by %v, want 0: every line was delivered", got)
			}
			if got := obs.LogPrefixLost.Value() - prefixBefore; got != 0 {
				t.Errorf("LogPrefixLost moved by %v, want 0: every line was delivered", got)
			}
		})
	}
}

// A rate-limited archive read to its end and then deleted still holds whole
// lines. Each ships as its own record, the unterminated last one included.
func TestDeletedPausedArchiveShipsItsLinesSeparately(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.cfg.RateLimit = 1e-6
	tl.cfg.RateBurst = 1
	path := filepath.Join(dir, "app.log.gz")
	writeGzipRaw(t, path, "line-1\nline-2\nline-3\nline-4\ntorn")
	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); !slices.Equal(got, []string{"line-1"}) {
		t.Fatalf("setup: exported %q before the deletion, want only the burst", got)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	want := []string{"line-1", "line-2", "line-3", "line-4", "torn"}
	if got := exp.get(); !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
	if _, tracked := tl.files[path]; tracked {
		t.Error("the deleted archive is still tracked")
	}
}
