// SPDX-License-Identifier: MIT

// Tests for incomplete archives (archive.go): compressed files whose stream
// ends before its end marker, read while they are still being written.
package tailer

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// growingArchive is an archive a test writes piece by piece. Its lines barely
// compress, so every cut leaves whole lines and usually part of one.
type growingArchive struct {
	path  string
	lines []string
	data  []byte
}

func newGrowingArchive(t *testing.T, path, prefix string) *growingArchive {
	t.Helper()
	var lines []string
	for i := range 300 {
		lines = append(lines, fmt.Sprintf("%s-%03d %x", prefix, i, sha256.Sum256([]byte{byte(i), byte(i >> 8)})))
	}
	return archiveOf(t, path, lines...)
}

func archiveOf(t *testing.T, path string, lines ...string) *growingArchive {
	t.Helper()
	a := &growingArchive{path: path, lines: lines}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(strings.Join(a.lines, "\n") + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	a.data = buf.Bytes()
	return a
}

// growTo appends to the file until it holds the first n bytes of the archive.
func (a *growingArchive) growTo(t *testing.T, n int) {
	t.Helper()
	fh, err := os.OpenFile(a.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	st, err := fh.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write(a.data[st.Size():n]); err != nil {
		t.Fatal(err)
	}
}

// part is the size of the archive when i of n equal pieces are written.
func (a *growingArchive) part(i, n int) int { return len(a.data) * i / n }

// archiveLoss snapshots the loss counters; the result reports how far each has
// moved since.
func archiveLoss() func() (archive, prefix float64) {
	a, p := obs.LogArchiveErrors.Value(), obs.LogPrefixLost.Value()
	d := obs.LogDrainErrors.WithLabelValues("archive").Value()
	return func() (float64, float64) {
		return obs.LogArchiveErrors.Value() - a,
			obs.LogPrefixLost.Value() - p + obs.LogDrainErrors.WithLabelValues("archive").Value() - d
	}
}

func wantArchiveLoss(t *testing.T, loss func() (float64, float64), want float64, when string) {
	t.Helper()
	if archive, other := loss(); archive != want || other != 0 {
		t.Fatalf("%s: LogArchiveErrors moved by %v, want %v; the other loss counters by %v, want 0",
			when, archive, want, other)
	}
}

func driveArchive(ctx context.Context, tl *Tailer, sweeps int) {
	for range sweeps {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
}

func setExportFailures(exp *fakeExporter, n int) {
	exp.mu.Lock()
	defer exp.mu.Unlock()
	exp.fail = n
}

// wantWholeLines checks that got is a prefix of the archive's lines: each once,
// in order and none cut.
func (a *growingArchive) wantWholeLines(t *testing.T, got []string) {
	t.Helper()
	if len(got) == 0 || len(got) >= len(a.lines) || !slices.Equal(got, a.lines[:len(got)]) {
		t.Fatalf("exported %d records that are not the archive's first whole lines; last %q", len(got), got[max(0, len(got)-1):])
	}
}

func (a *growingArchive) wantAllLines(t *testing.T, got []string) {
	t.Helper()
	if !slices.Equal(got, a.lines) {
		t.Fatalf("exported %d records, want the archive's %d lines, each once and in order", len(got), len(a.lines))
	}
}

func TestIncompleteArchiveIsReadToItsEnd(t *testing.T) {
	for name, flushBetween := range map[string]bool{"lines committed": true, "lines still in the batch": false} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			exp := &fakeExporter{}
			tl := newArchiveTailer(dir, exp)
			tl.scanDir(tl.loadCheckpoints(), true)
			loss := archiveLoss()
			a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")

			for i := 1; i <= 3; i++ {
				a.growTo(t, a.part(i, 4))
				for range 3 {
					tl.scanDir(nil, false)
					tl.sweep(ctx, true)
					if flushBetween {
						tl.flush(ctx)
					}
				}
			}
			tl.flush(ctx)
			a.wantWholeLines(t, exp.get())

			a.growTo(t, len(a.data))
			driveArchive(ctx, tl, 5)
			a.wantAllLines(t, exp.get())
			wantArchiveLoss(t, loss, 0, "after completion")
			if f := tl.files[a.path]; f.f != nil || f.gz != nil {
				t.Error("the finished archive still holds a descriptor")
			}
		})
	}
}

// startIncomplete tracks an archive of which half is written and delivers the
// lines that half holds. A zero stall limit gives up on the second sweep that
// finds the file unchanged.
func startIncomplete(t *testing.T, exp *fakeExporter, stallLimit time.Duration) (*Tailer, *growingArchive) {
	t.Helper()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.segmentStallLimit = stallLimit
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, a.part(1, 2))
	tl.scanDir(tl.loadCheckpoints(), true)
	tl.sweep(context.Background(), true)
	tl.flush(context.Background())
	a.wantWholeLines(t, exp.get())
	return tl, a
}

func TestIncompleteArchiveSurvivesAFailedExport(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	loss := archiveLoss()
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")

	// Fail one export while there is nothing committed, and one after the
	// file has grown past a committed prefix.
	for i := 1; i <= 2; i++ {
		a.growTo(t, a.part(i, 3))
		setExportFailures(exp, 3)
		driveArchive(ctx, tl, 3)
		a.wantWholeLines(t, exp.get())
	}
	a.growTo(t, len(a.data))
	setExportFailures(exp, 3)
	driveArchive(ctx, tl, 5)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after completion")
}

func TestIncompleteArchiveResumesAfterAnAgentRestart(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	dir, store := t.TempDir(), filepath.Join(t.TempDir(), "pos.json")
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, a.part(1, 2))
	loss := archiveLoss()

	tl := newArchiveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, store)
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 3)
	tl.saveCheckpoints()
	a.wantWholeLines(t, exp.get())

	a.growTo(t, len(a.data))
	tl = newArchiveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, store)
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 3)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after completion")
}

// An archive first seen before its gzip header is whole.
func TestArchiveIsReadFromBeforeItsHeaderIsWritten(t *testing.T) {
	for _, written := range []int{0, 5} {
		t.Run(fmt.Sprintf("%d bytes", written), func(t *testing.T) {
			ctx := context.Background()
			exp := &fakeExporter{}
			dir := t.TempDir()
			tl := newArchiveTailer(dir, exp)
			loss, readErrors := archiveLoss(), obs.LogReadErrors.Value()
			a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
			a.growTo(t, written)
			tl.scanDir(tl.loadCheckpoints(), true)
			driveArchive(ctx, tl, 3)

			a.growTo(t, a.part(1, 2))
			driveArchive(ctx, tl, 3)
			a.wantWholeLines(t, exp.get())
			a.growTo(t, len(a.data))
			driveArchive(ctx, tl, 3)
			a.wantAllLines(t, exp.get())
			wantArchiveLoss(t, loss, 0, "after completion")
			if got := obs.LogReadErrors.Value() - readErrors; got != 0 {
				t.Errorf("LogReadErrors moved by %v, want 0", got)
			}
		})
	}
}

// A file that grows into something other than gzip is refused once, without
// holding on to it, and a real archive replacing it is read.
func TestHeaderlessArchiveThatTurnsOutNotToBeGzipIsReleased(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	loss := archiveLoss()
	path := filepath.Join(dir, "app.log.gz")
	if err := os.WriteFile(path, []byte("this "), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 2)
	writeLines(t, path, "is not gzip")
	before := obs.LogReadErrors.Value()
	driveArchive(ctx, tl, 5)
	if got := obs.LogReadErrors.Value() - before; got != 1 {
		t.Errorf("LogReadErrors moved by %v over five sweeps, want 1", got)
	}
	if tl.files[path].f != nil {
		t.Error("the refused file still holds a descriptor")
	}

	writeGzip(t, path, "valid")
	driveArchive(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"valid"}) {
		t.Fatalf("exported %q, want the valid archive's line", got)
	}
	wantArchiveLoss(t, loss, 0, "after the rewrite")
}

// Bytes after a finished stream that cannot start another one are corruption,
// however few they are. A cut header is not.
func TestShortTrailingBytesAfterAnArchive(t *testing.T) {
	for name, tc := range map[string]struct {
		trailing string
		want     float64
	}{
		"text":               {"hello", 1},
		"one byte":           {"\n", 1},
		"wrong second byte":  {"\x1f\x00", 1},
		"part of a header":   {"\x1f\x8b\x08\x00", 0},
		"start of the magic": {"\x1f", 0},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			exp := &fakeExporter{}
			dir := t.TempDir()
			tl := newArchiveTailer(dir, exp)
			path := filepath.Join(dir, "app.log.gz")
			writeGzip(t, path, "one", "two")
			fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fh.WriteString(tc.trailing); err != nil {
				t.Fatal(err)
			}
			_ = fh.Close()
			loss := archiveLoss()
			tl.scanDir(tl.loadCheckpoints(), true)
			driveArchive(ctx, tl, 5)
			if got, want := exp.get(), []string{"one", "two"}; !slices.Equal(got, want) {
				t.Fatalf("exported %q, want %q", got, want)
			}
			wantArchiveLoss(t, loss, tc.want, "before the stall limit")
			if held := tl.files[path].f != nil; held != (tc.want == 0) {
				t.Errorf("descriptor held: %v", held)
			}
		})
	}
}

func TestAbandonedIncompleteArchiveIsCountedOncePerStop(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	tl, a := startIncomplete(t, exp, time.Hour)
	driveArchive(ctx, tl, 5)
	wantArchiveLoss(t, loss, 0, "before the stall limit")

	tl.segmentStallLimit = 0
	driveArchive(ctx, tl, 10)
	wantArchiveLoss(t, loss, 1, "after the stall limit")
	delivered := len(exp.get())

	a.growTo(t, a.part(3, 4))
	tl.segmentStallLimit = time.Hour
	driveArchive(ctx, tl, 3)
	a.wantWholeLines(t, exp.get())
	if len(exp.get()) <= delivered {
		t.Fatal("growth after the loss was counted was not read")
	}
	wantArchiveLoss(t, loss, 1, "while growing again")

	tl.segmentStallLimit = 0
	driveArchive(ctx, tl, 10)
	wantArchiveLoss(t, loss, 2, "after stopping a second time")

	a.growTo(t, len(a.data))
	driveArchive(ctx, tl, 5)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 2, "after completion")
}

// A failed export re-reads the same bytes to the same early end, which is not
// a second loss.
func TestIncompleteArchiveIsNotCountedAgainAfterAFailedExport(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{fail: 1 << 20}
	loss := archiveLoss()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.segmentStallLimit = 0
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, a.part(1, 2))
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 5)
	wantArchiveLoss(t, loss, 1, "during the outage")

	setExportFailures(exp, 0)
	driveArchive(ctx, tl, 5)
	a.wantWholeLines(t, exp.get())
	wantArchiveLoss(t, loss, 1, "after the outage")
}

func TestGrowingIncompleteArchiveIsNeverCounted(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	tl, a := startIncomplete(t, exp, 0)
	for i := 11; i <= 20; i++ {
		a.growTo(t, a.part(i, 20))
		driveArchive(ctx, tl, 1)
		wantArchiveLoss(t, loss, 0, "while growing")
	}
	driveArchive(ctx, tl, 3)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after completion")
}

// With only the end marker missing there is no unfinished line, so nothing
// needs the descriptor once the loss is counted.
func TestAbandonedArchiveReleasesItsDescriptor(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.segmentStallLimit = 0
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, len(a.data)-8)
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 5)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 1, "after the stall limit")
	if f := tl.files[a.path]; f.f != nil || f.gz != nil {
		t.Error("the abandoned archive still holds a descriptor")
	}

	a.growTo(t, len(a.data))
	appendGzip(t, a.path, "late")
	driveArchive(ctx, tl, 3)
	a.lines = append(a.lines, "late")
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 1, "after completion")
}

// wantCutArchive checks that the archive's lines were delivered up to the cut,
// the unfinished last one as a record of its own, followed by rest.
func (a *growingArchive) wantCutArchive(t *testing.T, got []string, rest ...string) {
	t.Helper()
	n := len(got) - 1 - len(rest)
	if n < 1 || !slices.Equal(got[:n], a.lines[:n]) || !slices.Equal(got[n+1:], rest) ||
		!strings.HasPrefix(a.lines[n], got[n]) || got[n] == a.lines[n] {
		t.Fatalf("exported %d records ending in %q, want the whole lines, the unfinished one and %q",
			len(got), got[max(0, len(got)-3):], rest)
	}
}

func TestDeletedIncompleteArchiveIsCountedOnce(t *testing.T) {
	for name, tc := range map[string]struct {
		stallLimit time.Duration
		failures   int
	}{
		"while waiting":               {time.Hour, 0},
		"with a failing export":       {time.Hour, 3},
		"after the loss was counted":  {0, 0},
		"counted, then export failed": {0, 3},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			exp := &fakeExporter{}
			loss := archiveLoss()
			tl, a := startIncomplete(t, exp, tc.stallLimit)
			driveArchive(ctx, tl, 3)
			setExportFailures(exp, tc.failures)
			if err := os.Remove(a.path); err != nil {
				t.Fatal(err)
			}
			f := tl.files[a.path]
			driveArchive(ctx, tl, 10)

			a.wantCutArchive(t, exp.get())
			wantArchiveLoss(t, loss, 1, "after the deletion")
			if len(tl.files) != 0 || f.f != nil || f.gz != nil {
				t.Error("the deleted archive is still tracked or holds a descriptor")
			}
		})
	}
}

// What the writer appended before the deletion is still behind the descriptor.
func TestArchiveCompletedJustBeforeItsDeletionLosesNothing(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	tl, a := startIncomplete(t, exp, time.Hour)
	a.growTo(t, len(a.data))
	if err := os.Remove(a.path); err != nil {
		t.Fatal(err)
	}
	driveArchive(ctx, tl, 5)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after the deletion")
	if len(tl.files) != 0 {
		t.Error("the deleted archive is still tracked")
	}
}

// The reader is still open on the part it saw, and does not look past the end
// it found there.
func TestArchiveCompletedAndDeletedWhileBeingReadLosesNothing(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.cfg.MaxBytesPerSweep = 3000
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, a.part(1, 3))
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 1)
	if tl.files[a.path].gz == nil {
		t.Fatal("setup: the archive is not being read")
	}
	a.growTo(t, len(a.data))
	if err := os.Remove(a.path); err != nil {
		t.Fatal(err)
	}
	driveArchive(ctx, tl, 5)
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after the deletion")
	if len(tl.files) != 0 {
		t.Error("the deleted archive is still tracked")
	}
}

// Members can end anywhere, so a finished stream that ends inside a line may
// still be continued by another member.
func TestArchiveMemberEndingInsideALineIsContinued(t *testing.T) {
	for name, deleted := range map[string]bool{"while tracked": false, "deleted at once": true} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			exp := &fakeExporter{}
			loss := archiveLoss()
			dir := t.TempDir()
			tl := newArchiveTailer(dir, exp)
			path := filepath.Join(dir, "app.log.gz")
			writeGzipRaw(t, path, "a\nb-first-")
			tl.scanDir(tl.loadCheckpoints(), true)
			driveArchive(ctx, tl, 3)
			appendGzip(t, path, "half", "c", "d")
			if deleted {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			driveArchive(ctx, tl, 5)
			if got, want := exp.get(), []string{"a", "b-first-half", "c", "d"}; !slices.Equal(got, want) {
				t.Fatalf("exported %q, want %q", got, want)
			}
			wantArchiveLoss(t, loss, 0, "after the growth")
			if f := tl.files[path]; f != nil && (deleted || f.f != nil) {
				t.Error("the archive is still tracked or holds a descriptor")
			}
		})
	}
}

func TestReplacedIncompleteArchiveIsCountedOnce(t *testing.T) {
	for name, stallLimit := range map[string]time.Duration{"while waiting": time.Hour, "after the loss was counted": 0} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			exp := &fakeExporter{}
			loss := archiveLoss()
			tl, a := startIncomplete(t, exp, stallLimit)
			driveArchive(ctx, tl, 3)
			next := filepath.Join(filepath.Dir(a.path), "next.tmp")
			writeGzip(t, next, "new-1", "new-2")
			setExportFailures(exp, 3)
			if err := os.Rename(next, a.path); err != nil {
				t.Fatal(err)
			}
			driveArchive(ctx, tl, 10)
			a.wantCutArchive(t, exp.get(), "new-1", "new-2")
			wantArchiveLoss(t, loss, 1, "after the replacement")
			if tl.files[a.path].f != nil {
				t.Error("a descriptor is still held")
			}
		})
	}
}

// An archive cut inside a line over the size limit is waiting for that line's
// end, which a replacement rules out.
func TestReplacedArchiveCutInsideAnOversizedLineIsRead(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss, oversized := archiveLoss(), obs.LogOversizedDropped.Value()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.cfg.MaxEntryBytes = 64
	var long strings.Builder
	for i := range 600 {
		fmt.Fprintf(&long, "%x", sha256.Sum256([]byte{byte(i), byte(i >> 8)}))
	}
	a := archiveOf(t, filepath.Join(dir, "app.log.gz"), "first", long.String(), "last")
	a.growTo(t, a.part(1, 2))
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 3)
	replaceArchive(t, a.path, "new")
	driveArchive(ctx, tl, 5)
	if got, want := exp.get(), []string{"first", "new"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
	wantArchiveLoss(t, loss, 1, "after the replacement")
	if got := obs.LogOversizedDropped.Value() - oversized; got != 1 {
		t.Errorf("LogOversizedDropped moved by %v, want 1", got)
	}
	if tl.files[a.path].f != nil {
		t.Error("a descriptor is still held")
	}
}

// Rewriting in place destroys the unfinished line, so only whole lines of the
// old stream ship.
func TestIncompleteArchiveRewrittenInPlaceIsCountedOnce(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	tl, a := startIncomplete(t, exp, time.Hour)
	delivered := exp.get()
	writeGzip(t, a.path, "new-1", "new-2")
	driveArchive(ctx, tl, 10)
	if got, want := exp.get(), append(delivered, "new-1", "new-2"); !slices.Equal(got, want) {
		t.Fatalf("exported %d records ending in %q, want the old whole lines and the new archive", len(got), got[len(got)-2:])
	}
	wantArchiveLoss(t, loss, 1, "after the rewrite")
}

func TestRateLimitedIncompleteArchiveIsReadToItsEnd(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	tl.cfg.RateLimit, tl.cfg.RateBurst = 40, 40
	loss := archiveLoss()
	a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
	a.growTo(t, a.part(1, 2))
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 2)
	if !tl.files[a.path].limited {
		t.Fatal("setup: the archive is not paused")
	}
	a.growTo(t, len(a.data))
	for range 20 {
		refillTokens(tl)
		driveArchive(ctx, tl, 1)
	}
	a.wantAllLines(t, exp.get())
	wantArchiveLoss(t, loss, 0, "after completion")
}

// A finished archive whose last line has no newline keeps its descriptor for
// that line. An archive taking its name must still be read.
func TestReplacedArchiveWithUnterminatedLastLineIsRead(t *testing.T) {
	ctx := context.Background()
	exp := &fakeExporter{}
	loss := archiveLoss()
	dir := t.TempDir()
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	writeGzipRaw(t, path, "old\ntorn")
	tl.scanDir(tl.loadCheckpoints(), true)
	driveArchive(ctx, tl, 3)
	next := filepath.Join(dir, "next.tmp")
	writeGzip(t, next, "new")
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
	driveArchive(ctx, tl, 5)
	if got, want := exp.get(), []string{"old", "torn", "new"}; !slices.Equal(got, want) {
		t.Fatalf("exported %q, want %q", got, want)
	}
	wantArchiveLoss(t, loss, 0, "after the replacement")
}

// An archive deleted before its header was whole was opened, so it counts as
// incomplete; one deleted before its first open counts as never opened. Neither
// counts as both, nor does one replaced and then deleted.
func TestDeletedArchiveIsCountedByOneCounter(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		written          int
		opened, replaced bool
		incomplete, lost float64
	}{
		"empty":                         {written: 0, opened: true, incomplete: 1},
		"part of the header":            {written: 5, opened: true, incomplete: 1},
		"cut lines":                     {written: 5000, opened: true, incomplete: 1},
		"never opened":                  {written: 5000, lost: 1},
		"never opened, first replaced":  {written: 5000, replaced: true, lost: 2},
		"opened, replaced, then absent": {written: 5000, opened: true, replaced: true, incomplete: 1},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			tl := newArchiveTailer(dir, &fakeExporter{})
			loss := archiveLoss()
			a := newGrowingArchive(t, filepath.Join(dir, "app.log.gz"), "a")
			a.growTo(t, tc.written)
			tl.scanDir(tl.loadCheckpoints(), true)
			if tc.opened {
				driveArchive(ctx, tl, 3)
			} else {
				tl.files[a.path].resolved = true
			}
			if tc.replaced {
				next := filepath.Join(dir, "next.tmp")
				writeGzip(t, next, "new")
				if err := os.Rename(next, a.path); err != nil {
					t.Fatal(err)
				}
				tl.scanDir(nil, false)
				if tc.opened {
					driveArchive(ctx, tl, 5)
				}
			}
			if err := os.Remove(a.path); err != nil {
				t.Fatal(err)
			}
			driveArchive(ctx, tl, 5)
			if incomplete, lost := loss(); incomplete != tc.incomplete || lost != tc.lost {
				t.Errorf("counted %v as incomplete and %v as lost, want %v and %v", incomplete, lost, tc.incomplete, tc.lost)
			}
			if len(tl.files) != 0 {
				t.Error("the deleted archive is still tracked")
			}
		})
	}
}
