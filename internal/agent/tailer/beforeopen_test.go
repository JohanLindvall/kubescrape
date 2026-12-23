// SPDX-License-Identifier: MIT

package tailer

// Files that are rotated, replaced or deleted before the tailer first opens
// them, typically while their metadata is still unresolved.

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// lossDelta reports how far the counters a file lost or rotated before its
// first open may move have moved since the call.
func lossDelta() func() (prefixLost, unresolvedLost, rotations float64) {
	p, u, r := obs.LogPrefixLost.Value(), obs.LogUnresolvedLost.Value(), obs.LogRotations.Value()
	return func() (float64, float64, float64) {
		return obs.LogPrefixLost.Value() - p, obs.LogUnresolvedLost.Value() - u, obs.LogRotations.Value() - r
	}
}

func wantLoss(t *testing.T, delta func() (float64, float64, float64), prefixLost, unresolvedLost, rotations float64) {
	t.Helper()
	if p, u, r := delta(); p != prefixLost || u != unresolvedLost || r != rotations {
		t.Fatalf("prefix lost %v, unresolved lost %v, rotations %v; want %v, %v, %v",
			p, u, r, prefixLost, unresolvedLost, rotations)
	}
}

// blockedTailer has completed its startup scan, so files written from here on
// are new, and resolves no metadata until unblock.
func blockedTailer(dir string, exp *fakeExporter) *Tailer {
	tl := driveTailer(dir, exp)
	tl.cfg.Metadata = &flakyMeta{fails: 1 << 30}
	tl.scanDir(tl.loadCheckpoints(), true)
	return tl
}

func unblock(tl *Tailer, md MetadataSource) {
	tl.cfg.Metadata = md
	for _, f := range tl.files {
		f.nextMetaTry = time.Time{}
	}
}

func pass(ctx context.Context, tl *Tailer, n int) {
	for range n {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
}

func TestRotationsBeforeFirstOpenAreRecovered(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := blockedTailer(dir, exp)
	delta := lossDelta()

	writeLog(t, dir, timeNowCRI()+" stdout F first")
	pass(ctx, tl, 2)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F second")
	pass(ctx, tl, 2)
	rotateAway(t, dir, 2)
	writeLog(t, dir, timeNowCRI()+" stdout F third")
	pass(ctx, tl, 2)
	// This one no discovery pass sees; the first open does.
	rotateAway(t, dir, 3)
	writeLog(t, dir, timeNowCRI()+" stdout F fourth")

	unblock(tl, fakeMeta{})
	tl.sweep(ctx, true)
	tl.flush(ctx)
	pass(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"first", "second", "third", "fourth"}) {
		t.Fatalf("exported %v, want every incarnation once, in order", got)
	}
	wantLoss(t, delta, 0, 0, 3)
}

func TestPrunedRotationBeforeFirstOpenIsCountedOnce(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := blockedTailer(dir, exp)
	delta := lossDelta()

	writeLog(t, dir, timeNowCRI()+" stdout F first")
	pass(ctx, tl, 1)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F second")
	pass(ctx, tl, 1)
	if err := os.Remove(filepath.Join(dir, logName+".1")); err != nil {
		t.Fatal(err)
	}

	unblock(tl, fakeMeta{})
	pass(ctx, tl, 4)
	if got := exp.get(); !slices.Equal(got, []string{"second"}) {
		t.Fatalf("exported %v, want the live file's line", got)
	}
	wantLoss(t, delta, 1, 0, 1)
}

func TestRotationOfAnUnopenedFileDuringARestartIsRecovered(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	posPath := filepath.Join(t.TempDir(), "pos.json")
	tl := blockedTailer(dir, &fakeExporter{})
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	writeLog(t, dir, timeNowCRI()+" stdout F first")
	pass(ctx, tl, 1)
	tl.saveCheckpoints()

	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F second")
	delta := lossDelta()
	exp := &fakeExporter{}
	tl = driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, posPath)
	tl.scanDir(tl.loadCheckpoints(), true)
	pass(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("exported %v, want both incarnations", got)
	}
	wantLoss(t, delta, 0, 0, 1)
}

// The offset a file skipped as history gets is that file's size, and means
// nothing in the file that replaces it.
func TestHistorySkipDoesNotApplyToAReplacement(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	writeLog(t, dir, timeNowCRI()+" stdout F history")
	tl := blockedTailer(dir, exp)
	delta := lossDelta()

	writeLog(t, dir, timeNowCRI()+" stdout F appended")
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F new-one", timeNowCRI()+" stdout F new-two")
	pass(ctx, tl, 1)
	unblock(tl, fakeMeta{})
	pass(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"appended", "new-one", "new-two"}) {
		t.Fatalf("exported %v, want all but the skipped history", got)
	}
	wantLoss(t, delta, 0, 0, 1)
}

func replaceArchive(t *testing.T, path string, lines ...string) {
	t.Helper()
	writeGzip(t, path+".new", lines...)
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveReplacedBeforeFirstOpenIsCountedLost(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "app.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	delta := lossDelta()

	writeGzip(t, path, "first")
	tl.scanDir(nil, false)
	replaceArchive(t, path, "second") // seen by discovery
	tl.scanDir(nil, false)
	replaceArchive(t, path, "third") // seen by the first open
	tl.sweep(ctx, true)
	tl.flush(ctx)
	pass(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"third"}) {
		t.Fatalf("exported %v, want the archive now at the path, whole", got)
	}
	wantLoss(t, delta, 2, 0, 2)
}

// A quarantined non-gzip file held nothing the tailer could have delivered.
func TestReplacedNonGzipFileIsNotCountedLost(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	path := filepath.Join(dir, "bad.log.gz")
	tl.scanDir(tl.loadCheckpoints(), true)
	delta := lossDelta()
	if err := os.WriteFile(path, []byte("this is not gzip"), 0o644); err != nil {
		t.Fatal(err)
	}
	pass(ctx, tl, 2)
	replaceArchive(t, path, "valid")
	pass(ctx, tl, 3)
	if got := exp.get(); !slices.Equal(got, []string{"valid"}) {
		t.Fatalf("exported %v, want the replacement's line", got)
	}
	wantLoss(t, delta, 0, 0, 0)
}

// Exclusion is the workload's choice: neither a rotation nor the deletion of
// its file is a loss, whether it happens before or after the exclusion is known.
func TestExcludedFileRotatedBeforeFirstOpenIsNotALoss(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := blockedTailer(dir, exp)
	delta := lossDelta()

	writeLog(t, dir, timeNowCRI()+" stdout F first")
	pass(ctx, tl, 1)
	rotateAway(t, dir, 1)
	if err := os.Remove(filepath.Join(dir, logName+".1")); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F second", timeNowCRI()+" stdout F more")
	pass(ctx, tl, 1)
	unblock(tl, annotatedMeta{annotation: `{"exclude": true}`})
	pass(ctx, tl, 1)
	rotateAway(t, dir, 2)
	if err := os.Remove(filepath.Join(dir, logName+".2")); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F third")
	pass(ctx, tl, 2)
	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	pass(ctx, tl, 3)
	if len(tl.files) != 0 || len(exp.get()) != 0 {
		t.Fatalf("tracked %d files, exported %v; want the excluded file released unread", len(tl.files), exp.get())
	}
	if p, u, _ := delta(); p != 0 || u != 0 {
		t.Fatalf("prefix lost %v, unresolved lost %v for an excluded file, want 0", p, u)
	}
}
