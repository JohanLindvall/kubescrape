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

// losses are the counters a file lost or rotated before its first open may move.
type losses struct{ prefix, unresolved, rotations float64 }

func countedLosses() losses {
	return losses{obs.LogPrefixLost.Value(), obs.LogUnresolvedLost.Value(), obs.LogRotations.Value()}
}

// lossDelta reports how far the counters have moved since the call.
func lossDelta() func() losses {
	before := countedLosses()
	return func() losses {
		now := countedLosses()
		return losses{now.prefix - before.prefix, now.unresolved - before.unresolved, now.rotations - before.rotations}
	}
}

func wantLoss(t *testing.T, delta func() losses, want losses) {
	t.Helper()
	if got := delta(); got != want {
		t.Fatalf("losses %+v, want %+v", got, want)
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
	wantLoss(t, delta, losses{rotations: 3})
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
	wantLoss(t, delta, losses{prefix: 1, rotations: 1})
}

// An unopened file is known by its inode alone. Once a later incarnation has
// that inode too, the earlier one is gone and must not be replayed from it.
func TestRotationBeforeFirstOpenWhoseInodeWasReusedIsLost(t *testing.T) {
	for _, tc := range []struct {
		name         string
		reusedByLive bool
	}{
		{"by the live file", true},
		{"by a rotated file", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			rotateAway(t, dir, 2)
			writeLog(t, dir, timeNowCRI()+" stdout F third-a", timeNowCRI()+" stdout F third-b")
			pass(ctx, tl, 1)
			if err := os.Remove(filepath.Join(dir, logName+".1")); err != nil {
				t.Fatal(err)
			}
			// Whether the file system reuses the freed inode is its own choice,
			// so the reuse is recorded here.
			f := tl.files[filepath.Join(dir, logName)]
			f.segments[0].inode = f.segments[1].inode
			if tc.reusedByLive {
				f.segments[0].inode = f.inode
			}

			unblock(tl, fakeMeta{})
			pass(ctx, tl, 4)
			if got, want := exp.get(), []string{"second", "third-a", "third-b"}; !slices.Equal(got, want) {
				t.Fatalf("exported %v, want %v", got, want)
			}
			wantLoss(t, delta, losses{prefix: 1, rotations: 2})
		})
	}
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
	wantLoss(t, delta, losses{rotations: 1})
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
	wantLoss(t, delta, losses{rotations: 1})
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
	wantLoss(t, delta, losses{prefix: 2, rotations: 2})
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
	wantLoss(t, delta, losses{})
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
	if got := delta(); got.prefix != 0 || got.unresolved != 0 {
		t.Fatalf("losses %+v for an excluded file, want none", got)
	}
}

func TestFileDeletedBeforeFirstOpenIsCountedOnce(t *testing.T) {
	line := func(body string) string { return timeNowCRI() + " stdout F " + body }
	for _, tc := range []struct {
		name                       string
		metadata                   MetadataSource
		readFirst                  bool
		prefixLost, unresolvedLost float64
	}{
		{name: "never opened", metadata: fakeMeta{}, prefixLost: 1},
		{name: "read before the deletion", metadata: fakeMeta{}, readFirst: true},
		{name: "never resolved", metadata: &flakyMeta{fails: 1 << 30}, unresolvedLost: 1},
		{name: "excluded", metadata: annotatedMeta{annotation: `{"exclude": true}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			tl := driveTailer(dir, &fakeExporter{})
			tl.cfg.Metadata = tc.metadata
			tl.scanDir(tl.loadCheckpoints(), true)
			delta := lossDelta()

			writeLog(t, dir, line("only"))
			tl.scanDir(nil, false)
			if tc.readFirst {
				pass(ctx, tl, 1)
			}
			if err := os.Remove(filepath.Join(dir, logName)); err != nil {
				t.Fatal(err)
			}
			tl.sweep(ctx, true)
			pass(ctx, tl, 4)
			if len(tl.files) != 0 {
				t.Fatal("the deleted file is still tracked")
			}
			wantLoss(t, delta, losses{prefix: tc.prefixLost, unresolved: tc.unresolvedLost})
		})
	}
}

// The deleted incarnation is lost and the one rotated away before it is not,
// however many sweeps the replay takes to export.
func TestFileRotatedThenDeletedBeforeFirstOpen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := blockedTailer(dir, exp)
	delta := lossDelta()
	writeLog(t, dir, timeNowCRI()+" stdout F first")
	pass(ctx, tl, 1)
	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F second")
	tl.scanDir(nil, false)
	unblock(tl, fakeMeta{})
	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	exp.fail = 6 // two failed flushes of three attempts
	tl.sweep(ctx, true)
	pass(ctx, tl, 5)
	if got := exp.get(); !slices.Equal(got, []string{"first"}) {
		t.Fatalf("exported %v, want the rotated incarnation", got)
	}
	if len(tl.files) != 0 {
		t.Fatal("the deleted file is still tracked")
	}
	wantLoss(t, delta, losses{prefix: 1, rotations: 1})
}

func TestArchiveDeletedBeforeFirstOpen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newArchiveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	delta := lossDelta()

	unread, stray := filepath.Join(dir, "unread.log.gz"), filepath.Join(dir, "stray.log.gz")
	if err := os.WriteFile(stray, []byte("this is not gzip"), 0o644); err != nil {
		t.Fatal(err)
	}
	pass(ctx, tl, 1)
	writeGzip(t, unread, "line")
	tl.scanDir(nil, false)
	for _, path := range []string{unread, stray} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	tl.sweep(ctx, true)
	pass(ctx, tl, 3)
	if len(tl.files) != 0 {
		t.Fatal("the deleted archives are still tracked")
	}
	wantLoss(t, delta, losses{prefix: 1}) // the unread archive, not the stray file
}
