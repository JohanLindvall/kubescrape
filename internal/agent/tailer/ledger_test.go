// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// Hashing in chunks must equal hashing the whole head: otherwise persisted fingerprints
// stop matching and a restart reads every file as replaced.
func TestFingerprintIsTheWholeHeadHashAcrossChunks(t *testing.T) {
	content := make([]byte, 3*fingerprintChunk+123)
	for i := range content {
		content[i] = byte(i*7 + i/251)
	}
	path := filepath.Join(t.TempDir(), "head")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	for _, n := range []int64{1, 1024, fingerprintChunk - 1, fingerprintChunk, fingerprintChunk + 1,
		2*fingerprintChunk + 17, int64(len(content)), int64(len(content)) + 5000} {
		fp, err := computeFingerprint(fh, n)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		head := content[:min(n, int64(len(content)))]
		h := fnv.New64a()
		_, _ = h.Write(head)
		if want := (fingerprint{Len: int64(len(head)), Hash: h.Sum64()}); fp != want {
			t.Errorf("n=%d: fingerprint = %+v, want the whole-head hash %+v", n, fp, want)
		}
		if !fp.matches(fh) {
			t.Errorf("n=%d: a fingerprint does not match the file it was taken from", n)
		}
	}
}

// fp.matches runs before every read of an active file whose mtime moved.
func TestFingerprintMatchesIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	path := filepath.Join(t.TempDir(), "head")
	if err := os.WriteFile(path, make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}
	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	fp, err := computeFingerprint(fh, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if !fp.matches(fh) {
			t.Fatal("fingerprint does not match its own file")
		}
	}); allocs != 0 {
		t.Fatalf("fp.matches allocates %v times per call, want 0", allocs)
	}
}

func TestFingerprintGuardsCheckpointResume(t *testing.T) {
	dir := t.TempDir()
	cpDir := t.TempDir()
	cp := filepath.Join(cpDir, "checkpoints.json")
	path := filepath.Join(dir, logName)

	// The first run commits past line one.
	writeLog(t, dir, "2026-07-05T09:00:00Z stdout F old-one", "2026-07-05T09:00:01Z stdout F old-two")
	exp1 := &fakeExporter{}
	tl1 := newTestTailer(dir, cp, exp1)
	tl1.cfg.FingerprintBytes = 64
	stop1 := startTailer(t, tl1)
	// A pre-existing file is skipped to its end, so append something to commit.
	writeLog(t, dir, "2026-07-05T09:00:02Z stdout F old-three")
	testsupport.WaitFor(t, "first run record", func() bool { return len(exp1.get()) == 1 })
	stop1()

	// Different content, longer than the committed offset. The inode may be reused, so the
	// fingerprint must catch the replacement.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir,
		"2026-07-06T09:00:00Z stdout F new-one",
		"2026-07-06T09:00:01Z stdout F new-two",
		"2026-07-06T09:00:02Z stdout F new-three",
		"2026-07-06T09:00:03Z stdout F new-four",
	)

	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, cp, exp2)
	tl2.cfg.FingerprintBytes = 64
	stop2 := startTailer(t, tl2)
	defer stop2()
	// Read from the top, not from the stale offset.
	testsupport.WaitFor(t, "replacement read from zero", func() bool { return len(exp2.get()) == 4 })
	if got := exp2.get(); got[0] != "new-one" {
		t.Fatalf("records = %v", got)
	}
}

func TestFingerprintAllowsResume(t *testing.T) {
	dir := t.TempDir()
	cp := filepath.Join(t.TempDir(), "checkpoints.json")

	exp1 := &fakeExporter{}
	tl1 := newTestTailer(dir, cp, exp1)
	tl1.cfg.FingerprintBytes = 64
	stop1 := startTailer(t, tl1)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one", "2026-07-05T10:00:01Z stdout F two")
	testsupport.WaitFor(t, "first run records", func() bool { return len(exp1.get()) == 2 })
	stop1()

	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F three")
	exp2 := &fakeExporter{}
	tl2 := newTestTailer(dir, cp, exp2)
	tl2.cfg.FingerprintBytes = 64
	stop2 := startTailer(t, tl2)
	defer stop2()
	testsupport.WaitFor(t, "resumed record", func() bool { return len(exp2.get()) == 1 })
	if got := exp2.get(); got[0] != "three" {
		t.Fatalf("records = %v (history re-ingested?)", got)
	}
}

// saveCheckpoints extends the fingerprint of a file shorter than FingerprintBytes. After a
// copytruncate it must not adopt the new content's head: readFile's guard would match and
// the read would resume mid-file.
func TestCheckpointFingerprintKeepsCopyTruncateGuard(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, filepath.Join(t.TempDir(), "cp.json"), exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F old-1",
		"2026-07-05T10:00:01Z stdout F old-2",
		"2026-07-05T10:00:02Z stdout F old-3")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx) // committed == readPos, well under the fingerprint length

	// Copytruncate: same inode, refilled past the read offset.
	time.Sleep(20 * time.Millisecond)
	fh, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 10; i++ {
		if _, err := fmt.Fprintf(fh, "2026-07-05T10:01:%02dZ stdout F new-%02d\n", i, i); err != nil {
			t.Fatal(err)
		}
	}
	_ = fh.Close()

	// A checkpoint lands before the next sweep.
	tl.saveCheckpoints()

	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	t.Logf("EXPORTED: %v", got)
	for _, want := range []string{"new-01", "new-02", "new-03"} {
		if !slices.Contains(got, want) {
			t.Errorf("copytruncate prefix line %q lost: saveCheckpoints re-fingerprinted the file "+
				"(fp.Len < FingerprintBytes) and blinded readFile's pre-read guard (got %v)", want, got)
		}
	}
}

// The read path must extend fingerprints too: without a checkpoint store, a file first
// opened empty would keep a fingerprint that matches anything.
func TestFingerprintExtendsWithoutCheckpointStore(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp) // no positions store

	tl.scanDir(tl.loadCheckpoints(), true)
	// Discovered empty: fp.Len == 0.
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	line1 := "2026-07-05T10:00:00Z stdout F aaaa\n"
	if err := os.WriteFile(path, []byte(line1), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := exp.get(); !slices.Contains(got, "aaaa") {
		t.Fatalf("first line missing: %v", got)
	}
	f := tl.files[path]
	if f.fp.Len == 0 {
		t.Fatal("fingerprint never extended without a checkpoint store")
	}

	// A copytruncate to the same length, with the mtime moved.
	line2 := "2026-07-05T10:00:09Z stdout F bbbb\n"
	if len(line2) != len(line1) {
		t.Fatal("test geometry: lines must be same length")
	}
	if err := os.WriteFile(path, []byte(line2), 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "bbbb") },
		"same-size rewrite detected (fingerprint not blind)")
}

// FingerprintBytes < 0 makes the inode alone the identity. Resume and rename rotations
// must still work.
func TestNegativeFingerprintBytesInodeOnlyIdentity(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	ckpt := filepath.Join(dir, "ckpt.json")
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, ckpt)
	tl.cfg.FingerprintBytes = -1

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	// Restart on the same inode: resume.
	exp2 := &fakeExporter{}
	tl2 := driveTailer(dir, exp2)
	tl2.cfg.Positions = mustOpenPositions(t, ckpt)
	tl2.cfg.FingerprintBytes = -1
	tl2.scanDir(tl2.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F two")
	tl2.scanDir(nil, false)
	tl2.sweep(ctx, true)
	tl2.flush(ctx)
	if got := exp2.get(); !slices.Equal(got, []string{"two"}) {
		t.Fatalf("inode-only resume exports = %v, want [two]", got)
	}

	// A new inode at the path is read from zero.
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:02Z stdout F three")
	for i := 0; i < 3 && !slices.Contains(exp2.get(), "three"); i++ {
		tl2.sweep(ctx, true)
		tl2.flush(ctx)
	}
	if got := exp2.get(); !slices.Contains(got, "three") {
		t.Fatalf("rotation missed under inode-only identity: %v", got)
	}
}

// pos.less orders by segment first. By offset alone, an item buffered at a new segment's
// low offset would be the watermark, and the older segment would retire with its lines
// still buffered: its fd closed and its checkpoint entry dropped.
//
// Trace joining is off, so only CRI fragment runs are buffered:
//
//   - segment 1 (old inode): alpha [0, a) and beta [b, c) are in the batch; the stdout
//     fragment at [a, b) opens a run;
//   - a rename rotation carries the pipeline and records segment 1 as {0, c};
//   - segment 2 (new inode): a stderr fragment opens a run at offset 0.
//
// The watermark must be {seg 1, off a}.
func TestWatermarkOrdersBySegmentBeforeOffset(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true) // no files yet: the next one is new

	ts := timeNowCRI() // near now, or the age-out tears the run
	l1 := ts + " stderr F alpha"
	l2 := ts + " stdout P frag"
	l3 := ts + " stderr F beta"
	a := int64(len(l1) + 1)
	b := a + int64(len(l2)+1)
	c := b + int64(len(l3)+1)

	writeLog(t, dir, l1, l2, l3)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	f := tl.files[path]
	if f == nil {
		t.Fatal("setup: file not tracked")
	}
	if !f.stStdout.hasRun || f.stStdout.runStart != (pos{seg: f.tail, off: a}) {
		t.Fatalf("setup: stdout run = %+v hasRun=%v, want an open run at offset %d",
			f.stStdout.runStart, f.stStdout.hasRun, a)
	}
	if len(tl.batch) != 2 {
		t.Fatalf("setup: batch = %v, want the two stderr entries", bodies(tl))
	}

	oldSeg := f.tail
	rotateAway(t, dir, 1)
	writeLog(t, dir, ts+" stderr P frag2")
	tl.sweep(ctx, true) // handles the rotation
	tl.sweep(ctx, true) // reads the new inode

	sg := f.segmentByID(oldSeg)
	if sg == nil {
		t.Fatalf("setup: no segment recorded for the rotated inode (segments %+v)", f.segments)
	}
	if sg.to != c || sg.committed != 0 {
		t.Fatalf("setup: segment %d = {committed %d, to %d}, want {0, %d}", oldSeg, sg.committed, sg.to, c)
	}
	if !f.stStdout.hasRun || f.stStdout.runStart != (pos{seg: oldSeg, off: a}) {
		t.Fatalf("setup: stdout run after the rotation = %+v hasRun=%v, want it still open at {%d, %d}",
			f.stStdout.runStart, f.stStdout.hasRun, oldSeg, a)
	}
	if !f.stStderr.hasRun || f.stStderr.runStart != (pos{seg: f.tail, off: 0}) {
		t.Fatalf("setup: stderr run in the new inode = %+v hasRun=%v, want {%d, 0}",
			f.stStderr.runStart, f.stStderr.hasRun, f.tail)
	}

	if wm, ok := f.watermark(); !ok || wm != (pos{seg: oldSeg, off: a}) {
		t.Errorf("watermark = %+v (ok=%v), want {seg %d, off %d}: the stdout run buffered in the OLD "+
			"segment precedes the stderr run at offset 0 of the new one", wm, ok, oldSeg, a)
	}

	// beta's end (c) is all segment 1 owes, so only the watermark clamp keeps the segment
	// alive.
	tl.flush(ctx)

	if sg := f.segmentByID(oldSeg); sg == nil {
		t.Fatalf("SEGMENT %d RETIRED with its lines still buffered: the stdout fragment run owns [%d, %d) "+
			"of the rotated-away inode, and retirement closed its fd and dropped its checkpoint entry",
			oldSeg, a, b)
	} else if sg.committed != a {
		t.Fatalf("segment %d committed = %d, want %d (clamped to the buffered stdout run)", oldSeg, sg.committed, a)
	}
}

// With segment 1 retired early, an export failure would purge the buffered stdout fragment
// with nothing to replay it from, and "rest" would ship without "frag".
func TestCarriedFragmentSurvivesARewindAfterRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)

	ts := timeNowCRI()
	writeLog(t, dir, ts+" stderr F alpha", ts+" stdout P frag", ts+" stderr F beta")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	f := tl.files[path]
	oldSeg := f.tail
	rotateAway(t, dir, 1)
	writeLog(t, dir, ts+" stderr P frag2")
	tl.sweep(ctx, true)
	tl.sweep(ctx, true)
	tl.flush(ctx) // the clamp must keep segment 1 alive

	// The stdout run completes in the new inode.
	writeLines(t, path, ts+" stdout F rest")
	tl.sweep(ctx, true)
	if !emitted(tl, "fragrest") {
		t.Fatalf("setup: joined stdout entry not in the batch: %v", bodies(tl))
	}

	// The export fails: the file rewinds and the pipeline is purged, so the prefix must
	// come back from the old segment.
	exp.fail = 3
	tl.flush(ctx)

	for range 6 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if slices.Contains(exp.get(), "fragrest") {
		return
	}
	t.Fatalf("the fragment buffered in segment %d was lost across the rewind (segment retired early, "+
		"fd closed, nothing to replay): exported %v", oldSeg, exp.get())
}
