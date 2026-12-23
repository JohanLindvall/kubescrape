// SPDX-License-Identifier: MIT

package tailer

// What happens to bytes a capped drain did not reach, and which loss counter covers them.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// capTailer has a small read budget and a tiny drain cap, so a rotation leaves an
// undrained remainder without a huge file.
func capTailer(dir string, exp *fakeExporter, sweepBytes int, drainCap int64) *Tailer {
	tl := New(Config{
		Dir:              dir,
		PollInterval:     20 * time.Millisecond,
		FlushInterval:    time.Millisecond,
		BatchSize:        1 << 20, // the test flushes
		MaxBytesPerSweep: sweepBytes,
		MetadataWait:     time.Second,
		Metadata:         fakeMeta{},
		Exporter:         exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.drainCap = drainCap
	return tl
}

// The drain cap bounds one drain call. Reporting it as EOF would complete the rotation and
// lose everything past the cap uncounted.
func TestDrainCapReplaysTheRemainderInsteadOfAbandoningIt(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	// drainReader reads 64 KiB chunks and checks the cap between them, so the file must be
	// well over one chunk to leave a remainder.
	tl := capTailer(dir, exp, 4096, 8192)
	tl.scanDir(tl.loadCheckpoints(), true)

	const lines = 2000
	ts := timeNowCRI()
	body := strings.Repeat("x", 80)
	all := make([]string, 0, lines)
	for i := range lines {
		all = append(all, fmt.Sprintf("%s stdout F %04d %s", ts, i, body))
	}
	writeLog(t, dir, all...)
	tl.scanDir(nil, false)

	prefixLost, tornBefore := obs.LogPrefixLost.Value(), obs.LogTornFinalLines.Value()
	tl.sweep(ctx, true) // reads MaxBytesPerSweep only
	tl.flush(ctx)

	rotateAway(t, dir, 1)
	writeLog(t, dir, ts+" stdout F after-rotation")

	driveUntil(t, ctx, tl, func() bool {
		for _, r := range exp.get() {
			if strings.Contains(r, "after-rotation") {
				return true
			}
		}
		return false
	}, "the post-rotation line to export")

	seen := map[string]bool{}
	for _, r := range exp.get() {
		if len(r) >= 4 {
			seen[r[:4]] = true
		}
	}
	var missing []string
	for i := range lines {
		if k := fmt.Sprintf("%04d", i); !seen[k] {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("%d of %d lines never exported (first missing %v); prefix_lost moved by %v",
			len(missing), lines, missing[:min(5, len(missing))], obs.LogPrefixLost.Value()-prefixLost)
	}
	// The remainder was replayed, so nothing is lost. That includes the torn-final-line
	// counter: the segment replay re-reads the fragment at the cap.
	if got := obs.LogPrefixLost.Value() - prefixLost; got != 0 {
		t.Fatalf("kubescrape_log_prefix_lost_total moved by %v for a remainder that was fully delivered", got)
	}
	if got := obs.LogTornFinalLines.Value() - tornBefore; got != 0 {
		t.Fatalf("kubescrape_log_torn_final_lines_total moved by %v for a fragment the replay completed", got)
	}
}

// Settling releases the fd, the only handle to an unlinked inode, so a drain that stopped
// at the cap must not stamp goneEnd.
func TestGoneFileDrainCapDoesNotSettleWithBytesUnread(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := capTailer(dir, exp, 4096, 8192)
	tl.goneGrace = 0 // test the cap, not the grace before it
	tl.scanDir(tl.loadCheckpoints(), true)

	const lines = 2000
	ts := timeNowCRI()
	body := strings.Repeat("y", 80)
	all := make([]string, 0, lines)
	for i := range lines {
		all = append(all, fmt.Sprintf("%s stdout F %04d %s", ts, i, body))
	}
	writeLog(t, dir, all...)
	tl.scanDir(nil, false)

	tl.sweep(ctx, true)
	tl.flush(ctx)

	// What is left is reachable only through the held fd.
	if err := os.Remove(filepath.Join(dir, logName)); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool {
		return len(tl.files) == 0
	}, "the gone file to settle and release")

	seen := map[string]bool{}
	for _, r := range exp.get() {
		if len(r) >= 4 {
			seen[r[:4]] = true
		}
	}
	for i := range lines {
		if k := fmt.Sprintf("%04d", i); !seen[k] {
			t.Fatalf("line %s of %d was never exported: the gone drain settled with bytes still behind its fd", k, lines)
		}
	}
}

// One line moves one loss counter: the fragment left of an oversized line is the tail of a
// line already counted by obs.LogOversizedDropped, not a torn final line.
func TestOversizedLineRemainderIsNotCountedAsATornFinalLine(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.MaxEntryBytes = 1024
	tl.scanDir(tl.loadCheckpoints(), true)

	// No newline: consume discards the prefix and leaves the rest pending with
	// f.discarding set.
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, []byte(strings.Repeat("z", 200_000)), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)

	overBefore, tornBefore := obs.LogOversizedDropped.Value(), obs.LogTornFinalLines.Value()
	tl.sweep(ctx, true)
	tl.flush(ctx)
	f := tl.files[path]
	if f == nil || !f.discarding || len(f.pending) == 0 {
		t.Fatalf("setup: want a discarding file with a pending remainder, got %+v", f)
	}
	if got := obs.LogOversizedDropped.Value() - overBefore; got != 1 {
		t.Fatalf("setup: oversized_dropped moved by %v, want 1", got)
	}

	rotateAway(t, dir, 1)
	writeLog(t, dir, timeNowCRI()+" stdout F next")
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "next")
	}, "the post-rotation line to export")

	if got := obs.LogTornFinalLines.Value() - tornBefore; got != 0 {
		t.Fatalf("one oversized line also moved kubescrape_log_torn_final_lines_total by %v (oversized moved by %v)",
			got, obs.LogOversizedDropped.Value()-overBefore)
	}
}

// A rotation whose drain stops at the cap purges nothing, so an older segment whose lines
// are still in the unflushed batch must not be replayed: every line would be delivered
// twice.
func TestDrainCapAbortDoesNotReplayAnOlderFedSegment(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := capTailer(dir, exp, 4096, 8192)
	tl.scanDir(tl.loadCheckpoints(), true)

	ts := timeNowCRI()
	writeLog(t, dir, ts+" stdout F A0", ts+" stdout F A1", ts+" stdout F A2")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // A0..A2 fed; nothing flushes (the test flushes)

	// The first rotation is fully drained: A becomes a fed segment whose entries sit in
	// the batch.
	rotateAway(t, dir, 1)
	const lines = 2000
	body := strings.Repeat("x", 80)
	big := make([]string, 0, lines)
	for i := range lines {
		big = append(big, fmt.Sprintf("%s stdout F %04d %s", ts, i, body))
	}
	writeLog(t, dir, big...)
	tl.sweep(ctx, true)
	path := filepath.Join(dir, logName)
	f := tl.files[path]
	if len(f.segments) != 1 || !f.segmentsFed {
		t.Fatalf("setup: want one fed segment after the first rotation, got %d (fed=%v)", len(f.segments), f.segmentsFed)
	}

	// B is far larger than the drain cap, so reopen takes its aborted arm.
	rotateAway(t, dir, 2)
	writeLog(t, dir, ts+" stdout F after-rotation")
	tl.sweep(ctx, true)

	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "after-rotation") && len(f.segments) == 0
	}, "the post-rotation line exported and every segment retired")

	counts := map[string]int{}
	for _, r := range exp.get() {
		counts[r]++
	}
	for _, a := range []string{"A0", "A1", "A2"} {
		if counts[a] != 1 {
			t.Fatalf("%s exported %d times, want exactly once: the older fed segment was replayed after a "+
				"cap-aborted drain", a, counts[a])
		}
	}
	seen := map[string]bool{}
	for r := range counts {
		if len(r) >= 4 {
			seen[r[:4]] = true
		}
	}
	for i := range lines {
		if k := fmt.Sprintf("%04d", i); !seen[k] {
			t.Fatalf("line %s of the cap-drained incarnation never exported", k)
		}
	}
}
