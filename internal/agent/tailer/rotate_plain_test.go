// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
)

// drivePlainTailer has a plain (non-containerd) source and flushes only when told to.
func drivePlainTailer(dir string, exp *fakeExporter) *Tailer {
	tl := New(Config{
		Sources: []Source{{
			Name:    "host",
			Include: []string{filepath.Join(dir, "*.log")},
		}},
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		NodeInfo:      func() *attrs.NodeInfo { return &attrs.NodeInfo{Name: "node1"} },
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond
	return tl
}

func hasRecord(got []string, s string) bool {
	return slices.Contains(got, s)
}

// When a rename rotation's export fails, the rotated-away inode is the only copy of the
// lines fed but not committed. feedPlainLine must advance lastEnd like feedLine: otherwise
// fedEnd() equals committed and no segment is recorded.
func TestPlainRotationExportFailureNoLoss(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := drivePlainTailer(dir, exp)
	ctx := context.Background()
	path := filepath.Join(dir, "app.log")

	// Two lines in the old inode, read into the batch.
	writeLines(t, path, "a", "b")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	if !emitted(tl, "a") || !emitted(tl, "b") {
		t.Fatalf("expected a,b in batch, got %v", bodies(tl))
	}

	// A rename rotation.
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeLines(t, path, "c", "d")

	// The sweep detects it and records a segment for the old inode's [committed, fedEnd).
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	// The export fails, so the old inode is read again through the segment.
	exp.fail = 3 // all 3 attempts, so failBatch rewinds
	tl.flush(ctx)

	// The new inode's lines must ship too.
	driveUntil(t, ctx, tl, func() bool {
		g := exp.get()
		return hasRecord(g, "c") && hasRecord(g, "d")
	}, "c,d shipped")

	got := exp.get()
	if !hasRecord(got, "a") || !hasRecord(got, "b") {
		t.Errorf("DATA LOSS: a=%v b=%v were never delivered after plain rename rotation + export failure; records=%v",
			hasRecord(got, "a"), hasRecord(got, "b"), got)
	}
}

// The same on the containerd path.
func TestContainerdRotationExportFailureNoLoss(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	ts := timeNowCRI()

	writeLog(t, dir, ts+" stdout F a", ts+" stdout F b")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, ts+" stdout F c", ts+" stdout F d")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	exp.fail = 3
	tl.flush(ctx)

	driveUntil(t, ctx, tl, func() bool {
		g := exp.get()
		return hasRecord(g, "c") && hasRecord(g, "d")
	}, "c,d shipped")

	got := exp.get()
	if !hasRecord(got, "a") || !hasRecord(got, "b") {
		t.Errorf("containerd lost data too: a=%v b=%v records=%v", hasRecord(got, "a"), hasRecord(got, "b"), got)
	}
}
