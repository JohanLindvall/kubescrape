// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

type fakeMeta struct{}

func (fakeMeta) Container(_ context.Context, id string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	return &kubemeta.ContainerMetadata{
		ContainerID: id,
		Container:   kubemeta.Container{Name: "app", ID: id},
		Pod: kubemeta.Pod{
			Name: "pod1", Namespace: "ns1", UID: "uid1", NodeName: "node1",
			Labels: map[string]string{"app": "x"},
		},
	}, nil
}

type fakeExporter struct {
	mu         sync.Mutex
	permanentN int // reject this many exports for good
	fail       int // fail this many exports before succeeding
	records    []string
	full       []plog.Logs    // deep copies of the exported batches
	resAttrs   map[string]any // resource attributes of the last batch
	batches    int
	attempts   int // every ExportLogs call, including failed ones
}

func (f *fakeExporter) ExportLogs(_ context.Context, ld plog.Logs) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.permanentN > 0 {
		f.permanentN--
		return &otlpexport.HTTPStatusError{Code: 413}
	}
	if f.fail > 0 {
		f.fail--
		return errors.New("collector down")
	}
	f.batches++
	cp := plog.NewLogs()
	ld.CopyTo(cp)
	f.full = append(f.full, cp)
	for i := 0; i < ld.ResourceLogs().Len(); i++ {
		rl := ld.ResourceLogs().At(i)
		f.resAttrs = rl.Resource().Attributes().AsRaw()
		for j := 0; j < rl.ScopeLogs().Len(); j++ {
			lrs := rl.ScopeLogs().At(j).LogRecords()
			for k := 0; k < lrs.Len(); k++ {
				f.records = append(f.records, lrs.At(k).Body().Str())
			}
		}
	}
	return nil
}

func (f *fakeExporter) get() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.records...)
}

// batchSizes returns the record count of each exported batch, in order.
func (f *fakeExporter) batchSizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, 0, len(f.full))
	for _, ld := range f.full {
		out = append(out, ld.LogRecordCount())
	}
	return out
}

// record returns the exported log record at global index i.
func (f *fakeExporter) record(i int) (plog.LogRecord, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, ld := range f.full {
		for r := 0; r < ld.ResourceLogs().Len(); r++ {
			rl := ld.ResourceLogs().At(r)
			for s := 0; s < rl.ScopeLogs().Len(); s++ {
				lrs := rl.ScopeLogs().At(s).LogRecords()
				for k := 0; k < lrs.Len(); k++ {
					if n == i {
						return lrs.At(k), true
					}
					n++
				}
			}
		}
	}
	return plog.LogRecord{}, false
}

const logName = "pod1_ns1_app-0123456789abcdef.log"

func writeLog(t *testing.T, dir string, lines ...string) {
	t.Helper()
	writeLines(t, filepath.Join(dir, logName), lines...)
}

// testDirScanEvery is startTailer's discovery cadence (see defaultDirScanEvery).
const testDirScanEvery = 20 * time.Millisecond

func newTestTailer(dir, checkpoint string, exp *fakeExporter) *Tailer {
	var pos *positions.Store
	if checkpoint != "" {
		pos, _ = positions.Open(checkpoint)
	}
	tl := New(Config{
		Dir:           dir,
		Positions:     pos,
		PollInterval:  20 * time.Millisecond,
		FlushInterval: 50 * time.Millisecond,
		BatchSize:     1000,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	// Drain a vanished file on the sweep that finds it gone: the gone-drain tests assert
	// per sweep, and TestGoneGrace* covers the grace. A Run-driven rotation test needs
	// holdAcrossRotation.
	tl.goneGrace = 0
	return tl
}

// startTailer returns once the initial scan has closed initialScanned, so files created
// afterwards are new (read from the beginning) and not history (skipped to the end).
//
// It shortens the discovery cadence unless the test set its own: without a watcher a new
// file would wait out the production one.
func startTailer(t *testing.T, tl *Tailer) (stop func()) {
	t.Helper()
	if tl.dirScanEvery == defaultDirScanEvery {
		tl.dirScanEvery = testDirScanEvery
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	scanned := make(chan struct{})
	tl.initialScanned = scanned
	go func() { tl.Run(ctx); close(done) }()
	select {
	case <-scanned:
	case <-done:
		cancel()
		t.Fatal("the tailer's Run returned before its initial directory scan")
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for the tailer's initial directory scan")
	}
	return func() {
		cancel()
		<-done
	}
}

// driveUntil sweeps and flushes a tailer without a Run goroutine until cond holds, failing
// after 10s. testsupport.WaitFor is its twin for a running tailer.
func driveUntil(t *testing.T, ctx context.Context, tl *Tailer, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out driving until %s", what)
}

// refillTokens backdates each rate-limited file's bucket by a second. The limit itself
// stays low, so a pause cannot lapse on a slow machine.
func refillTokens(tl *Tailer) {
	for _, f := range tl.files {
		if !f.lastRefill.IsZero() {
			f.lastRefill = f.lastRefill.Add(-time.Second)
		}
	}
}

func newMultilineTailer(dir, checkpoint string, exp *fakeExporter, pos *positions.Store) *Tailer {
	if pos == nil && checkpoint != "" {
		pos, _ = positions.Open(checkpoint)
	}
	tl := New(Config{
		Dir:              dir,
		Positions:        pos,
		PollInterval:     20 * time.Millisecond,
		FlushInterval:    30 * time.Millisecond,
		BatchSize:        1000,
		Multiline:        true,
		MultilineTimeout: 3 * time.Second,
		MetadataWait:     time.Second,
		Metadata:         fakeMeta{},
		Exporter:         exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	return tl
}

// holdAcrossRotation lifts the wall-clock limits on carrying a file across a rename
// rotation. In a Run-driven test a sweep may land between the rename and the new file,
// where a zero goneGrace would release the old one.
func holdAcrossRotation(tl *Tailer) {
	tl.goneGrace = time.Hour
	tl.cfg.MultilineTimeout = time.Hour
}

func writeLines(t *testing.T, path string, lines ...string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	for _, l := range lines {
		if _, err := fmt.Fprintln(f, l); err != nil {
			t.Fatal(err)
		}
	}
}

// panicLines is a Go panic to split across a rename rotation. Its timestamps must be near
// now, or the age-out flushes the group before the rest arrives.
func panicLines() (start, rest []string) {
	ts := timeNowCRI()
	start = []string{
		ts + " stderr F panic: boom",
		ts + " stderr F ",
		ts + " stderr F goroutine 1 [running]:",
	}
	rest = []string{
		ts + " stderr F main.main()",
		ts + " stderr F \t/app/main.go:10 +0x20",
		ts + " stderr F normal line", // same stream as the trace, so it ends the group
	}
	return start, rest
}

func timeNowCRI() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func panicRecords(exp *fakeExporter) (joined, count int) {
	for _, r := range exp.get() {
		if strings.Contains(r, "panic: boom") {
			count++
			if strings.Contains(r, "main.go:10") {
				joined++
			}
		}
	}
	return joined, count
}

// panicLines3 is panicLines in three parts, for a double rotation.
func panicLines3() (a, b, c []string) {
	ts := timeNowCRI()
	a = []string{
		ts + " stderr F panic: boom",
		ts + " stderr F ",
	}
	b = []string{
		ts + " stderr F goroutine 1 [running]:",
		ts + " stderr F main.main()",
	}
	c = []string{
		ts + " stderr F \t/app/main.go:10 +0x20",
		ts + " stderr F normal line", // same stream as the trace, so it ends the group
	}
	return a, b, c
}

func inodeOfPath(t *testing.T, path string) uint64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return inodeOf(st)
}

func mustOpenPositions(t *testing.T, path string) *positions.Store {
	t.Helper()
	s, err := positions.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// rotateAway renames the live log aside, leaving the path absent.
func rotateAway(t *testing.T, dir string, seq int) {
	t.Helper()
	path := filepath.Join(dir, logName)
	if err := os.Rename(path, fmt.Sprintf("%s.%d", path, seq)); err != nil {
		t.Fatal(err)
	}
}

func emitted(tl *Tailer, body string) bool {
	for _, e := range tl.batch {
		if e.body == body {
			return true
		}
	}
	return false
}

func bodies(tl *Tailer) []string {
	var out []string
	for _, e := range tl.batch {
		out = append(out, e.body)
	}
	return out
}

// driveTailer has no Run goroutine: the test drives sweeps and flushes, so their
// interleaving is exact. It takes a LogExporter so that an exporter can disturb the tailer
// mid-export.
func driveTailer(dir string, exp LogExporter) *Tailer {
	tl := New(Config{
		Dir:           dir,
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20, // never flush mid-sweep; the test flushes
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.goneGrace = 0 // see newTestTailer
	return tl
}

// driveMultilineTailer is driveTailer with stack-trace joining and a small entry cap.
// Multiline is compiled into the sources by New, so it cannot be set later.
func driveMultilineTailer(dir string, exp *fakeExporter) *Tailer {
	tl := New(Config{
		Dir:              dir,
		PollInterval:     20 * time.Millisecond,
		FlushInterval:    time.Millisecond,
		BatchSize:        1 << 20,
		Multiline:        true,
		MultilineTimeout: 50 * time.Millisecond,
		MaxEntryBytes:    64,
		MetadataWait:     time.Second,
		Metadata:         fakeMeta{},
		Exporter:         exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.goneGrace = 0 // see newTestTailer
	return tl
}

func newSourceTailer(exp *fakeExporter, sources []Source, multiline bool) *Tailer {
	tl := New(Config{
		Sources:          sources,
		PollInterval:     20 * time.Millisecond,
		FlushInterval:    30 * time.Millisecond,
		BatchSize:        1000,
		Multiline:        multiline,
		MultilineTimeout: 3 * time.Second,
		MetadataWait:     time.Second,
		Metadata:         fakeMeta{},
		NodeInfo:         func() *attrs.NodeInfo { return &attrs.NodeInfo{Name: "node1"} },
		Exporter:         exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	tl.goneGrace = 0 // see newTestTailer
	return tl
}

func writeGzip(t *testing.T, path string, lines ...string) {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		if _, err := zw.Write([]byte(l + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// newArchiveTailer has a single compressed (*.log.gz) source in dir.
func newArchiveTailer(dir string, exp *fakeExporter) *Tailer {
	return newSourceTailer(exp, []Source{{
		Name:    "archives",
		Include: []string{filepath.Join(dir, "*.log.gz")},
	}}, false)
}

// appendGzip appends a gzip member: the head stays intact, so the file grows without
// changing identity.
func appendGzip(t *testing.T, path string, lines ...string) {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		if _, err := zw.Write([]byte(l + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	if _, err := fh.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
}

// rateLines writes n CRI lines with current timestamps.
func rateLines(t *testing.T, dir string, from, n int) {
	t.Helper()
	lines := make([]string, 0, n)
	for i := range n {
		lines = append(lines, fmt.Sprintf("%s stdout F line-%03d", timeNowCRI(), from+i))
	}
	writeLog(t, dir, lines...)
}

// pass runs n rounds of discovery, sweep and flush.
func pass(ctx context.Context, tl *Tailer, n int) {
	for range n {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
}

// replaceArchive renames a new archive over the one at path.
func replaceArchive(t *testing.T, path string, lines ...string) {
	t.Helper()
	writeGzip(t, path+".new", lines...)
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

// openInodesIn lists the inodes of the files below dir that the process has open, one per
// descriptor.
func openInodesIn(t *testing.T, dir string) (inodes []uint64) {
	t.Helper()
	const fds = "/proc/self/fd"
	entries, err := os.ReadDir(fds)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		fd := filepath.Join(fds, e.Name())
		if target, err := os.Readlink(fd); err != nil || !strings.HasPrefix(target, dir+"/") {
			continue
		}
		var st syscall.Stat_t
		if err := syscall.Stat(fd, &st); err == nil {
			inodes = append(inodes, st.Ino)
		}
	}
	return inodes
}
