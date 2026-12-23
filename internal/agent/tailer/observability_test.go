// SPDX-License-Identifier: MIT

package tailer

// A decision not to collect a file, or to stop collecting one, must show as a metric for
// the rate and a log line for the context.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// capture collects log lines; the sweep goroutine writes them, hence the mutex.
type capture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *capture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func logTo(tl *Tailer, level slog.Level) *capture {
	c := &capture{}
	tl.log = slog.New(slog.NewTextHandler(c, &slog.HandlerOptions{Level: level}))
	return c
}

// The skip decision is taken again on every discovery pass, so it must count once per
// file. The path appears at Debug, since a count cannot say which pod's log is missing.
func TestSkippedFileIsCountedOncePerFileAndNamedAtDebug(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, "2026-07-05T10:00:00.000000000Z stdout F hello")

	tl := newTestTailer(dir, "", &fakeExporter{})
	tl.cfg.ExcludeNamespaces = []string{"ns1"}
	logs := logTo(tl, slog.LevelDebug)

	before := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value()
	tl.scanDir(nil, true)
	if got := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value() - before; got != 1 {
		t.Fatalf("after one scan, %s counted %v, want 1", skipExcludedNS, got)
	}
	// The line names the file.
	out := logs.String()
	if !strings.Contains(out, "log file not tracked") ||
		!strings.Contains(out, logName) ||
		!strings.Contains(out, "reason="+skipExcludedNS) {
		t.Fatalf("skip was not named at Debug; got:\n%s", out)
	}

	// Later passes over the same file must not count again.
	tl.scanDir(nil, false)
	tl.scanDir(nil, false)
	if got := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value() - before; got != 1 {
		t.Fatalf("after three scans, %s counted %v, want 1 (once per file, not once per pass)", skipExcludedNS, got)
	}
}

// A miss on a namespaces allowlist is routing to a later source, not a skip, so it is not
// reported.
func TestSkippedFileIsNotReportedWhenAnotherSourceClaimsIt(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, "2026-07-05T10:00:00.000000000Z stdout F hello")

	tl := New(Config{
		Sources: []Source{
			{Name: "prod", Include: []string{filepath.Join(dir, "*.log")}, Namespaces: []string{"prod"}},
			{Name: "rest", Include: []string{filepath.Join(dir, "*.log")}},
		},
		PollInterval:  20 * time.Millisecond,
		FlushInterval: 50 * time.Millisecond,
		BatchSize:     10,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Exporter:      &fakeExporter{},
	})
	before := obs.LogFilesSkipped.WithLabelValues(skipNamespaceNotSel).Value()
	tl.scanDir(nil, true)
	if _, tracked := tl.files[filepath.Join(dir, logName)]; !tracked {
		t.Fatal("the catch-all source should have claimed the file")
	}
	if got := obs.LogFilesSkipped.WithLabelValues(skipNamespaceNotSel).Value() - before; got != 0 {
		t.Fatalf("a file another source claimed counted %v skips, want 0", got)
	}
}

// A FIFO in a log directory is never opened, because the open would block the one sweep
// goroutine. The skip must be reported.
func TestNonRegularFileIsReportedAsSkipped(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, logName)
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Skipf("cannot create a FIFO here: %v", err)
	}
	tl := newTestTailer(dir, "", &fakeExporter{})
	logs := logTo(tl, slog.LevelDebug)
	before := obs.LogFilesSkipped.WithLabelValues(skipNonRegular).Value()
	tl.scanDir(nil, true)
	if got := obs.LogFilesSkipped.WithLabelValues(skipNonRegular).Value() - before; got != 1 {
		t.Fatalf("%s counted %v, want 1", skipNonRegular, got)
	}
	if !strings.Contains(logs.String(), "reason="+skipNonRegular) {
		t.Fatalf("the FIFO was not named at Debug; got:\n%s", logs.String())
	}
}

// A file that cannot be attributed is never read and moves no loss counter, so only this
// gauge and warning show it. The warning is age-gated: every file is unresolved for its
// first sweep.
func TestUnresolvedFilesAreGaugedAndWarnedOnceTheyAreOld(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, "2026-07-05T10:00:00.000000000Z stdout F hello")

	tl := newTestTailer(dir, "", &fakeExporter{})
	logs := logTo(tl, slog.LevelInfo)
	tl.scanDir(nil, true)
	f, ok := tl.files[filepath.Join(dir, logName)]
	if !ok {
		t.Fatal("file not tracked")
	}
	f.resolved = false

	// Gauged, but too new to warn about.
	tl.publishStatus()
	if got := obs.LogFilesUnresolved.Value(); got != 1 {
		t.Fatalf("kubescrape_log_files_unresolved = %v, want 1", got)
	}
	if strings.Contains(logs.String(), "without resolving their metadata") {
		t.Fatalf("a file unresolved for an instant must not warn; got:\n%s", logs.String())
	}

	// No longer a container racing the API server.
	f.discovered = time.Now().Add(-2 * unresolvedWarnAfter)
	tl.publishStatus()
	out := logs.String()
	if !strings.Contains(out, "without resolving their metadata") || !strings.Contains(out, logName) {
		t.Fatalf("an old unresolved file did not warn with its path; got:\n%s", out)
	}

	// Back to zero, so a nonzero gauge is always current.
	f.resolved = true
	tl.publishStatus()
	if got := obs.LogFilesUnresolved.Value(); got != 0 {
		t.Fatalf("kubescrape_log_files_unresolved = %v after resolving, want 0", got)
	}
}

// The first failure logs, repeats are throttled, and the recovery logs: otherwise the end
// of an outage looks like the process having stopped exporting.
func TestExportFailureLogsTheTransitionAndTheRecovery(t *testing.T) {
	tl := newTestTailer(t.TempDir(), "", &fakeExporter{})
	logs := logTo(tl, slog.LevelInfo)
	inf := &batchInfo{kept: 3, cands: map[*file]map[int]int64{}}

	tl.failBatch(inf, os.ErrDeadlineExceeded)
	if n := strings.Count(logs.String(), "exporting logs failed, rewinding"); n != 1 {
		t.Fatalf("first failure logged %d times, want 1", n)
	}
	// Repeats are throttled.
	for range 5 {
		tl.failBatch(inf, os.ErrDeadlineExceeded)
	}
	if n := strings.Count(logs.String(), "still failing"); n != 0 {
		t.Fatalf("throttled repeats logged %d times inside the window, want 0", n)
	}
	if n := tl.exportOutage.Failures(); n != 6 {
		t.Fatalf("exportOutage.Failures() = %d, want 6 (the count the log line carries)", n)
	}

	tl.commitBatch(inf)
	out := logs.String()
	if !strings.Contains(out, "log export recovered") || !strings.Contains(out, "failures=6") {
		t.Fatalf("recovery was not reported with its failure count; got:\n%s", out)
	}
	if n := tl.exportOutage.Failures(); n != 0 {
		t.Fatalf("exportOutage.Failures() = %d after recovery, want 0", n)
	}
	// Steady state logs nothing.
	tl.commitBatch(inf)
	if n := strings.Count(logs.String(), "log export recovered"); n != 1 {
		t.Fatalf("recovery logged %d times, want 1", n)
	}
}

// kubescrape_log_rotations_total counts all three arms together, and the arm decides what
// is recoverable: a rename keeps the old remainder as a segment, an in-place truncation
// destroys it.
func TestRotationArmIsNamedAtDebug(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	writeLines(t, path, "2026-07-05T10:00:00.000000000Z stdout F one")

	tl := newTestTailer(dir, "", &fakeExporter{})
	logs := logTo(tl, slog.LevelDebug)
	ctx := context.Background()
	tl.scanDir(nil, true)
	f := tl.files[path]
	f.resolved = true
	if err := tl.readFile(ctx, f); err != nil {
		t.Fatalf("readFile: %v", err)
	}
	// The size falls below the read position.
	if err := os.WriteFile(path, []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := tl.readFile(ctx, f); err != nil {
		t.Fatalf("readFile after truncate: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "log file rotated") || !strings.Contains(out, "reason=truncated") {
		t.Fatalf("the truncation arm was not named at Debug; got:\n%s", out)
	}
}

// The pre-read fingerprint check catches a replacement longer than the read offset. It
// must be named like handleRotation's copytruncate arm, or a lossy rewrite looks like a
// clean rename.
func TestPreReadCopytruncateIsNamedAtDebug(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	writeLines(t, path, "2026-07-05T10:00:00.000000000Z stdout F one")

	tl := newTestTailer(dir, "", &fakeExporter{})
	logs := logTo(tl, slog.LevelDebug)
	ctx := context.Background()
	tl.scanDir(nil, true)
	f := tl.files[path]
	f.resolved = true
	if err := tl.readFile(ctx, f); err != nil {
		t.Fatalf("readFile: %v", err)
	}
	if f.readPos == 0 {
		t.Fatal("test setup: the re-verify only runs past offset 0")
	}
	// Same inode, a different and longer head.
	if err := os.WriteFile(path, []byte("2026-07-05T10:00:01.000000000Z stdout F a-much-longer-replacement-line\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f.lastMod = time.Time{} // moves the mtime even on a coarse-mtime filesystem
	if err := tl.readFile(ctx, f); err != nil {
		t.Fatalf("readFile after the rewrite: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "log file rotated") || !strings.Contains(out, "reason=copytruncate") {
		t.Fatalf("the pre-read copytruncate re-verify was not named at Debug; got:\n%s", out)
	}
}

// During an unfinished segment replay readFile does not read the live tail but still
// detects its rotation, and must name the arm.
func TestRotationUnderAnUnfinishedReplayIsNamedAtDebug(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "pos.json"))
	path := filepath.Join(dir, logName)

	// Equal-length lines and a one-line budget: each sweep replays one line, so the replay
	// stays unfinished across both sweeps below.
	const ts = "2026-07-05T10:00:00.000000000Z"
	var seg []string
	for i := range 5 {
		seg = append(seg, fmt.Sprintf("%s stdout F seg-%d", ts, i))
	}
	rot := path + ".1"
	writeLines(t, rot, seg...)
	rst, err := os.Stat(rot)
	if err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, ts+" stdout F tail-one")
	if err := pos.SetLogs(map[string]positions.LogPos{path: {
		Offset: 0, Inode: inodeOfPath(t, path),
		Pending: []positions.Prefix{{Inode: inodeOfPath(t, rot), From: 0, To: rst.Size()}},
	}}); err != nil {
		t.Fatal(err)
	}

	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Positions = pos
	tl.cfg.MaxBytesPerSweep = len(seg[0]) + 1
	logs := logTo(tl, slog.LevelDebug)
	tl.scanDir(tl.loadCheckpoints(), true)
	f := tl.files[path]
	if f == nil {
		t.Fatal("file not tracked")
	}
	tl.sweep(ctx, true)
	if f.f == nil || f.segmentsFed || len(f.segments) == 0 {
		t.Fatalf("test setup: want the tail open behind an unfinished replay (fd=%v segmentsFed=%v segments=%d)",
			f.f != nil, f.segmentsFed, len(f.segments))
	}

	// Rename the live tail while the replay is owed.
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, ts+" stdout F tail-two")
	tl.sweep(ctx, true)
	out := logs.String()
	if !strings.Contains(out, "log file rotated") || !strings.Contains(out, "reason=rename") {
		t.Fatalf("a rename under an unfinished replay was not named at Debug; got:\n%s", out)
	}
}

// Metadata lookups block the one sweep goroutine, so they share a budget per sweep. Files
// past it are not asked about: no request counter moves and they stay unread, so this must
// be reported. It counts per sweep, not per file.
func TestResolveBudgetExhaustionIsCountedAndWarned(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []string{
		"pod1_ns1_app-1111111111111111.log",
		"pod2_ns1_app-2222222222222222.log",
		"pod3_ns1_app-3333333333333333.log",
	} {
		writeLines(t, filepath.Join(dir, n), "2026-07-05T10:00:00.000000000Z stdout F hello")
	}
	tl := newTestTailer(dir, "", &fakeExporter{})
	// The first resolution fails slowly and spends the budget.
	tl.cfg.Metadata = slowFailingMeta{delay: 20 * time.Millisecond}
	tl.resolveBudget = time.Millisecond
	logs := logTo(tl, slog.LevelInfo)

	before := obs.LogMetadataBudgetExhausted.Value()
	tl.scanDir(nil, true)
	tl.sweep(context.Background(), true)

	if got := obs.LogMetadataBudgetExhausted.Value() - before; got != 1 {
		t.Fatalf("kubescrape_log_metadata_budget_exhausted_total moved by %v, want 1 (once per sweep)", got)
	}
	out := logs.String()
	if !strings.Contains(out, "metadata-resolution budget ran out") {
		t.Fatalf("budget exhaustion was not warned; got:\n%s", out)
	}
	// The number of files is what tells a starting pod from a metadata service that is
	// gone.
	if !strings.Contains(out, "files=") {
		t.Fatalf("the warning did not carry the number of unreached files; got:\n%s", out)
	}
	// A hanging metadata service triggers both warnings in one sweep, so they need
	// separate throttles: sharing one would silence the other.
	if !strings.Contains(out, "fetching container metadata failed") {
		t.Fatalf("the budget warning suppressed the lookup warning; they must not share a throttle. got:\n%s", out)
	}
}

// slowFailingMeta fails after a delay, like a hanging metadata service. A refused
// connection would fail at once and spend no budget.
type slowFailingMeta struct{ delay time.Duration }

func (m slowFailingMeta) Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	select {
	case <-time.After(m.delay):
	case <-ctx.Done():
	}
	return nil, errors.New("metadata service unreachable")
}

// A failed glob proves nothing about paths it did not list. Forgetting them would count
// every file again each time a flapping directory recovers.
func TestSkipsSurviveAFailedListing(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, dir, "2026-07-05T10:00:00.000000000Z stdout F hello")

	tl := newTestTailer(dir, "", &fakeExporter{})
	tl.cfg.ExcludeNamespaces = []string{"ns1"}

	before := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value()
	tl.scanDir(nil, true)

	// The listing failed, so the remembered verdict carries over.
	tl.reportSkips(map[string]string{}, nil, false)
	// With the listing back it must not count again.
	tl.scanDir(nil, false)

	if got := obs.LogFilesSkipped.WithLabelValues(skipExcludedNS).Value() - before; got != 1 {
		t.Fatalf("%s counted %v across a failed listing, want 1", skipExcludedNS, got)
	}
}

// An unstattable file is a failure, not a selection, so it warns without -log-level=debug.
// The warning carries the file and errno, which tell a wrongly owned mount from a failing
// disk.
func TestUnstattableFileIsWarnedNotOnlyCounted(t *testing.T) {
	dir := t.TempDir()
	// The glob lists a self-referential symlink and stat fails with ELOOP. Unlike EACCES,
	// that also works as root.
	loop := filepath.Join(dir, logName)
	if err := os.Symlink(loop, loop); err != nil {
		t.Skipf("cannot create a symlink here: %v", err)
	}

	tl := newTestTailer(dir, "", &fakeExporter{})
	// Info: this must not need Debug.
	logs := logTo(tl, slog.LevelInfo)

	before := obs.LogFilesSkipped.WithLabelValues(skipStatError).Value()
	tl.scanDir(nil, true)
	if got := obs.LogFilesSkipped.WithLabelValues(skipStatError).Value() - before; got != 1 {
		t.Fatalf("%s counted %v, want 1", skipStatError, got)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") ||
		!strings.Contains(out, "could not be stat'd") ||
		!strings.Contains(out, logName) ||
		!strings.Contains(out, "files=1") {
		t.Fatalf("an unstattable log file was not warned about at Info; got:\n%s", out)
	}
	if !strings.Contains(out, "error=") {
		t.Fatalf("the warning must carry the errno; got:\n%s", out)
	}
}

// An ENOENT between the listing and the stat is a rotation caught mid-scan: common and
// benign, so it counts without a warning. It is recognised by its type, however it is
// wrapped.
func TestVanishedFileIsCountedButNotWarned(t *testing.T) {
	for name, err := range map[string]error{
		"stat ENOENT":            &fs.PathError{Op: "stat", Path: "/var/log/containers/gone.log", Err: syscall.ENOENT},
		"wrapped fs.ErrNotExist": fmt.Errorf("resolving /var/log/containers/gone.log: %w", fs.ErrNotExist),
	} {
		t.Run(name, func(t *testing.T) {
			tl := newTestTailer(t.TempDir(), "", &fakeExporter{})
			logs := logTo(tl, slog.LevelInfo)

			var sets scanSets
			sets.skipErr("/var/log/containers/gone.log", skipStatError, err)
			before := obs.LogFilesSkipped.WithLabelValues(skipStatError).Value()
			tl.reportSkips(sets.skipped, sets.detail, true)
			if got := obs.LogFilesSkipped.WithLabelValues(skipStatError).Value() - before; got != 1 {
				t.Fatalf("a vanished file counted %v, want 1 (it is still an unstattable path)", got)
			}
			if strings.Contains(logs.String(), "could not be stat'd") {
				t.Fatalf("a rotation race must not warn; got:\n%s", logs.String())
			}
		})
	}
}

// A wrongly mounted directory fails every file at once, so the warning names one example
// and the number of others, and is throttled.
func TestUnstattableFilesWarnOnceForTheWholeMountIsThrottled(t *testing.T) {
	tl := newTestTailer(t.TempDir(), "", &fakeExporter{})
	logs := logTo(tl, slog.LevelInfo)

	var sets scanSets
	for _, p := range []string{"/a.log", "/b.log", "/c.log"} {
		sets.skipErr(p, skipStatError, &fs.PathError{Op: "stat", Path: p, Err: syscall.EACCES})
	}
	tl.reportSkips(sets.skipped, sets.detail, true)
	if n := strings.Count(logs.String(), "could not be stat'd"); n != 1 {
		t.Fatalf("three unstattable files produced %d warnings, want 1 aggregate line", n)
	}
	if !strings.Contains(logs.String(), "files=3") {
		t.Fatalf("the aggregate line must say how many files share the condition; got:\n%s", logs.String())
	}

	// Inside the throttle window even a new file stays silent.
	var sets2 scanSets
	sets2.skipErr("/d.log", skipStatError, &fs.PathError{Op: "stat", Path: "/d.log", Err: syscall.EACCES})
	tl.reportSkips(sets2.skipped, sets2.detail, true)
	if n := strings.Count(logs.String(), "could not be stat'd"); n != 1 {
		t.Fatalf("the throttle let a second line through within the window; got %d", n)
	}
}

// The copytruncate guard reads and hashes the file head, and handleRotation runs per file
// per sweep, so one classification must read it once. The reads are counted through
// fingerprintReadHook: they allocate nothing, so allocations cannot show them.
func TestRotationClassificationReadsTheFingerprintOnce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	writeLines(t, path, "2026-07-05T10:00:00.000000000Z stdout F one")

	tl := newTestTailer(dir, "", &fakeExporter{})
	ctx := context.Background()
	tl.scanDir(nil, true)
	f := tl.files[path]
	f.resolved = true
	if err := tl.readFile(ctx, f); err != nil {
		t.Fatalf("readFile: %v", err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Same inode, no new bytes, a moved mtime and a matching head: the guard runs and
	// finds nothing wrong.
	f.lastMod = time.Time{}
	if !f.fp.matches(f.f) {
		t.Fatal("test setup: the head fingerprint should still match")
	}

	reads := 0
	fingerprintReadHook = func() { reads++ }
	t.Cleanup(func() { fingerprintReadHook = nil })
	tl.handleRotation(ctx, f, st, 0, f.readPos, true)
	if reads != 1 {
		t.Fatalf("handleRotation read the file head %d times, want exactly 1: "+
			"the classification is being computed twice (or not at all)", reads)
	}
	if f.f == nil || f.readPos == 0 {
		t.Fatal("handleRotation should have been inert in this shape")
	}
}

// Saves repeat every 10s, and a read-only mount or full disk stays that way between them.
// The first failure logs at once, repeats are throttled and the recovery logs once.
func TestFailedPositionsSaveIsThrottledAndItsRecoveryLogged(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permissions cannot make a write fail")
	}
	dir := t.TempDir()
	posDir := t.TempDir()
	tl := newTestTailer(dir, filepath.Join(posDir, "positions.json"), &fakeExporter{})
	logs := logTo(tl, slog.LevelDebug)

	// A read-only directory fails the temp-file write.
	if err := os.Chmod(posDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(posDir, 0o755) })
	for range 5 {
		tl.saveCheckpoints()
	}
	if n := strings.Count(logs.String(), `msg="writing positions file"`); n != 1 {
		t.Fatalf("failed positions save logged %d times over 5 attempts, want 1 inside the throttle window; got:\n%s", n, logs.String())
	}
	if err := os.Chmod(posDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tl.saveCheckpoints()
	if !strings.Contains(logs.String(), "positions file write recovered") {
		t.Fatalf("the recovery was not logged, so the throttled warnings have no end marker; got:\n%s", logs.String())
	}
	// A later outage warns at once, even inside the first one's throttle window: otherwise
	// "recovered" would be the last word.
	if err := os.Chmod(posDir, 0o500); err != nil {
		t.Fatal(err)
	}
	// The document must differ from the one the recovery wrote, or the store skips the
	// write and nothing fails.
	tl.checkpoints = map[string]checkpoint{"/var/log/containers/late_ns_c-0.log": {Offset: 42, Inode: 9}}
	tl.saveCheckpoints()
	if n := strings.Count(logs.String(), `msg="writing positions file"`); n != 2 {
		t.Fatalf("a second outage warned %d times in total, want 2", n)
	}
}

// A save fsyncs twice on the one sweep goroutine, so an unchanged document must not be
// written again.
func TestUnchangedPositionsDocumentIsNotRewritten(t *testing.T) {
	dir := t.TempDir()
	posDir := t.TempDir()
	posPath := filepath.Join(posDir, "positions.json")
	tl := newTestTailer(dir, posPath, &fakeExporter{})

	tl.checkpoints = map[string]checkpoint{"/var/log/containers/a_ns_c-0.log": {Offset: 10, Inode: 1}}
	tl.saveCheckpoints()
	st, err := os.Stat(posPath)
	if err != nil {
		t.Fatal(err)
	}
	// A rename replaces the inode, so the same inode proves that no write happened.
	for range 5 {
		tl.saveCheckpoints()
	}
	st2, err := os.Stat(posPath)
	if err != nil {
		t.Fatal(err)
	}
	if inodeOf(st2) != inodeOf(st) {
		t.Fatalf("an unchanged positions document was rewritten (inode %d -> %d); that is two fsyncs on the sweep goroutine for no change",
			inodeOf(st), inodeOf(st2))
	}

	// A changed document is written.
	tl.checkpoints["/var/log/containers/b_ns_c-0.log"] = checkpoint{Offset: 20, Inode: 2}

	tl.saveCheckpoints()
	st3, err := os.Stat(posPath)
	if err != nil {
		t.Fatal(err)
	}
	if inodeOf(st3) == inodeOf(st2) {
		t.Fatal("a changed positions document was not written")
	}
	stored, err := positions.Open(posPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := stored.Logs()["/var/log/containers/b_ns_c-0.log"].Offset; got != 20 {
		t.Fatalf("stored offset = %d, want 20", got)
	}
}
