// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

func TestAttrFilter(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	filter, err := attrs.NewFilterFromLists(nil, []string{`k8s\.pod\.label\..*`})
	if err != nil {
		t.Fatal(err)
	}
	builder, err := attrs.NewBuilder(&attrs.Config{Static: map[string]string{"cluster": "test"}}, filter)
	if err != nil {
		t.Fatal(err)
	}
	tl.cfg.Attrs = builder
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F hi")
	testsupport.WaitFor(t, "record", func() bool { return len(exp.get()) == 1 })

	exp.mu.Lock()
	defer exp.mu.Unlock()
	if _, ok := exp.resAttrs["k8s.pod.label.app"]; ok {
		t.Fatalf("filtered attribute exported: %v", exp.resAttrs)
	}
	if exp.resAttrs["k8s.pod.name"] != "pod1" {
		t.Fatalf("kept attributes damaged: %v", exp.resAttrs)
	}
	if exp.resAttrs["cluster"] != "test" {
		t.Fatalf("static attribute missing: %v", exp.resAttrs)
	}
}

func TestTruncationRestartsAtZero(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F one")
	testsupport.WaitFor(t, "pre-truncation record", func() bool { return len(exp.get()) == 1 })

	// Truncated in place, with shorter new content.
	path := filepath.Join(dir, logName)
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F two")
	testsupport.WaitFor(t, "post-truncation record", func() bool { return len(exp.get()) == 2 })
	if got := exp.get(); got[1] != "two" {
		t.Fatalf("records = %v", got)
	}
}

// Entries flushed from the old content's pipeline carry old offsets, which must not drive
// the new content's checkpoint: a restart would skip that many bytes.
func TestCopyTruncateWithBufferedGroupCommitsNewOffsets(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, filepath.Join(t.TempDir(), "chk"), exp)
	tl.statusEvery = 20 * time.Millisecond
	stop := startTailer(t, tl)

	// An exported line, then a P fragment that stays buffered.
	fat := strings.Repeat("x", 2048)
	writeLog(t, dir, timeNowCRI()+" stdout F "+fat)
	testsupport.WaitFor(t, "fat line exported", func() bool { return len(exp.get()) >= 1 })
	writeLog(t, dir, timeNowCRI()+" stdout P dangling-fragment")
	// The fragment has been read, and the watermark holds the checkpoint before it.
	testsupport.WaitFor(t, "fragment buffered", func() bool {
		for _, fs := range tl.Status() {
			if fs.ReadPos > fs.Committed && fs.Committed > 0 {
				return true
			}
		}
		return false
	})

	if err := os.Truncate(filepath.Join(dir, logName), 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, timeNowCRI()+" stdout F after-truncate")
	testsupport.WaitFor(t, "post-truncate line exported", func() bool {
		return slices.Contains(exp.get(), "after-truncate")
	})

	size, err := os.Stat(filepath.Join(dir, logName))
	if err != nil {
		t.Fatal(err)
	}
	testsupport.WaitFor(t, "committed offset within the new content", func() bool {
		for _, fs := range tl.Status() {
			if fs.Path == filepath.Join(dir, logName) {
				return fs.Committed > 0 && fs.Committed <= size.Size()
			}
		}
		return false
	})
	stop()
}

// If the writer refills a truncated file past our offset before the next sweep, the size
// gives nothing away. Identity must be checked before reading, or the read resumes
// mid-line and the new content below the old offset is lost.
func TestCopyTruncateRefillPastOffsetKeepsPrefix(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	path := filepath.Join(dir, logName)

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F old-1",
		"2026-07-05T10:00:00Z stdout F old-2",
		"2026-07-05T10:00:00Z stdout F old-3",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx) // the three old lines are committed

	f := tl.files[path]
	if f.frontier() == 0 {
		t.Fatal("setup: nothing committed")
	}

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	var lines []string
	for i := 1; i <= 10; i++ {
		lines = append(lines, "2026-07-05T10:00:0"+string(rune('0'+i%10))+"Z stdout F new-"+string(rune('0'+i/10))+string(rune('0'+i%10)))
	}
	writeLog(t, dir, lines...)
	if st, err := os.Stat(path); err != nil || st.Size() <= f.frontier() {
		t.Fatalf("setup: refilled size must exceed the committed offset (%d)", f.frontier())
	}

	for range 3 {
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}

	got := exp.get()
	for i := 1; i <= 10; i++ {
		want := "new-0" + string(rune('0'+i%10))
		if i == 10 {
			want = "new-10"
		}
		if !slices.Contains(got, want) {
			t.Fatalf("AT-LEAST-ONCE VIOLATED: %q never exported after copytruncate refill; exported = %v", want, got)
		}
	}
}

// A stored offset past the file's size restarts at zero.
func TestCheckpointBeyondTruncatedSizeRereads(t *testing.T) {
	dir := t.TempDir()
	cp := filepath.Join(t.TempDir(), "checkpoint")
	ctx := context.Background()
	exp := &fakeExporter{}

	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, cp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F old-1",
		"2026-07-05T10:00:00Z stdout F old-2",
		"2026-07-05T10:00:00Z stdout F old-3",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	// Truncated and refilled with less while the tailer is down.
	if err := os.Truncate(filepath.Join(dir, logName), 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F fresh")

	tl2 := driveTailer(dir, exp)
	tl2.cfg.Positions = mustOpenPositions(t, cp)
	tl2.scanDir(tl2.loadCheckpoints(), true)
	tl2.sweep(ctx, true)
	tl2.flush(ctx)

	if got := exp.get(); !slices.Contains(got, "fresh") {
		t.Fatalf("post-truncation content skipped by a stale checkpoint offset; exported = %v", got)
	}
}

// flakyMeta fails the first `fails` Container calls and counts them all.
type flakyMeta struct {
	fails    int
	calls    int
	notFound bool
}

func (m *flakyMeta) Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	m.calls++
	if m.calls <= m.fails {
		if m.notFound {
			return nil, &metaclient.StatusError{Code: 404}
		}
		return nil, errors.New("metadata service unreachable")
	}
	return fakeMeta{}.Container(ctx, id, wait)
}

// Nothing is read until it can be attributed: the data waits on disk, retries back off,
// and after resolving everything exports from offset zero.
func TestMetadataFailureBackoffThenRecovery(t *testing.T) {
	for _, notFound := range []bool{false, true} {
		name := "generic-error"
		if notFound {
			name = "not-found"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			exp := &fakeExporter{}
			meta := &flakyMeta{fails: 1, notFound: notFound}
			tl := driveTailer(dir, exp)
			tl.cfg.Metadata = meta

			tl.scanDir(tl.loadCheckpoints(), true)
			writeLog(t, dir, "2026-07-05T10:00:00Z stdout F precious")
			tl.scanDir(nil, false)

			tl.sweep(ctx, true) // resolution fails
			tl.flush(ctx)
			f := tl.files[filepath.Join(dir, logName)]
			if f == nil {
				t.Fatal("file not tracked")
			}
			if f.readPos != 0 || len(exp.get()) != 0 {
				t.Fatalf("unresolved file was read: readPos=%d exports=%v", f.readPos, exp.get())
			}
			if meta.calls != 1 {
				t.Fatalf("calls = %d, want 1", meta.calls)
			}

			// Inside the backoff window there is no further call.
			tl.sweep(ctx, true)
			if meta.calls != 1 {
				t.Fatalf("backoff not honored: calls = %d, want 1", meta.calls)
			}

			f.nextMetaTry = time.Time{}
			tl.sweep(ctx, true)
			tl.flush(ctx)
			if got := exp.get(); !slices.Equal(got, []string{"precious"}) {
				t.Fatalf("exports after recovery = %v, want [precious]", got)
			}
		})
	}
}

// A file that never resolves and is then deleted must leave the tracking map.
func TestUnresolvedGoneFileSettles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Metadata = &flakyMeta{fails: 1 << 30}
	lostBefore := obs.LogUnresolvedLost.Value()

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, "2026-07-05T10:00:00Z stdout F never-attributed")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // unresolved
	path := filepath.Join(dir, logName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // marks gone
	tl.sweep(ctx, true)    // unresolved, so nothing to drain; releases
	if _, tracked := tl.files[path]; tracked {
		t.Fatal("unresolved gone file still tracked")
	}
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("unresolved file exported: %v", got)
	}
	if got := obs.LogUnresolvedLost.Value(); got != lostBefore+1 {
		t.Fatalf("LogUnresolvedLost = %v, want %v (the loss must be visible)", got, lostBefore+1)
	}
}

// The file shrank while the agent was down with its head intact, so the fingerprint
// matches. It must restart at zero, not seek past EOF and read nothing.
func TestCheckpointBeyondSizeWithMatchingHeadRestarts(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	ckpt := filepath.Join(dir, "ckpt.json")
	path := filepath.Join(dir, logName)

	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.Positions = mustOpenPositions(t, ckpt)
	tl.cfg.FingerprintBytes = 8 // the head-only fingerprint survives the shrink

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F aaaa",
		"2026-07-05T10:00:01Z stdout F bbbb",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	tl.saveCheckpoints()

	// Below the committed offset, head intact.
	if err := os.Truncate(path, 16); err != nil {
		t.Fatal(err)
	}

	exp2 := &fakeExporter{}
	tl2 := driveTailer(dir, exp2)
	tl2.cfg.Positions = mustOpenPositions(t, ckpt)
	tl2.cfg.FingerprintBytes = 8
	tl2.scanDir(tl2.loadCheckpoints(), true)
	tl2.sweep(ctx, true)
	tl2.flush(ctx)
	f := tl2.files[path]
	if f == nil {
		t.Fatal("file not tracked after restart")
	}
	if f.readPos > 16 {
		t.Fatalf("readPos = %d beyond file size 16: Seek past EOF", f.readPos)
	}
}

// Each lookup can block for -metadata-wait on the goroutine that serves every file, so the
// retry interval must grow past the cost of a sweep.
func TestMetadataBackoffGrows(t *testing.T) {
	var d time.Duration
	seen := []time.Duration{}
	for range 8 {
		d = nextMetaBackoff(d)
		seen = append(seen, d)
	}
	if seen[0] != minMetaBackoff {
		t.Errorf("first retry = %v, want %v", seen[0], minMetaBackoff)
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] < seen[i-1] {
			t.Fatalf("backoff shrank: %v", seen)
		}
	}
	if got := seen[len(seen)-1]; got != maxMetaBackoff {
		t.Errorf("backoff capped at %v, want %v", got, maxMetaBackoff)
	}
}

// countingMeta counts lookups and fails them until succeed is set. `delay` stands in for a
// lookup blocking server-side for -metadata-wait.
type countingMeta struct {
	calls   int
	delay   time.Duration
	succeed bool
}

func (m *countingMeta) Container(_ context.Context, id string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	m.calls++
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	if !m.succeed {
		return nil, errors.New("container not found")
	}
	return &kubemeta.ContainerMetadata{
		ContainerID: id,
		Container:   kubemeta.Container{Name: "app", ID: id},
		Pod:         kubemeta.Pod{Name: "pod1", Namespace: "ns1", UID: "uid1", NodeName: "node1"},
	}, nil
}

// trackedFile discovers one CRI log file, still unresolved.
func trackedFile(t *testing.T, tl *Tailer, dir string) *file {
	t.Helper()
	writeLines(t, filepath.Join(dir, logName), "2026-07-05T10:00:00Z stdout F hello")
	tl.scanDir(nil, false)
	f := tl.files[filepath.Join(dir, logName)]
	if f == nil {
		t.Fatal("setup: file not tracked")
	}
	if f.resolved {
		t.Fatal("setup: file resolved before any lookup")
	}
	return f
}

// resolveMetadata must honour the backoff: a few unresolvable files retried every sweep
// would keep every other file from being read, and a double rotation in that time loses
// the middle incarnation.
func TestResolveMetadataAppliesAndResetsTheBackoff(t *testing.T) {
	dir := t.TempDir()
	meta := &countingMeta{}
	tl := driveTailer(dir, &fakeExporter{})
	tl.cfg.Metadata = meta
	ctx := context.Background()
	f := trackedFile(t, tl, dir)

	// The first attempt looks up and arms the backoff.
	before := time.Now()
	if tl.resolveMetadata(ctx, f) {
		t.Fatal("resolve reported success with a failing metadata source")
	}
	if meta.calls != 1 {
		t.Fatalf("lookups = %d, want 1", meta.calls)
	}
	if f.metaBackoff != minMetaBackoff {
		t.Errorf("metaBackoff = %v after one failure, want %v", f.metaBackoff, minMetaBackoff)
	}
	// Jittered over [d, 1.25d), so a metadata-service rollout does not synchronize every
	// file and node.
	assertRetryWindow(t, before, f.nextMetaTry, minMetaBackoff)

	// Inside the window there is no lookup.
	if tl.resolveMetadata(ctx, f) {
		t.Fatal("resolve reported success")
	}
	if meta.calls != 1 {
		t.Fatalf("lookups = %d; a retry inside the backoff window must not touch the metadata service — that is the whole point of computing a delay", meta.calls)
	}

	// After the window it looks up again and the backoff doubles.
	f.nextMetaTry = time.Now().Add(-time.Millisecond)
	before = time.Now()
	if tl.resolveMetadata(ctx, f) {
		t.Fatal("resolve reported success")
	}
	if meta.calls != 2 {
		t.Fatalf("lookups = %d, want 2 once the backoff window elapsed", meta.calls)
	}
	if f.metaBackoff != 2*minMetaBackoff {
		t.Errorf("metaBackoff = %v after two failures, want %v", f.metaBackoff, 2*minMetaBackoff)
	}
	assertRetryWindow(t, before, f.nextMetaTry, 2*minMetaBackoff)

	// A success resets it, so a slow start does not penalise the next rotation.
	meta.succeed = true
	f.nextMetaTry = time.Now().Add(-time.Millisecond)
	if !tl.resolveMetadata(ctx, f) {
		t.Fatal("resolve failed with a working metadata source")
	}
	if f.metaBackoff != 0 {
		t.Errorf("metaBackoff = %v after a successful resolve, want 0 — a stale penalty delays the NEXT file that reuses this record", f.metaBackoff)
	}
	if !f.resolved {
		t.Error("file not marked resolved")
	}
}

// assertRetryWindow checks that next is in [base+d, base+1.25d), jitterMetaBackoff's
// range.
func assertRetryWindow(t *testing.T, base, next time.Time, d time.Duration) {
	t.Helper()
	lo, hi := base.Add(d), base.Add(d+d/4)
	if next.Before(lo) {
		t.Errorf("next retry at +%v, before the backoff of %v: the file is retried early and the backoff bounds nothing",
			next.Sub(base), d)
	}
	// The jitter cap plus what the call itself took.
	if next.After(hi.Add(time.Second)) {
		t.Errorf("next retry at +%v, past the jitter cap of %v: the retry is delayed well beyond what was computed",
			next.Sub(base), d+d/4)
	}
}

// Separate from the per-file backoff: in a rollout many new files are each due a blocking
// lookup, so the sweep's total resolve time is bounded too.
func TestSweepResolveBudgetBoundsLookups(t *testing.T) {
	const files = 6
	setup := func(budget time.Duration) (*Tailer, *countingMeta) {
		dir := t.TempDir()
		meta := &countingMeta{delay: 20 * time.Millisecond}
		tl := driveTailer(dir, &fakeExporter{})
		tl.cfg.Metadata = meta
		tl.resolveBudget = budget
		for i := range files {
			name := fmt.Sprintf("pod%d_ns1_app-0123456789abcde%d.log", i, i)
			writeLines(t, filepath.Join(dir, name), "2026-07-05T10:00:00Z stdout F hello")
		}
		tl.scanDir(nil, false)
		if len(tl.files) != files {
			t.Fatalf("setup: tracked %d files, want %d", len(tl.files), files)
		}
		return tl, meta
	}

	// The budget is shorter than one lookup, so the sweep stops after the first. The rest
	// are retried next sweep; their data waits on disk.
	tl, meta := setup(5 * time.Millisecond)
	tl.sweep(context.Background(), true)
	if meta.calls >= files {
		t.Errorf("the sweep issued %d of %d lookups under a %v budget; with no ceiling a burst of unresolvable files decides how often every other file on the node is read",
			meta.calls, files, tl.resolveBudget)
	}
	if meta.calls == 0 {
		t.Error("the sweep issued no lookup at all: the budget must allow progress, or no file ever resolves")
	}

	// With a sufficient budget every file is tried, so the bound above is the budget and
	// not the backoff.
	tl, meta = setup(10 * time.Second)
	tl.sweep(context.Background(), true)
	if meta.calls != files {
		t.Errorf("lookups = %d, want %d: a generous budget must not hold files back", meta.calls, files)
	}
}

// A plain file resolves once, so with a node-info provider configured but returning nil it
// must wait: resolving would leave its records without node attributes. A nil
// Config.NodeInfo resolves at once.
func TestPlainResolveDefersUntilNodeInfoAvailable(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	var node atomic.Pointer[attrs.NodeInfo]
	tl := New(Config{
		Sources:       []Source{{Name: "plain", Include: []string{filepath.Join(dir, "*.log")}}},
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		NodeInfo:      func() *attrs.NodeInfo { return node.Load() },
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond

	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, "app.log")
	writeLines(t, path, "plain-one")
	tl.scanDir(nil, false)
	f := tl.files[path]
	if f == nil {
		t.Fatal("setup: file not tracked")
	}

	// Not resolved yet, so nothing is read.
	for range 3 {
		tl.sweep(ctx, true)
		tl.flush(ctx)
	}
	if f.resolved {
		t.Fatal("plain file resolved against a nil NodeInfo — the nil would be latched into its resource")
	}
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("records exported before attribution: %v", got)
	}

	node.Store(&attrs.NodeInfo{Name: "node1"})
	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "plain-one") },
		"plain line delivered once node info resolved")
	exp.mu.Lock()
	defer exp.mu.Unlock()
	if exp.resAttrs["k8s.node.name"] != "node1" {
		t.Fatalf("node attribute missing after deferred resolve: %v", exp.resAttrs)
	}
}

// A file that shrank below `committed` while no fd was held restarts at zero as a new
// incarnation: a fresh tail id and no withheld highs, or old offsets would be applied to
// it. The restart must be counted and logged.
func TestAnInPlaceTruncationFoundAtOpenStartsANewIncarnation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, logName)
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.FingerprintBytes = 8 // short, so the truncated file's head still matches

	writeLines(t, path, strings.Repeat("x", 400))
	f := &file{
		path:     path,
		source:   &compiledSource{name: "containers", containerd: true},
		resolved: true,
		resource: pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[path] = f

	// Adopt the identity, then release the fd as idle-close does.
	if err := tl.ensureOpen(f); err != nil {
		t.Fatal(err)
	}
	_ = f.f.Close()
	f.f = nil
	f.restore(301, nil)
	// A line delivered while an earlier one is still buffered.
	f.stStdout.push(logItem{start: pos{f.tail, 301}, end: pos{f.tail, 350}})
	f.settle(claims{f.tail: 401})
	if !f.withholds() {
		t.Fatal("setup: no withheld high")
	}
	tailBefore := f.tail

	// Below the committed offset with the head intact, so only the size shows the
	// truncation.
	if err := os.Truncate(path, 16); err != nil {
		t.Fatal(err)
	}
	rotations := obs.LogRotations.Value()
	if err := tl.ensureOpen(f); err != nil {
		t.Fatal(err)
	}

	if f.frontier() != 0 || f.readPos != 0 {
		t.Fatalf("committed=%d readPos=%d, want 0/0 after an in-place truncation below the commit frontier",
			f.frontier(), f.readPos)
	}
	if f.tail == tailBefore {
		t.Fatalf("tail id %d reused across a truncation: the replacement's bytes are attributed to the "+
			"incarnation that is gone, so a batched entry (or a withheld high) from it still commits against them",
			f.tail)
	}
	if f.withholds() {
		t.Fatalf("the withheld highs survived: those positions name bytes the truncation destroyed, and " +
			"re-offering them advances `committed` past content this file never read")
	}
	if got := obs.LogRotations.Value() - rotations; got != 1 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v, want 1: handleRotation's truncated arm counts the "+
			"same physical event, and this door left it invisible", got)
	}
}

// rewriteOnFailure lets `ok` exports through and fails the next `fail`, rewriting the
// tailed file in place on the first failure: inside the export whose failure rewinds the
// file.
type rewriteOnFailure struct {
	fakeExporter
	ok, fail int
	rewrite  func()
}

func (r *rewriteOnFailure) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if r.ok > 0 {
		r.ok--
		return r.fakeExporter.ExportLogs(ctx, ld)
	}
	if r.fail > 0 {
		r.fail--
		if r.rewrite != nil {
			r.rewrite()
			r.rewrite = nil
		}
		return errors.New("collector down")
	}
	return r.fakeExporter.ExportLogs(ctx, ld)
}

// A flush failing mid-read rewinds readPos before the rotation check runs. A rewrite
// during that export, sized between `committed` and how far the pass read, must still be
// detected: resuming at `committed` would lose the replacement's prefix and export a torn
// line.
func TestMidReadRewindDoesNotHideAnInPlaceRewrite(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	orig := make([]string, 6)
	repl := make([]string, 6)
	var replBody strings.Builder
	for i := range orig {
		orig[i] = fmt.Sprintf("2026-07-05T10:00:0%dZ stdout F orig-%d", i, i)
		// Shorter lines, so resuming at the old `committed` lands mid-line.
		repl[i] = fmt.Sprintf("2026-07-05T10:00:0%dZ stdout F r-%d", i, i)
		replBody.WriteString(repl[i] + "\n")
	}
	exp := &rewriteOnFailure{ok: 1, fail: 3, rewrite: func() {
		if err := os.WriteFile(path, []byte(replBody.String()), 0o644); err != nil {
			t.Error(err)
		}
	}}
	tl := driveTailer(dir, exp)
	tl.cfg.BatchSize = 3 // the first flush succeeds mid-read, the second fails and rewinds
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLines(t, path, orig...)
	tl.scanDir(nil, false)

	// Precondition: shorter than what the pass read, longer than what it committed.
	committed := int64(3 * (len(orig[0]) + 1))
	if n := int64(replBody.Len()); n < committed || n >= int64(6*(len(orig[0])+1)) {
		t.Fatalf("setup: replacement size %d outside [%d, %d)", n, committed, 6*(len(orig[0])+1))
	}

	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		for i := range repl {
			if !slices.Contains(got, fmt.Sprintf("r-%d", i)) {
				return false
			}
		}
		return true
	}, "every line of the in-place replacement exported")

	valid := map[string]bool{}
	for i := range orig {
		valid[fmt.Sprintf("orig-%d", i)] = true
		valid[fmt.Sprintf("r-%d", i)] = true
	}
	for _, r := range exp.get() {
		if !valid[r] {
			t.Fatalf("torn record %q exported: the tailer resumed mid-line in the replacement (all: %v)", r, exp.get())
		}
	}
}

// A truncation must reopen the file at once. With no recorded inode, a rename before the
// next read would find nothing to drain, and what the truncated inode held since would be
// lost uncounted.
func TestTruncationArmReopensImmediately(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	path := filepath.Join(dir, logName)
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLines(t, path,
		"2026-07-05T10:00:00Z stdout F A1 "+strings.Repeat("a", 64),
		"2026-07-05T10:00:01Z stdout F A2 "+strings.Repeat("a", 64))
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool { return len(exp.get()) == 2 }, "A1 and A2 exported")

	// Shorter than what was read, so the truncated arm fires.
	if err := os.WriteFile(path, []byte("2026-07-05T10:00:02Z stdout F B1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rotations := obs.LogRotations.Value()
	tl.sweep(ctx, true)
	tl.flush(ctx)

	// B2 lands and the file is renamed before the next sweep.
	writeLines(t, path, "2026-07-05T10:00:03Z stdout F B2")
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeLines(t, path, "2026-07-05T10:00:04Z stdout F C1")

	driveUntil(t, ctx, tl, func() bool { return slices.Contains(exp.get(), "C1") }, "C1 exported")
	driveUntil(t, ctx, tl, func() bool {
		got := exp.get()
		return slices.Contains(got, "B1") && slices.Contains(got, "B2")
	}, "the truncated inode's content exported across the rename")
	if got := obs.LogRotations.Value() - rotations; got != 2 {
		t.Fatalf("kubescrape_log_rotations_total moved by %v, want 2 (the truncation and the rename)", got)
	}
}

// breakReads swaps in a write-only handle on the same inode, so every read fails like an
// EIO.
func breakReads(t *testing.T, f *file) (repair func()) {
	t.Helper()
	wo, err := os.OpenFile(f.path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	good := f.f
	t.Cleanup(func() { _ = good.Close() })
	f.f = wo
	return func() {
		_ = wo.Close()
		f.f = good
	}
}

// An unreadable file must not hide its healthy replacement. Its unread rest is lost, and
// counted once.
func TestReadErrorDoesNotHideARotation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before []string // read before the errors start
	}{
		{"nothing read yet", nil},
		{"partly read", []string{"one"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx := context.Background()
			exp := &fakeExporter{}
			tl := driveTailer(dir, exp)
			tl.scanDir(tl.loadCheckpoints(), true)
			writeLog(t, dir)
			for _, body := range tc.before {
				writeLog(t, dir, timeNowCRI()+" stdout F "+body)
			}
			pass(ctx, tl, 2)
			path := filepath.Join(dir, logName)
			breakReads(t, tl.files[path])
			time.Sleep(10 * time.Millisecond) // the append must move the mtime
			writeLog(t, dir, timeNowCRI()+" stdout F unreadable")
			rotateAway(t, dir, 1)
			writeLog(t, dir, timeNowCRI()+" stdout F healthy")

			drainErrors := obs.LogDrainErrors.WithLabelValues("file")
			readErrs, drainErrs := obs.LogReadErrors.Value(), drainErrors.Value()
			delta := lossDelta()
			pass(ctx, tl, 5)
			if got, want := exp.get(), append(slices.Clone(tc.before), "healthy"); !slices.Equal(got, want) {
				t.Fatalf("exported %v, want %v", got, want)
			}
			if r, d := obs.LogReadErrors.Value()-readErrs, drainErrors.Value()-drainErrs; r != 1 || d != 1 {
				t.Fatalf("read errors %v, drain errors %v, want 1 and 1", r, d)
			}
			wantLoss(t, delta, losses{rotations: 1})
		})
	}
}

// An absent path is a rotation in progress, not an in-place rewrite, which would drop the
// unreadable rest uncounted.
func TestReadErrorWhileThePathIsAbsentIsNotARewrite(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir, timeNowCRI()+" stdout F one")
	pass(ctx, tl, 2)
	breakReads(t, tl.files[filepath.Join(dir, logName)])
	time.Sleep(10 * time.Millisecond) // the append must move the mtime
	writeLog(t, dir, timeNowCRI()+" stdout F unreadable")
	rotateAway(t, dir, 1)

	drainErrors := obs.LogDrainErrors.WithLabelValues("file")
	before := drainErrors.Value()
	delta := lossDelta()
	tl.sweep(ctx, true)
	writeLog(t, dir, timeNowCRI()+" stdout F healthy")
	pass(ctx, tl, 5)
	if got, want := exp.get(), []string{"one", "healthy"}; !slices.Equal(got, want) {
		t.Fatalf("exported %v, want %v", got, want)
	}
	if got := drainErrors.Value() - before; got != 1 {
		t.Fatalf("drain errors %v, want 1 for the unreadable rest", got)
	}
	wantLoss(t, delta, losses{rotations: 1})
}

func TestReadErrorWithoutARotationIsRetried(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir)
	pass(ctx, tl, 1)
	repair := breakReads(t, tl.files[filepath.Join(dir, logName)])
	writeLog(t, dir, timeNowCRI()+" stdout F one")

	readErrs, drainErrs := obs.LogReadErrors.Value(), obs.LogDrainErrors.WithLabelValues("file").Value()
	delta := lossDelta()
	pass(ctx, tl, 3)
	if got := obs.LogReadErrors.Value() - readErrs; got != 3 {
		t.Fatalf("read errors %v, want one per sweep", got)
	}
	repair()
	pass(ctx, tl, 1)
	if got := exp.get(); !slices.Equal(got, []string{"one"}) {
		t.Fatalf("exported %v, want the line once it could be read", got)
	}
	if got := obs.LogDrainErrors.WithLabelValues("file").Value() - drainErrs; got != 0 {
		t.Fatalf("drain errors %v for a passing read error, want 0", got)
	}
	wantLoss(t, delta, losses{})
}
