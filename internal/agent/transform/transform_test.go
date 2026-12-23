// SPDX-License-Identifier: MIT

package transform

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// compileStarlark compiles one batch section; src must define transform(batch).
func compileStarlark(signal, src string) (*starlarkProgram, error) {
	return compileStarlarkFn(signal, src, "transform")
}

type capExp struct {
	logs    []plog.Logs
	metrics []pmetric.Metrics
	traces  []ptrace.Traces
}

func (c *capExp) ExportLogs(_ context.Context, ld plog.Logs) error {
	c.logs = append(c.logs, ld)
	return nil
}
func (c *capExp) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.metrics = append(c.metrics, md)
	return nil
}
func (c *capExp) ExportTraces(_ context.Context, td ptrace.Traces) error {
	c.traces = append(c.traces, td)
	return nil
}

func logsPayload(bodies ...string) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("k8s.namespace.name", "ns1")
	lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
	for _, b := range bodies {
		lr := lrs.AppendEmpty()
		lr.Body().SetStr(b)
		lr.Attributes().PutStr("level", "info")
	}
	return ld
}

func TestLogTransformMutateAndDrop(t *testing.T) {
	prog, err := Compile([]byte(`
logs: |
  def transform(batch):
      for r in batch:
          if "noisy" in r.body:
              r.drop()
              continue
          r.body = r.body.replace("world", "there")
          r.attributes["seen"] = True
          r.resource["env"] = "prod"
`))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)

	if err := w.ExportLogs(context.Background(), logsPayload("hello world", "noisy debug spam")); err != nil {
		t.Fatal(err)
	}
	if len(next.logs) != 1 {
		t.Fatalf("batches = %d", len(next.logs))
	}
	ld := next.logs[0]
	lrs := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	if lrs.Len() != 1 {
		t.Fatalf("records = %d, want the noisy one dropped", lrs.Len())
	}
	if got := lrs.At(0).Body().Str(); got != "hello there" {
		t.Fatalf("body = %q", got)
	}
	if v, ok := lrs.At(0).Attributes().Get("seen"); !ok || !v.Bool() {
		t.Fatal("record attribute not set")
	}
	if v, ok := ld.ResourceLogs().At(0).Resource().Attributes().Get("env"); !ok || v.Str() != "prod" {
		t.Fatal("resource attribute not set")
	}
	if _, ok := lrs.At(0).Attributes().Get(DropMarker); ok {
		t.Fatal("drop marker leaked into export")
	}
}

func TestAllDroppedAcksWithoutForwarding(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch):\n      for r in batch:\n          r.drop()\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	if err := w.ExportLogs(context.Background(), logsPayload("a", "b")); err != nil {
		t.Fatal(err)
	}
	if len(next.logs) != 0 {
		t.Fatal("empty payload forwarded")
	}
}

func TestMetricAndTraceTransforms(t *testing.T) {
	prog, err := Compile([]byte(`
metrics: |
  def transform(batch):
      for m in batch:
          if m.name == "kill_me":
              m.drop()
          elif m.name == "old_name":
              m.name = "new_name"
traces: |
  def transform(batch):
      for s in batch:
          if s.name == "healthz":
              s.drop()
`))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)

	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	// With data points, because an untyped or empty metric is pruned whatever
	// the script does.
	kill := sm.Metrics().AppendEmpty()
	kill.SetName("kill_me")
	kill.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	keep := sm.Metrics().AppendEmpty()
	keep.SetName("old_name")
	keep.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(2)
	if err := w.ExportMetrics(context.Background(), md); err != nil {
		t.Fatal(err)
	}
	got := next.metrics[0].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	if got.Len() != 1 || got.At(0).Name() != "new_name" {
		t.Fatalf("metrics after transform: len=%d name=%q", got.Len(), got.At(0).Name())
	}

	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	ss.Spans().AppendEmpty().SetName("healthz")
	ss.Spans().AppendEmpty().SetName("real-work")
	if err := w.ExportTraces(context.Background(), td); err != nil {
		t.Fatal(err)
	}
	spans := next.traces[0].ResourceSpans().At(0).ScopeSpans().At(0).Spans()
	if spans.Len() != 1 || spans.At(0).Name() != "real-work" {
		t.Fatalf("spans after transform: len=%d", spans.Len())
	}
}

func TestCompileRejectsWholeConfigOnAnyError(t *testing.T) {
	_, err := Compile([]byte("logs: |\n  def transform(batch): pass\nmetrics: |\n  this is not starlark ===\n"))
	if err == nil {
		t.Fatal("bad metrics script must reject the whole config")
	}
	_, err = Compile([]byte("logs: |\n  x = 1\n"))
	if err == nil {
		t.Fatal("script without transform() must fail")
	}
}

func TestRuntimeErrorFailsExport(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch):\n      fail(\"boom\")\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	if err := w.ExportLogs(context.Background(), logsPayload("x")); err == nil {
		t.Fatal("runtime error must fail the export (producer retries)")
	}
	if len(next.logs) != 0 {
		t.Fatal("failed transform forwarded anyway")
	}
}

// writeAtomic replaces path with rename(2), as a ConfigMap update does.
// os.WriteFile truncates first, and a reload that reads the empty file gets a
// valid program with no transforms.
func writeAtomic(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".new"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// waitFor polls cond to a deadline. The reloader is woken by fsnotify and a
// ticker, so tests wait on what it publishes, never on elapsed time.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// A good edit swaps the active program and a broken one keeps the last good.
// The swap is awaited by v2's exact hash and the rejection by the failed-reload
// counter, which moves only once the reloader has read and declined the file.
// That counter is process-global, so this test must not run in parallel with
// another that reloads.
func TestReloadSwapsAndKeepsLastGoodOnFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transforms.yaml")
	v1 := "logs: |\n  def transform(batch):\n      for r in batch:\n          r.attributes[\"v\"] = \"1\"\n"
	v2 := "logs: |\n  def transform(batch):\n      for r in batch:\n          r.attributes[\"v\"] = \"2\"\n"
	broken := "logs: |\n  broken ===\n"
	writeAtomic(t, path, v1)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	// A short poll, so that the fallback for fsnotify runs too.
	go func() { defer close(done); Reload(ctx, w, path, 20*time.Millisecond, testLogger()) }()

	h1, h2 := contentHash([]byte(v1)), contentHash([]byte(v2))
	if got := w.Active().Hash; got != h1 {
		t.Fatalf("initial program hash %s, want v1 %s", got, h1)
	}

	writeAtomic(t, path, v2)
	waitFor(t, "the v2 program to go active", func() bool { return w.Active().Hash == h2 })

	// Broken edit: v2 must survive it.
	mustBeV2 := func(when string) {
		t.Helper()
		if got := w.Active().Hash; got != h2 {
			t.Fatalf("broken edit displaced the last good program %s: active %s, want v2 %s", when, got, h2)
		}
	}
	failed := obs.TransformReloads.WithLabelValues("failed")
	before := failed.Value()
	writeAtomic(t, path, broken)
	waitFor(t, "the broken file to be read and rejected", func() bool { return failed.Value() > before })
	mustBeV2("at the moment the reload was rejected")
	// And after the reloader has exited: nothing is left that could swap late.
	cancel()
	<-done
	mustBeV2("after the reloader stopped")
}

func testLogger() *slog.Logger { return slog.Default() }

// The drop marker is in the metric's Metadata, not its name, so a rename after
// drop() must not save the metric.
func TestMetricDropThenRename(t *testing.T) {
	prog, err := Compile([]byte("metrics: |\n  def transform(batch):\n      for m in batch:\n          m.drop()\n          m.name = \"survivor\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	md := pmetric.NewMetrics()
	// With a data point, so that drop() removes it and not the empty-metric
	// prune.
	victim := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	victim.SetName("victim")
	victim.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	if err := w.ExportMetrics(context.Background(), md); err != nil {
		t.Fatal(err)
	}
	if len(next.metrics) != 0 {
		got := next.metrics[0].ResourceMetrics()
		if got.Len() > 0 {
			t.Fatalf("drop lost to rename: metric %q exported", got.At(0).ScopeMetrics().At(0).Metrics().At(0).Name())
		}
	}
}

// The step limit turns a huge top-level comprehension into a config error.
func TestCompileBoundsTopLevelComprehension(t *testing.T) {
	done := make(chan error, 1)
	go func() {
		_, err := Compile([]byte("logs: |\n  _ = [x for x in range(100000000000)]\n  def transform(batch): pass\n"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("unbounded comprehension compiled without error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("compile hung on a top-level comprehension (no step limit)")
	}
}

func TestSetSeverityNumber(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch):\n      for r in batch:\n          r.severity_number = 17\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	if err := w.ExportLogs(context.Background(), logsPayload("x")); err != nil {
		t.Fatal(err)
	}
	sev := next.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).SeverityNumber()
	if int(sev) != 17 {
		t.Fatalf("severity_number = %d, want 17", int(sev))
	}
}

// An unmarked transform must not mutate its input: producers such as
// logchain.Pending and tailbuffer's drain retry the same object, and the
// spanmetrics tap reads a forwarded trace after the export. handoff_test.go
// covers marked payloads.
func TestTransformDoesNotMutateInput(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch):\n      for r in batch:\n          r.body = \"[node] \" + r.body\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	ld := logsPayload("hello")

	if err := w.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	if got := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str(); got != "hello" {
		t.Fatalf("input mutated: body = %q", got)
	}
	if got := next.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str(); got != "[node] hello" {
		t.Fatalf("forwarded = %q", got)
	}
	// Exporting the same object again must not apply the script twice.
	next2 := &capExp{}
	w2 := Wrap(next2, next2, prog)
	if err := w2.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	if got := next2.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str(); got != "[node] hello" {
		t.Fatalf("retry double-applied: %q (want single [node] prefix)", got)
	}
}

// A file without a traces section must still pass traces through.
func TestLogsOnlyTransformForwardsTraces(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n  def transform(batch): pass\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	td := ptrace.NewTraces()
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("s")
	if err := w.ExportTraces(context.Background(), td); err != nil {
		t.Fatalf("logs-only transform broke traces: %v", err)
	}
	if len(next.traces) != 1 {
		t.Fatal("trace not forwarded")
	}
}

// A fork shares the parent's program. The agent runs one chain through the
// router and one around it, and a reload must reach both.
func TestForkSharesTheReloadedProgram(t *testing.T) {
	renamer, err := Compile([]byte(`
metrics: |
  def transform(batch):
      for m in batch:
          m.name = "renamed"
`))
	if err != nil {
		t.Fatal(err)
	}
	mainNext, forkNext := &capExp{}, &capExp{}
	w := Wrap(mainNext, nil, nil) // no program yet
	f := w.Fork(forkNext, nil)

	one := func() pmetric.Metrics {
		md := pmetric.NewMetrics()
		m := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		m.SetName("original")
		m.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
		return md
	}
	if err := f.ExportMetrics(context.Background(), one()); err != nil {
		t.Fatal(err)
	}
	if got := forkNext.metrics[0].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name(); got != "original" {
		t.Fatalf("fork applied a program before any was installed: name=%q", got)
	}

	// Swapping on the parent, which the reloader holds, must apply to the fork.
	w.Swap(renamer)
	if f.Active() != w.Active() {
		t.Fatal("fork and parent report different active programs")
	}
	if err := f.ExportMetrics(context.Background(), one()); err != nil {
		t.Fatal(err)
	}
	if got := forkNext.metrics[1].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name(); got != "renamed" {
		t.Fatalf("fork metric name = %q; the parent's swapped program must apply to it", got)
	}
	if len(mainNext.metrics) != 0 {
		t.Fatalf("main chain received %d payloads; the fork must forward to its OWN downstream", len(mainNext.metrics))
	}
}

// Get reports found for a missing key, so that scripts can write `attrs["k"] !=
// None`. Without Has, `"k" in attrs` would always be True, and a drop keyed on
// it would silently drop everything.
func TestAttributeMembershipIsNotAlwaysTrue(t *testing.T) {
	prog, err := Compile([]byte("logs: |\n" +
		"  def transform(batch):\n" +
		"      for r in batch:\n" +
		"          if \"debug\" in r.attributes:\n" +
		"              r.drop()\n" +
		"          if \"k8s.namespace.name\" not in r.resource:\n" +
		"              r.drop()\n"))
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)

	ld := logsPayload("keep-me", "drop-me")
	ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(1).Attributes().PutStr("debug", "1")

	if err := w.ExportLogs(context.Background(), ld); err != nil {
		t.Fatal(err)
	}
	if len(next.logs) != 1 {
		t.Fatalf("payloads forwarded = %d; want 1 — every record matched a membership test that is always True", len(next.logs))
	}
	lrs := next.logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	if lrs.Len() != 1 {
		t.Fatalf("records forwarded = %d; want 1 (only the one carrying `debug` drops)", lrs.Len())
	}
	if got := lrs.At(0).Body().Str(); got != "keep-me" {
		t.Errorf("forwarded %q; want keep-me", got)
	}
}

// Every poll tick and fsnotify event reads a broken file again, so a failure is
// reported once per distinct content. A new broken edit, and breaking it again
// after a recovery, are reported again.
func TestBrokenTransformsFileIsReportedOncePerDistinctEdit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transforms.yaml")
	good := "logs: |\n  def transform(batch):\n      for r in batch:\n          r.attributes[\"v\"] = \"1\"\n"
	writeAtomic(t, path, good)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	r := &reloader{w: w, path: path, log: testLogger(), currentHash: prog.Hash}

	failed := obs.TransformReloads.WithLabelValues("failed")
	// applyMany stands in for the poll ticker: it reads what is on disk 50
	// times.
	applyMany := func(content string) float64 {
		writeAtomic(t, path, content)
		before := failed.Value()
		for range 50 {
			r.apply()
		}
		return failed.Value() - before
	}

	if got := applyMany("logs: |\n  broken ===\n"); got != 1 {
		t.Fatalf("one broken edit read 50 times counted %v failures, want 1", got)
	}
	if got := applyMany("logs: |\n  also broken ===\n"); got != 1 {
		t.Fatalf("a DIFFERENT broken edit counted %v failures, want 1: the dedupe must not swallow a new edit", got)
	}
	if got := w.Active().Hash; got != prog.Hash {
		t.Fatalf("active %s, want the last good %s", got, prog.Hash)
	}
	if got := applyMany(good + "metrics: |\n  def transform(batch): pass\n"); got != 0 {
		t.Fatalf("a good edit counted %v failures, want 0", got)
	}
	if got := applyMany("logs: |\n  broken ===\n"); got != 1 {
		t.Fatalf("breaking it again after a recovery counted %v failures, want 1", got)
	}
	// An unreadable file is the same condition.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	before := failed.Value()
	for range 50 {
		r.apply()
	}
	if got := failed.Value() - before; got != 1 {
		t.Fatalf("a missing file read 50 times counted %v failures, want 1", got)
	}
}

// An unchanged file is the active program's own source and must not be compiled
// again: that runs every section's module top level, print() included.
func TestUnchangedTransformsFileDoesNotRerunModuleCode(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	dir := t.TempDir()
	path := filepath.Join(dir, "transforms.yaml")
	src := "logs: |\n  print(\"module ran\")\n  def transform(batch):\n      pass\n"
	writeAtomic(t, path, src)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	r := &reloader{w: Wrap(&capExp{}, nil, prog), path: path, log: testLogger(), currentHash: prog.Hash}
	t.Cleanup(func() { r.setFailing(false) })
	runs := func(applies int) int {
		t.Helper()
		logged.Reset()
		for range applies {
			// Open the script-log gate each time, so a suppressed line cannot
			// pass for a module that did not run.
			scriptLogGates.logs = logdedupe.Throttle{}
			r.apply()
		}
		return strings.Count(logged.String(), "module ran")
	}
	if got := runs(3); got != 0 {
		t.Fatalf("3 re-reads of an unchanged file ran its module code %d times, want 0", got)
	}
	// Check the probe itself: an edit compiles, once.
	writeAtomic(t, path, src+"metrics: |\n  def transform(batch):\n      pass\n")
	if got := runs(3); got != 1 {
		t.Fatalf("an edit read 3 times ran its module code %d times, want 1", got)
	}
	scriptLogGates.logs = logdedupe.Throttle{}
}

// The failure counter counts distinct edits, so it cannot say the file is still
// broken, and a node restarted in that state CrashLoops.
// kubescrape_transform_reload_failing is that state: set by every broken read,
// cleared by every good one.
func TestReloadFailingGaugeTracksTheFileNotTheEvent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transforms.yaml")
	good := "logs: |\n  def transform(batch):\n      pass\n"
	writeAtomic(t, path, good)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	r := &reloader{w: Wrap(next, next, prog), path: path, log: testLogger(), currentHash: prog.Hash}
	t.Cleanup(func() { r.setFailing(false) })

	failed := obs.TransformReloads.WithLabelValues("failed")
	base := reloadsFailing.Load()
	step := func(content string, wantGauge int64, wantCounted float64) {
		t.Helper()
		if content == "" {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		} else {
			writeAtomic(t, path, content)
		}
		before := failed.Value()
		for range 5 {
			r.apply()
		}
		if got := reloadsFailing.Load() - base; got != wantGauge {
			t.Fatalf("gauge = %d, want %d", got, wantGauge)
		}
		if got := failed.Value() - before; got != wantCounted {
			t.Fatalf("failed counter moved by %v, want %v", got, wantCounted)
		}
	}

	step(good, 0, 0)
	step("logs: |\n  broken ===\n", 1, 1)
	step("logs: |\n  broken ===\n", 1, 0)      // unchanged and still broken: state holds, no new event
	step("logs: |\n  also broken ===\n", 1, 1) // a new broken edit: one event, still ONE broken file
	step(good, 0, 0)                           // fixed (and unchanged from the active program)
	step("", 1, 1)                             // an unreadable file is the same condition

	t.Run("a stopped watcher stops vouching", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		before := reloadsFailing.Load()
		go func() {
			defer close(stopped)
			Reload(ctx, Wrap(next, next, prog), path, 5*time.Millisecond, testLogger())
		}()
		waitFor(t, "the running reloader to notice the missing file", func() bool {
			return reloadsFailing.Load() == before+1
		})
		cancel()
		<-stopped
		if got := reloadsFailing.Load(); got != before {
			t.Fatalf("gauge = %d after the reloader stopped, want %d", got, before)
		}
	})
}
