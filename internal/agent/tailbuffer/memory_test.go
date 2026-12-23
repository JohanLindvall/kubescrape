// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The other tests use extreme bounds and must not depend on the machine's RAM.
// With an unknown limit memory.go neither derives nor refuses; tests about the
// budget set their own.
func TestMain(m *testing.M) {
	memLimit = func() (int64, string) { return 0, "unknown (test)" }
	os.Exit(m.Run())
}

// testLog collects the log output.
func testLog(t *testing.T) (*slog.Logger, func() string) {
	t.Helper()
	var sb strings.Builder
	h := slog.NewTextHandler(&sb, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), sb.String
}

const gib = int64(1) << 30

// A default ceiling the container cannot afford is lowered, not left for the
// OOM killer to find.
func TestDefaultMaxSpansIsLoweredToFitTheMemoryLimit(t *testing.T) {
	log, out := testLog(t)
	s := settings{maxSpans: defaultMaxSpans, maxSpansPerTrace: 1000}
	// A quarter of 256 MiB is 64 MiB, which affords 65536 spans.
	if err := applyMemoryBudget(&s, false, 256<<20, "test", log); err != nil {
		t.Fatal(err)
	}
	if s.maxSpans != 65536 {
		t.Fatalf("maxSpans %d, want the affordable 65536 (the default %d does not fit a 256 MiB limit)", s.maxSpans, defaultMaxSpans)
	}
	if !strings.Contains(out(), "lowering the tail-sampling maxSpans default") {
		t.Fatalf("the derivation was silent; log was:\n%s", out())
	}
}

// New refuses a ceiling below maxSpansPerTrace, so deriving one would turn a
// memory limit into a startup failure.
func TestDerivedMaxSpansStaysAboveMaxSpansPerTrace(t *testing.T) {
	log, _ := testLog(t)
	s := settings{maxSpans: defaultMaxSpans, maxSpansPerTrace: 5000}
	if err := applyMemoryBudget(&s, false, 16<<20, "test", log); err != nil { // affords 4096
		t.Fatal(err)
	}
	if s.maxSpans < s.maxSpansPerTrace {
		t.Fatalf("derived maxSpans %d below maxSpansPerTrace %d: New would refuse its own derivation", s.maxSpans, s.maxSpansPerTrace)
	}
}

func TestDefaultMaxSpansIsKeptWhenItFits(t *testing.T) {
	log, _ := testLog(t)
	s := settings{maxSpans: defaultMaxSpans, maxSpansPerTrace: 1000}
	if err := applyMemoryBudget(&s, false, 4*gib, "test", log); err != nil {
		t.Fatal(err)
	}
	if s.maxSpans != defaultMaxSpans {
		t.Fatalf("maxSpans %d, want the default %d untouched at a 4 GiB limit", s.maxSpans, defaultMaxSpans)
	}
}

// An explicit ceiling above the budget share is honoured, with a warning.
func TestExplicitMaxSpansAboveTheBudgetWarns(t *testing.T) {
	log, out := testLog(t)
	s := settings{maxSpans: 500_000, maxSpansPerTrace: 1000} // ~500 MiB
	if err := applyMemoryBudget(&s, true, gib, "test", log); err != nil {
		t.Fatal(err)
	}
	if s.maxSpans != 500_000 {
		t.Fatalf("an explicit maxSpans was changed to %d", s.maxSpans)
	}
	if !strings.Contains(out(), "above this workload's memory budget") {
		t.Fatalf("an over-budget explicit ceiling was accepted silently; log was:\n%s", out())
	}
}

// An explicit ceiling that needs the whole limit is refused: it would be
// OOM-killed before reaching its own bound, losing every buffered span.
func TestExplicitMaxSpansThatCannotFitIsRefused(t *testing.T) {
	log, _ := testLog(t)
	s := settings{maxSpans: 2_000_000, maxSpansPerTrace: 1000} // ~2 GiB
	err := applyMemoryBudget(&s, true, gib, "cgroup v2 memory.max", log)
	if err == nil {
		t.Fatal("a maxSpans needing more than the entire memory limit was accepted")
	}
	for _, want := range []string{"2000000", "memory limit", "add shards"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal must name the arithmetic and a remedy; %q missing from: %v", want, err)
		}
	}
}

// With no readable limit nothing is derived or refused, but the estimate is
// still logged.
func TestUnknownLimitOnlyReports(t *testing.T) {
	log, out := testLog(t)
	s := settings{maxSpans: 10_000_000, maxSpansPerTrace: 1000}
	if err := applyMemoryBudget(&s, true, 0, "", log); err != nil {
		t.Fatal(err)
	}
	if s.maxSpans != 10_000_000 {
		t.Fatal("an unknown limit changed the ceiling")
	}
	if !strings.Contains(out(), "without a known memory ceiling") {
		t.Fatalf("the sizing was not reported; log was:\n%s", out())
	}
}

// A config that could only be OOM-killed must fail at startup.
func TestNewRefusesAConfigThatImpliesAnOOM(t *testing.T) {
	old := memLimit
	memLimit = func() (int64, string) { return 512 << 20, "test limit" }
	defer func() { memLimit = old }()

	_, err := New(Config{Config: alwaysCfg(), MaxSpans: 4_000_000}, discard{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if err == nil {
		t.Fatal("New accepted a maxSpans eight times the workload's memory limit")
	}
	if !strings.Contains(err.Error(), "OOM-killed") {
		t.Fatalf("the error must say what happens: %v", err)
	}
}

// The operator did not ask for the default, so it is lowered rather than
// refused.
func TestNewLowersTheDefaultCeiling(t *testing.T) {
	old := memLimit
	memLimit = func() (int64, string) { return 256 << 20, "test limit" }
	defer func() { memLimit = old }()

	b, err := New(Config{Config: alwaysCfg()}, discard{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if b.set.maxSpans >= defaultMaxSpans {
		t.Fatalf("maxSpans %d was not lowered from the default %d under a 256 MiB limit", b.set.maxSpans, defaultMaxSpans)
	}
}

// The host-RAM fallback's reader. internal/cli tests the cgroup one.
func TestReadMemTotal(t *testing.T) {
	dir := t.TempDir()
	meminfo := filepath.Join(dir, "meminfo")
	if err := os.WriteFile(meminfo, []byte("MemFree:  123 kB\nMemTotal:       2097152 kB\nBuffers: 1 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if v, ok := readMemTotal(meminfo); !ok || v != 2*gib {
		t.Fatalf("readMemTotal: got %d %v, want 2 GiB", v, ok)
	}
	if _, ok := readMemTotal(filepath.Join(dir, "absent")); ok {
		t.Fatal("a missing file must read as no limit")
	}
}

// The container's own cgroup limit wins; the host's RAM is only the fallback
// for a workload with no limit. Sized against the node's RAM, a capped pod
// would get a ceiling it cannot afford.
func TestMemoryLimitPrefersTheContainersOwnCgroup(t *testing.T) {
	dir := t.TempDir()
	meminfo := filepath.Join(dir, "meminfo")
	if err := os.WriteFile(meminfo, []byte("MemTotal:       67108864 kB\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldCg, oldMI := cgroupLimit, memInfo
	t.Cleanup(func() { cgroupLimit, memInfo = oldCg, oldMI })
	memInfo = meminfo

	// A capped container: its own cgroup answers and the host's RAM is not
	// consulted.
	cgroupLimit = func() (int64, string, bool) {
		return gib, "/sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/pod-uid/container/memory.max", true
	}
	v, source := detectMemoryLimit()
	if v != gib {
		t.Errorf("limit = %d, want the container's own %d", v, gib)
	}
	if strings.Contains(source, "MemTotal") || strings.Contains(source, "no memory limit") {
		t.Errorf("limitSource = %q: a capped pod was described as uncapped", source)
	}
	if !strings.Contains(source, "memory.max") {
		t.Errorf("limitSource = %q: it must name the file the number came from", source)
	}

	// An uncapped one: the host's RAM, and the source says so.
	cgroupLimit = func() (int64, string, bool) { return 0, "", false }
	v, source = detectMemoryLimit()
	if v != 64*gib {
		t.Errorf("limit = %d, want the host's %d", v, 64*gib)
	}
	if !strings.Contains(source, "no memory limit") {
		t.Errorf("limitSource = %q, want the uncapped wording", source)
	}

	memInfo = filepath.Join(dir, "absent")
	if v, source := detectMemoryLimit(); v != 0 || source != "" {
		t.Errorf("detectMemoryLimit() = %d, %q; want 0, \"\" when nothing can be read", v, source)
	}
}
