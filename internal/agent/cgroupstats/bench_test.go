// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// benchSampler builds a sampler over n fabricated containers with a fixed clock,
// discovered and resolved, ready for sample(). The clock is returned by POINTER:
// each container is timed from its own previous read, so callers must move it.
func benchSampler(tb testing.TB, n int) (s *Sampler, clock *time.Time, done func()) {
	tb.Helper()
	root := newRoot(tb)
	for i := range n {
		makeContainer(tb, systemdContainerDir(root, i, hexID(i)), uint64(i)*1000, 1<<20, 1<<18)
	}
	now := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	s, err := New(Config{
		Root:     root,
		Resolver: &fakeResolver{},
		Logger:   slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
		now:      func() time.Time { return now },
	})
	if err != nil {
		tb.Fatal(err)
	}
	s.discover(context.Background(), now)
	if got := s.Containers(); got != n {
		tb.Fatalf("tracked %d containers, want %d", got, n)
	}
	return s, &now, s.closeAll
}

// The read path must allocate nothing: a 200-container node makes 600 reads a
// second. A per-read path join, os.File, fmt call or strconv conversion shows up
// here.
func TestSampleAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds bookkeeping allocations")
	}
	const containers = 8
	s, clock, done := benchSampler(t, containers)
	defer done()

	got := testing.AllocsPerRun(200, func() {
		*clock = clock.Add(time.Second)
		s.sample()
	})
	if got > 0 {
		t.Errorf("sample() over %d containers allocates %.1f objects per sweep, want 0", containers, got)
	}
}

// The two readers on their own, so a regression points at the file.
func TestReadIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds bookkeeping allocations")
	}
	dir := t.TempDir()
	makeContainer(t, dir, 123456, 1<<20, 1<<18)
	fds, err := openCgroupFDs(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fds.close()
	buf := make([]byte, readBufBytes)

	if got := testing.AllocsPerRun(500, func() {
		if _, err := readField(fds.cpuStat, buf, keyUsageUsec); err != nil {
			t.Fatal(err)
		}
	}); got > 0 {
		t.Errorf("readField(cpu.stat) allocates %.1f, want 0", got)
	}
	if got := testing.AllocsPerRun(500, func() {
		if _, err := readField(fds.memStat, buf, keyInactiveFile); err != nil {
			t.Fatal(err)
		}
	}); got > 0 {
		t.Errorf("readField(memory.stat) allocates %.1f, want 0", got)
	}
	if got := testing.AllocsPerRun(500, func() {
		if _, err := readValue(fds.memCurrent, buf); err != nil {
			t.Fatal(err)
		}
	}); got > 0 {
		t.Errorf("readValue(memory.current) allocates %.1f, want 0", got)
	}
}

// BenchmarkSample reports the per-sweep cost; TestSampleAllocationBudget enforces
// it.
func BenchmarkSample(b *testing.B) {
	s, clock, done := benchSampler(b, 100)
	defer done()
	b.ReportAllocs()
	for b.Loop() {
		*clock = clock.Add(time.Second)
		s.sample()
	}
}

// BenchmarkReadField is one file's read; a container's sample is three.
func BenchmarkReadField(b *testing.B) {
	dir := b.TempDir()
	makeContainer(b, dir, 123456, 1<<20, 1<<18)
	fds, err := openCgroupFDs(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer fds.close()
	buf := make([]byte, readBufBytes)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := readField(fds.memStat, buf, keyInactiveFile); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDiscover covers the periodic walk, which runs on the discovery goroutine
// (discoverLoop). A slow walk or lookup only delays new containers; a cost under the
// mutex a sweep also takes (mainly reconcile and track) delays sampling.
func BenchmarkDiscover(b *testing.B) {
	s, clock, done := benchSampler(b, 100)
	defer done()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		s.discover(ctx, *clock)
	}
}
