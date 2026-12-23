// SPDX-License-Identifier: MIT

package cli

import (
	"bytes"
	"log/slog"
	"math"
	"runtime/debug"
	"strings"
	"testing"
)

// soleLimit runs SetMemoryLimit with the runtime limit set to before, and returns
// the resulting limit and the log. The limit is process-wide, so these tests
// cannot run in parallel.
func soleLimit(t *testing.T, before int64) (int64, string) {
	t.Helper()
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
	debug.SetMemoryLimit(before)
	var buf bytes.Buffer
	SetMemoryLimit(slog.New(NewLogfmtHandler(&buf, slog.LevelDebug)))
	return debug.SetMemoryLimit(-1), buf.String()
}

func TestSetMemoryLimitAppliesTheShareOfTheCgroupLimit(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	fakeCgroup(t, "0::/\n", map[string]string{"memory.max": "536870912\n"})
	got, logged := soleLimit(t, math.MaxInt64)
	limit := int64(536870912)
	if want := int64(float64(limit) * memLimitShare); got != want {
		t.Fatalf("soft limit = %d, want %d (%v of the cgroup limit)\n%s", got, want, memLimitShare, logged)
	}
}

// The runtime reports "off" as math.MaxInt64, the same as unset, so the variable
// itself must be read or the operator's opt-out is ignored.
func TestGOMEMLIMITOffIsNotOverridden(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "off")
	fakeCgroup(t, "0::/\n", map[string]string{"memory.max": "536870912\n"})
	got, logged := soleLimit(t, math.MaxInt64)
	if got != math.MaxInt64 {
		t.Fatalf("GOMEMLIMIT=off was overridden with a soft limit of %d\n%s", got, logged)
	}
	if !strings.Contains(logged, "leaving the Go soft memory limit alone") {
		t.Errorf("want the line saying GOMEMLIMIT was honoured, got:\n%s", logged)
	}
}

// A limit set in code shows only in the runtime's value.
func TestProgrammaticLimitIsLeftAlone(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	fakeCgroup(t, "0::/\n", map[string]string{"memory.max": "536870912\n"})
	if got, logged := soleLimit(t, 1<<30); got != 1<<30 {
		t.Fatalf("a programmatic limit of %d was replaced with %d\n%s", 1<<30, got, logged)
	}
}

// The metadata service ships uncapped on purpose, so that is no warning.
func TestUncappedSetsNoLimitQuietly(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	fakeCgroup(t, "0::/\n", map[string]string{"memory.max": "max\n"})
	fakeMountinfo(t, "30 25 0:26 / %s rw,nosuid,nodev,noexec,relatime - cgroup2 cgroup2 rw\n")
	got, logged := soleLimit(t, math.MaxInt64)
	if got != math.MaxInt64 {
		t.Fatalf("an uncapped workload got a soft limit of %d\n%s", got, logged)
	}
	if strings.Contains(logged, "level=WARN") {
		t.Errorf("an uncapped workload warned; it is a documented shape:\n%s", logged)
	}
}

// With the node's cgroup hierarchy mounted over the container's own,
// /proc/self/cgroup's "/" names the node's root and the limit cannot be found. That
// must be a warning, since a capped agent then runs without a soft limit.
func TestShadowedCgroupMountWarns(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	fakeCgroup(t, "0::/\n", map[string]string{})
	fakeMountinfo(t, "30 25 0:26 /../.. %s ro,nosuid,nodev,noexec,relatime - cgroup2 cgroup2 rw\n")
	got, logged := soleLimit(t, math.MaxInt64)
	if got != math.MaxInt64 {
		t.Fatalf("soft limit = %d from a hierarchy that is not this container's\n%s", got, logged)
	}
	if !strings.Contains(logged, "level=WARN") || !strings.Contains(logged, "ancestor hierarchy") {
		t.Errorf("want a WARN naming the shadowed mount, got:\n%s", logged)
	}
}

// The rest is for memory the cgroup charges and Go does not count.
func TestShareLeavesHeadroom(t *testing.T) {
	if memLimitShare <= 0 || memLimitShare >= 1 {
		t.Fatalf("memLimitShare = %v; must leave headroom for non-Go memory", memLimitShare)
	}
	limit := int64(512 << 20)
	soft := int64(float64(limit) * memLimitShare)
	if soft >= limit {
		t.Fatalf("soft limit %d is not below the cgroup limit %d", soft, limit)
	}
}
