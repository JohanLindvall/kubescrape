// SPDX-License-Identifier: MIT

package cli

// A soft memory limit from the cgroup's, turning an OOMKill into GC pressure: GOGC
// alone ignores the container limit. It can only lower the heap goal.
//
// It is read from the cgroup, not set by the chart, so that every way of deploying
// gets it; the downward API cannot express a fraction. There is no fallback to the
// host's MemTotal: an uncapped workload has nothing to be insured against, and
// does not own the node's memory.
//
// Accepted residual: it is read once, so an in-place resize leaves the old value
// until the container restarts, and after a shrink the limit may be too high to
// help. A memory resizePolicy of RestartContainer avoids that.

import (
	"log/slog"
	"math"
	"os"
	"runtime/debug"
)

// memLimitShare is the fraction of the cgroup limit given to the Go runtime. The
// rest is for what GOMEMLIMIT does not count: mapped text, cgo memory and what the
// kernel charges to the cgroup.
const memLimitShare = 0.9

// SetMemoryLimit gives the Go runtime a soft memory limit derived from this
// container's cgroup limit. It does nothing when the workload is uncapped or
// GOMEMLIMIT is set.
//
// The environment must be checked as well as the runtime: GOMEMLIMIT=off reads back
// as the same value as unset, and overriding it would ignore an explicit opt-out.
func SetMemoryLimit(log *slog.Logger) {
	if v := os.Getenv("GOMEMLIMIT"); v != "" {
		log.Info("GOMEMLIMIT is set in the environment; leaving the Go soft memory limit alone",
			"limitBytes", debug.SetMemoryLimit(-1), "note", "GOMEMLIMIT is the override; GOMEMLIMIT=off disables the soft limit")
		return
	}
	if cur := debug.SetMemoryLimit(-1); cur != math.MaxInt64 {
		log.Info("Go soft memory limit already set; leaving it alone",
			"limitBytes", cur, "note", "GOMEMLIMIT is the override")
		return
	}
	limit, path, ok := CgroupMemoryLimit()
	if !ok {
		if mountRoot, shadowed := cgroupMountShadowed(); shadowed {
			// Warn: the node's hierarchy is mounted over this container's own, so
			// a capped pod would silently run without the limit.
			log.Warn("the cgroup filesystem is an ancestor hierarchy mounted over this container's own; its memory limit cannot be read, so no Go soft memory limit is set",
				"path", cgroupRoot, "note", "mount the node's cgroup hierarchy somewhere else (e.g. /host/sys/fs/cgroup, with -cgroup-stats-root pointing at it), or set GOMEMLIMIT; mountinfo root "+mountRoot)
			return
		}
		// Not a warning: running uncapped is a legitimate, documented shape.
		log.Debug("no cgroup memory limit found; leaving the Go heap goal to GOGC alone",
			"note", "set a container memory limit, or GOMEMLIMIT, to bound the heap goal")
		return
	}
	soft := int64(float64(limit) * memLimitShare)
	if soft <= 0 {
		return
	}
	debug.SetMemoryLimit(soft)
	log.Info("Go soft memory limit set from the cgroup memory limit",
		"limitBytes", soft, "cgroupLimitBytes", limit, "share", memLimitShare, "path", path,
		"note", "a heap excursion now costs GC instead of an OOMKill; set GOMEMLIMIT to override")
}
