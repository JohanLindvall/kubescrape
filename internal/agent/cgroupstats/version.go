// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Filesystem magics, from linux/magic.h.
const (
	cgroup2Magic = 0x63677270
	cgroup1Magic = 0x0027e0eb
)

// controllersFile exists in every cgroup v2 DIRECTORY and nowhere in a v1
// hierarchy.
const controllersFile = "cgroup.controllers"

// ErrUnsupportedNode reports that the node's cgroup layout, not anything the
// operator typed, is what this sampler cannot read: a cgroup v1 hierarchy at any
// root (see v1Error), or an unusable default root.
//
// The caller disables this pipeline and keeps the others. On a mixed fleet, failing
// instead would CrashLoop the DaemonSet, logs included, on every v1 node, and
// -check-config cannot know the node's cgroup version.
var ErrUnsupportedNode = errors.New("cgroupstats: this node does not expose a cgroup v2 hierarchy")

// v1Error is checkCgroup2's verdict that root IS a cgroup v1 hierarchy: a v1
// controller mount, or the tmpfs holding them, recognised by its `memory` child.
//
// New treats it as ErrUnsupportedNode even at an EXPLICIT root: it proves the
// operator pointed at the node's cgroup mount, and the chart renders an explicit
// root by default.
type v1Error struct {
	root string
	// controller is the v1 controller mount that proved it, "" when it is the root
	// itself.
	controller string
}

func (e *v1Error) Error() string {
	what := e.root + " is a cgroup v1 hierarchy"
	if e.controller != "" {
		what = e.root + " holds a cgroup v1 hierarchy (" + e.controller + " is a cgroup v1 controller mount)"
	}
	return what + "; the cgroup sampler reads cgroup v2 only " +
		"(v1 spells cumulative CPU time cpuacct.usage in nanoseconds and has no memory.current, so the files this reads are absent or mean something else). " +
		"Boot the node with systemd.unified_cgroup_hierarchy=1, or leave -cgroup-stats off on v1 nodes"
}

// checkCgroup2 reports whether root is a cgroup v2 hierarchy with the memory
// controller. v1 must be refused, not tried: its CPU time is in nanoseconds, so the
// rates would be plausible and wrong.
//
// The statfs magic settles a v2 mount, but a v1 node's /sys/fs/cgroup is a tmpfs, so
// a miss falls through to cgroup.controllers, which every v2 directory has (as does a
// test tree).
//
// Its contents must list memory. A systemd hybrid node's unified mount is cgroup2
// with no controllers: every container would resolve and none would open.
func checkCgroup2(root string) error {
	magic, merr := fsMagic(root)
	if merr == nil && magic == cgroup1Magic {
		return &v1Error{root: root}
	}
	controllers, err := os.ReadFile(filepath.Join(root, controllersFile))
	if err != nil {
		if merr == nil && magic == cgroup2Magic {
			return fmt.Errorf("%s is a cgroup v2 mount but its %s could not be read, so whether the memory controller is available cannot be told: %w",
				root, controllersFile, err)
		}
		// The root's magic says nothing on a v1 node, but the memory controller's
		// does. A directory merely named `memory` is not evidence.
		if mem := filepath.Join(root, "memory"); isCgroupV1Mount(mem) {
			return &v1Error{root: root, controller: mem}
		}
		return fmt.Errorf("%s is not a cgroup v2 hierarchy: it holds no %s file (a cgroup v1 node has one directory per controller here instead, and an unmounted path has nothing). "+
			"The cgroup sampler reads cgroup v2 only; mount the host's %s read-only into this container, or point -cgroup-stats-root at where it is mounted",
			root, controllersFile, DefaultRoot)
	}
	if !slices.Contains(strings.Fields(string(controllers)), "memory") {
		return fmt.Errorf("%s is a cgroup v2 hierarchy without the memory controller (its %s lists %q), so no container cgroup below it has the memory.current and memory.stat this sampler reads. "+
			"On a systemd hybrid node this is the unified mount (/sys/fs/cgroup/unified), whose controllers all live in the v1 hierarchy: boot the node with systemd.unified_cgroup_hierarchy=1, or leave -cgroup-stats off there",
			root, controllersFile, strings.TrimSpace(string(controllers)))
	}
	return nil
}

func isCgroupV1Mount(path string) bool {
	magic, err := fsMagic(path)
	return err == nil && magic == cgroup1Magic
}
