// SPDX-License-Identifier: MIT

package cli

// Reads this container's own cgroup memory limit, never an ancestor's: the
// kubelet puts the node's allocatable memory on kubepods.slice, so an uncapped
// container would take a node-scale number for its own.

import (
	"bufio"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// cgroupRoot is the cgroup mount point; the paths here are vars for tests.
var cgroupRoot = "/sys/fs/cgroup"

// procCgroup is this process's cgroup membership file.
var procCgroup = "/proc/self/cgroup"

// procMountinfo is this process's mount table.
var procMountinfo = "/proc/self/mountinfo"

// CgroupMemoryLimit reports this container's own memory limit and the file it was
// read from, or ok=false when the workload is uncapped or the limit cannot be
// read. SetMemoryLimit and tailbuffer's maxSpans sizing must share it, so that
// they agree on how much memory this pod has.
//
// The cgroup is the one /proc/self/cgroup names. The mount root is a fallback for
// cgroup v1 containers, where that names a host path absent from the container. It
// cannot yield a node-scale number: a real host root has no limit.
func CgroupMemoryLimit() (int64, string, bool) {
	v2, v1 := cgroupPaths()
	for _, p := range limitFiles(cgroupRoot, v2, "memory.max") {
		if v, ok := readCgroupBytes(p); ok {
			return v, p, true
		}
	}
	if v1 != "" {
		for _, p := range limitFiles(filepath.Join(cgroupRoot, "memory"), v1, "memory.limit_in_bytes") {
			if v, ok := readCgroupBytes(p); ok {
				return v, p, true
			}
		}
	}
	return 0, "", false
}

// limitFiles lists the files that may hold this container's own limit, most
// specific first. A rel that would leave base is dropped, so a malformed
// /proc/self/cgroup cannot read outside the cgroup mount.
func limitFiles(base, rel, name string) []string {
	base = filepath.Clean(base)
	out := make([]string, 0, 2)
	if dir := filepath.Join(base, rel); dir != base && strings.HasPrefix(dir, base+string(filepath.Separator)) {
		out = append(out, filepath.Join(dir, name))
	}
	return append(out, filepath.Join(base, name))
}

// cgroupMountShadowed reports whether the cgroup filesystem at cgroupRoot (or its
// v1 memory directory) is rooted above this process's cgroup namespace, which
// mountinfo shows as a root starting with "/..". That is the node's /sys/fs/cgroup
// mounted over the container's own, which is then unreachable. The last entry for
// a mount point wins: it shadows the earlier ones.
func cgroupMountShadowed() (mountRoot string, shadowed bool) {
	b, err := os.ReadFile(procMountinfo)
	if err != nil {
		return "", false
	}
	targets := []string{filepath.Clean(cgroupRoot), filepath.Join(cgroupRoot, "memory")}
	found := map[string]string{}
	for line := range strings.Lines(string(b)) {
		// id parent major:minor root mountpoint options [optional...] - fstype source super
		pre, post, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		fields, fs := strings.Fields(pre), strings.Fields(post)
		if len(fields) < 5 || len(fs) < 1 || (fs[0] != "cgroup2" && fs[0] != "cgroup") {
			continue
		}
		point := unescapeMountinfo(fields[4])
		if slices.Contains(targets, point) {
			found[point] = unescapeMountinfo(fields[3])
		}
	}
	for _, point := range targets {
		if root, ok := found[point]; ok && (root == "/.." || strings.HasPrefix(root, "/../")) {
			return root, true
		}
	}
	return "", false
}

// unescapeMountinfo undoes the kernel's octal escaping of mountinfo paths
// (space, tab, newline and backslash are written as \040, \011, \012, \134).
func unescapeMountinfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var out strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				out.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		out.WriteByte(s[i])
	}
	return out.String()
}

// cgroupPaths returns this process's path in the v2 hierarchy and in the v1 memory
// controller; v1 may be empty. "/" is normal inside a cgroup namespace.
func cgroupPaths() (v2, v1 string) {
	f, err := os.Open(procCgroup)
	if err != nil {
		return "/", ""
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		// hierarchy-ID:controller-list:path
		parts := strings.SplitN(sc.Text(), ":", 3)
		if len(parts) != 3 {
			continue
		}
		switch {
		case parts[0] == "0" && parts[1] == "":
			v2 = parts[2]
		case slices.Contains(strings.Split(parts[1], ","), "memory"):
			v1 = parts[2]
		}
	}
	if v2 == "" {
		v2 = "/"
	}
	return v2, v1
}

// readCgroupBytes reads one cgroup limit file. "max" and v1's unlimited sentinel
// (near the int64 maximum) report not-ok.
func readCgroupBytes(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	s := strings.TrimSpace(string(b))
	if s == "max" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= 1<<62 {
		return 0, false
	}
	return v, true
}
