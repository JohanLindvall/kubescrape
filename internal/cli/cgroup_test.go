// SPDX-License-Identifier: MIT

package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeCgroup points the readers at a fixture tree; procLines becomes
// /proc/self/cgroup.
func fakeCgroup(t *testing.T, procLines string, files map[string]string) {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	proc := filepath.Join(root, "proc-self-cgroup")
	if err := os.WriteFile(proc, []byte(procLines), 0o644); err != nil {
		t.Fatal(err)
	}
	// No mount table unless fakeMountinfo writes one: the real one describes this
	// machine.
	oldRoot, oldProc, oldMounts := cgroupRoot, procCgroup, procMountinfo
	cgroupRoot, procCgroup, procMountinfo = root, proc, filepath.Join(root, "proc-self-mountinfo")
	t.Cleanup(func() { cgroupRoot, procCgroup, procMountinfo = oldRoot, oldProc, oldMounts })
}

// fakeMountinfo writes the fixture's /proc/self/mountinfo; %s in lines is its
// cgroup mount point.
func fakeMountinfo(t *testing.T, lines string) {
	t.Helper()
	body := strings.ReplaceAll(lines, "%s", cgroupRoot)
	if err := os.WriteFile(procMountinfo, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// The last entry at a mount point is the visible one.
func TestCgroupMountShadowedReadsTheVisibleMount(t *testing.T) {
	fakeCgroup(t, "0::/\n", map[string]string{})
	for _, tc := range []struct {
		name, lines string
		want        bool
	}{
		{"own namespace root", "30 25 0:26 / %s rw - cgroup2 cgroup2 rw\n", false},
		{"ancestor", "30 25 0:26 /../.. %s rw - cgroup2 cgroup2 rw\n", true},
		{"one level up", "30 25 0:26 /.. %s rw - cgroup2 cgroup2 rw\n", true},
		{"a dotted name is not a parent", "30 25 0:26 /..foo %s rw - cgroup2 cgroup2 rw\n", false},
		{"shadowed, then shadowed again by the container's own", "30 25 0:26 /../.. %s rw - cgroup2 cgroup2 rw\n31 25 0:27 / %s rw - cgroup2 cgroup2 rw\n", false},
		{"v1 memory controller", "30 25 0:26 /.. %s/memory rw master:1 - cgroup cgroup rw,memory\n", true},
		{"not a cgroup filesystem", "30 25 0:26 /../.. %s rw - tmpfs tmpfs rw\n", false},
		{"another mount point", "30 25 0:26 /../.. %s-other rw - cgroup2 cgroup2 rw\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeMountinfo(t, tc.lines)
			if _, got := cgroupMountShadowed(); got != tc.want {
				t.Errorf("shadowed = %v, want %v", got, tc.want)
			}
		})
	}
	fakeMountinfo(t, `30 25 0:26 /../a\040b %s rw - cgroup2 cgroup2 rw`+"\n")
	if root, shadowed := cgroupMountShadowed(); !shadowed || root != `/../a\040b` {
		t.Errorf("root = %q, shadowed = %v; want the root as the kernel writes it", root, shadowed)
	}
}

// In its own cgroup namespace the container's limit is at the mount point.
func TestCgroupLimitInACgroupNamespace(t *testing.T) {
	fakeCgroup(t, "0::/\n", map[string]string{"memory.max": "536870912\n"})
	got, path, ok := CgroupMemoryLimit()
	if !ok || got != 536870912 {
		t.Fatalf("limit = %d, %q, %v; want 536870912", got, path, ok)
	}
}

// With cgroupns=host the mount point is the node's root cgroup, and the limit is
// at the path /proc/self/cgroup names.
func TestCgroupLimitWithoutACgroupNamespace(t *testing.T) {
	const path = "kubepods.slice/kubepods-burstable.slice/pod123.slice/cri-containerd-abc.scope"
	fakeCgroup(t, "0::/"+path+"\n", map[string]string{
		"memory.max":                       "max\n",
		path + "/memory.max":               "268435456\n",
		filepath.Dir(path) + "/memory.max": "1073741824\n",
	})
	got, _, ok := CgroupMemoryLimit()
	if !ok || got != 268435456 {
		t.Fatalf("limit = %d, %v; want 268435456", got, ok)
	}
}

// An uncapped container must report no limit although its ancestors have one:
// kubepods.slice carries the node's allocatable memory, which would become a
// node-sized heap goal.
func TestAncestorLimitIsNotInherited(t *testing.T) {
	const path = "kubepods.slice/kubepods-burstable.slice/pod123.slice/cri-containerd-abc.scope"
	fakeCgroup(t, "0::/"+path+"\n", map[string]string{
		"memory.max":                "max\n",
		"kubepods.slice/memory.max": "67386466304\n", // node allocatable
		"kubepods.slice/kubepods-burstable.slice/memory.max": "50000000000\n",
		filepath.Dir(path) + "/memory.max":                   "1073741824\n", // pod slice
		path + "/memory.max":                                 "max\n",        // this container: uncapped
	})
	if v, p, ok := CgroupMemoryLimit(); ok {
		t.Fatalf("an uncapped container inherited %d from %q", v, p)
	}
}

func TestCgroupLimitV1(t *testing.T) {
	fakeCgroup(t, "8:memory:/docker/abc\n", map[string]string{
		"memory/docker/abc/memory.limit_in_bytes": "268435456\n",
	})
	got, _, ok := CgroupMemoryLimit()
	if !ok || got != 268435456 {
		t.Fatalf("limit = %d, %v; want 268435456", got, ok)
	}
}

// On v1 the container's own cgroup is mounted at the controller root, while
// /proc/self/cgroup names a host path that does not exist in the container.
func TestCgroupLimitV1BindMountedController(t *testing.T) {
	fakeCgroup(t, "8:memory:/kubepods/burstable/pod123/abcdef\n", map[string]string{
		"memory/memory.limit_in_bytes": "268435456\n",
	})
	got, path, ok := CgroupMemoryLimit()
	if !ok || got != 268435456 {
		t.Fatalf("limit = %d, %q, %v; want 268435456 from the mounted controller root", got, path, ok)
	}
}

// None of the ways to say "not capped" may be read as a limit.
func TestUncappedReportsNoLimit(t *testing.T) {
	cases := map[string]map[string]string{
		"v2 max":        {"memory.max": "max\n"},
		"v1 sentinel":   {"memory/memory.limit_in_bytes": "9223372036854771712\n"},
		"nothing there": {},
	}
	for name, files := range cases {
		t.Run(name, func(t *testing.T) {
			fakeCgroup(t, "0::/\n8:memory:/\n", files)
			if v, _, ok := CgroupMemoryLimit(); ok {
				t.Fatalf("reported a limit of %d for an uncapped hierarchy", v)
			}
		})
	}
}

// A path that escapes the mount point must read nothing above it.
func TestPathEscapeStaysUnderTheMount(t *testing.T) {
	fakeCgroup(t, "0::/../../../../etc\n", map[string]string{"memory.max": "max\n"})
	if v, p, ok := CgroupMemoryLimit(); ok {
		t.Fatalf("escaped the mount: %d from %q", v, p)
	}
	for _, p := range limitFiles(cgroupRoot, "/../../../../etc", "memory.max") {
		if p != filepath.Join(cgroupRoot, "memory.max") {
			t.Fatalf("limitFiles offered %q, outside %q", p, cgroupRoot)
		}
	}
}
