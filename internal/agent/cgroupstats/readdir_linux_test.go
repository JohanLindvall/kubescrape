// SPDX-License-Identifier: MIT

//go:build linux

package cgroupstats

import (
	"path/filepath"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// Linux-tagged because only readdir_linux.go has this property: the fallback IS
// os.ReadDir and would exceed the budget.
//
// A cgroup directory holds ~45 control files and one or two children, and the walk
// wants only the children, so listing must not allocate per control file. The
// budget scales with DIRECTORIES so fatter cgroups cannot re-admit that cost.
func TestDiscoveryDoesNotAllocatePerControlFile(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis and adds bookkeeping allocations")
	}
	const containers = 20
	// A cgroup directory's real file count.
	const filesPerDir = 45
	root := newRoot(t)
	var dirs []string
	for i := range containers {
		d := systemdContainerDir(root, i, hexID(i))
		makeContainer(t, d, uint64(i)*1000, 1<<20, 1<<18)
		dirs = append(dirs, d, filepath.Dir(d))
	}
	dirs = append(dirs, root, filepath.Join(root, "kubepods.slice"),
		filepath.Join(root, "kubepods.slice", "kubepods-burstable.slice"))
	for _, d := range dirs {
		for i := range filesPerDir {
			writeFile(t, filepath.Join(d, "ctl."+string(rune('a'+i%26))+string(rune('a'+i/26))), "0\n")
		}
	}

	var found []cgroupRef
	got := testing.AllocsPerRun(20, func() {
		f, _, err := discoverContainers(root)
		if err != nil {
			t.Fatal(err)
		}
		found = f
	})
	if len(found) != containers {
		t.Fatalf("discovered %d containers, want %d", len(found), containers)
	}
	// Every directory costs a slice and a name per SUBDIRECTORY, the path joins and
	// the result entry. Ten per directory is generous for that, and an order of
	// magnitude below what listing the files costs.
	budget := float64(10 * len(dirs))
	if got > budget {
		t.Errorf("a discovery pass over %d directories holding %d control files each allocates %.0f objects, over the %.0f budget: "+
			"the listing is materialising entries it discards (os.ReadDir builds a DirEntry and a name for every control file; readdir_linux.go filters on the getdents64 entry type instead)",
			len(dirs), filesPerDir, got, budget)
	}
	t.Logf("%d directories, %d files each: %.0f allocations per pass", len(dirs), filesPerDir, got)
}
