// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// subdirs must answer the same question as os.ReadDir: a disagreement by one entry
// would silently stop discovering some shape of container cgroup.
//
// The fabricated directory holds everything a walk can meet, including a symlink to
// a directory (DirEntry.IsDir is FALSE for one) and enough entries to spill past
// one getdents64 buffer, and is compared exactly. Live kernel directories change
// while they are read, so they are compared weakly (see liveDisagreements).
func TestSubdirsMatchesReadDir(t *testing.T) {
	dir := t.TempDir()
	for _, d := range []string{"kubepods.slice", "system.slice", "a", "b-c.scope", "x y", "über.slice"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"cgroup.controllers", "cpu.stat", "memory.current", "memory.stat", "pids.max"} {
		writeFile(t, filepath.Join(dir, f), "0\n")
	}
	if err := os.Symlink(filepath.Join(dir, "a"), filepath.Join(dir, "link-to-dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "nothing"), filepath.Join(dir, "dangling")); err != nil {
		t.Fatal(err)
	}
	// Past one 4 KiB buffer: ~200 entries of ~30 bytes each need two getdents64
	// calls.
	for i := range 200 {
		if err := os.Mkdir(filepath.Join(dir, "deep-"+hexID(i)[:20]), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	buf := make([]byte, dirBufBytes)

	// Nothing but this test writes to the fabricated directory, so every difference
	// is a parser bug.
	want, err := readDirSubdirs(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := subdirs(dir, buf)
	if err != nil {
		t.Fatalf("subdirs(%s): %v", dir, err)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(want, got) {
		t.Errorf("subdirs(%s) disagrees with os.ReadDir:\n got %v\nwant %v", dir, got, want)
	}

	// The live directories have entry counts, name lengths and d_type values no
	// fixture reproduces, but they MOVE: /proc's entries are process ids.
	for _, d := range []string{DefaultRoot, "/proc", "/sys/fs/cgroup/system.slice"} {
		var persistent []string
		for attempt := range liveAttempts {
			bad, readable := liveDisagreements(d, buf)
			if !readable {
				// Not present on this machine, or it went away mid-test.
				persistent = nil
				break
			}
			if len(bad) == 0 {
				persistent = nil
				break
			}
			if attempt == 0 {
				persistent = bad
			} else {
				persistent = slices.DeleteFunc(persistent, func(s string) bool { return !slices.Contains(bad, s) })
			}
			if len(persistent) == 0 {
				break
			}
		}
		if len(persistent) > 0 {
			t.Errorf("subdirs(%s) disagrees with os.ReadDir about %v on all %d attempts, for entries that were present (or absent) in both os.ReadDir listings taken either side of it: "+
				"a difference that survives that is the parser's, not the directory changing under it", d, persistent, liveAttempts)
		}
	}
}

// liveAttempts is how many times a disagreement over a live directory is
// re-measured before it counts: a parser bug reproduces on every attempt, churn
// does not.
const liveAttempts = 5

// liveDisagreements lists how subdirs and os.ReadDir disagree about a directory
// whose contents may be changing. It reports false when the directory cannot be
// listed at all.
//
// The directory is listed os.ReadDir / subdirs / os.ReadDir. subdirs owes a name in
// BOTH os.ReadDir listings and must not invent one in NEITHER; a name in only one
// appeared or vanished inside the window and is unconstrained.
func liveDisagreements(d string, buf []byte) ([]string, bool) {
	before, err := readDirSubdirs(d)
	if err != nil {
		return nil, false
	}
	got, err := subdirs(d, buf)
	if err != nil {
		return []string{"error " + err.Error()}, true
	}
	after, err := readDirSubdirs(d)
	if err != nil {
		return nil, false
	}
	have := make(map[string]bool, len(got))
	for _, n := range got {
		have[n] = true
	}
	const inBefore, inAfter = 1, 2
	seen := make(map[string]int, len(before)+len(after))
	for _, n := range before {
		seen[n] |= inBefore
	}
	for _, n := range after {
		seen[n] |= inAfter
	}
	var bad []string
	for n, when := range seen {
		if when == inBefore|inAfter && !have[n] {
			bad = append(bad, "missing "+n)
		}
	}
	for _, n := range got {
		if seen[n] == 0 {
			bad = append(bad, "invented "+n)
		}
	}
	slices.Sort(bad)
	return bad, true
}

// readDirSubdirs is the os.ReadDir half of the comparison.
func readDirSubdirs(d string) ([]string, error) {
	ents, err := os.ReadDir(d)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// An unreadable directory has to be an error, not an empty listing: a silent empty
// in a pass reported COMPLETE would retire every live container on the node.
func TestSubdirsReportsAnUnreadableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the permission bits")
	}
	dir := t.TempDir()
	sub := filepath.Join(dir, "locked")
	if err := os.Mkdir(sub, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })
	if _, err := subdirs(sub, make([]byte, dirBufBytes)); err == nil {
		t.Error("an unreadable directory listed as empty; discovery would read that as every container having gone away")
	}
	if _, err := subdirs(filepath.Join(dir, "absent"), make([]byte, dirBufBytes)); err == nil {
		t.Error("a missing directory listed as empty")
	}
	// A plain FILE is not a directory listing either; O_DIRECTORY refuses it at
	// open.
	writeFile(t, filepath.Join(dir, "afile"), "x")
	if _, err := subdirs(filepath.Join(dir, "afile"), make([]byte, dirBufBytes)); err == nil {
		t.Error("a regular file listed as a directory")
	}
}
