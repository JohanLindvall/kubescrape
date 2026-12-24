// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func discoveredIDs(t *testing.T, root string) []string {
	t.Helper()
	found, _, err := discoverContainers(root)
	if err != nil {
		t.Fatalf("discoverContainers: %v", err)
	}
	var ids []string
	for _, c := range found {
		ids = append(ids, c.id)
	}
	sort.Strings(ids)
	return ids
}

// The kind layout, which a hardcoded /sys/fs/cgroup/kubepods.slice would miss.
func TestDiscoverKindNestedLayout(t *testing.T) {
	root := newRoot(t)
	a, b := hexID(1), hexID(2)
	makeContainer(t, kindContainerDir(root, 1, a), 1000, 1<<20, 1<<18)
	makeContainer(t, kindContainerDir(root, 1, b), 2000, 2<<20, 1<<18)

	found, _, err := discoverContainers(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 2 {
		t.Fatalf("found %d containers, want 2: %+v", len(found), found)
	}
	for _, c := range found {
		if c.podUID != podUID(1) {
			t.Errorf("container %s: podUID = %q, want %q", c.id[:8], c.podUID, podUID(1))
		}
	}
}

// Every other layout a Kubernetes node produces, discovered by the same walk.
func TestDiscoverEveryLayout(t *testing.T) {
	cases := []struct {
		name string
		dir  func(root string, pod int, cid string) string
	}{
		{"systemd burstable", systemdContainerDir},
		{"systemd guaranteed (no QoS segment)", guaranteedContainerDir},
		{"cgroupfs driver", cgroupfsContainerDir},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := newRoot(t)
			cid := hexID(7)
			makeContainer(t, tc.dir(root, 3, cid), 1000, 1<<20, 1<<18)

			found, _, err := discoverContainers(root)
			if err != nil {
				t.Fatal(err)
			}
			if len(found) != 1 {
				t.Fatalf("found %d containers, want 1: %+v", len(found), found)
			}
			if found[0].id != cid {
				t.Errorf("id = %q, want %q", found[0].id, cid)
			}
			if found[0].podUID != podUID(3) {
				t.Errorf("podUID = %q, want %q", found[0].podUID, podUID(3))
			}
		})
	}
}

// Two layouts side by side: the walk must not stop at the first kubepods root.
func TestDiscoverBothRootsAtOnce(t *testing.T) {
	root := newRoot(t)
	makeContainer(t, kindContainerDir(root, 1, hexID(1)), 1000, 1<<20, 1<<18)
	makeContainer(t, systemdContainerDir(root, 2, hexID(2)), 1000, 1<<20, 1<<18)

	ids := discoveredIDs(t, root)
	if len(ids) != 2 {
		t.Fatalf("found %v, want both containers", ids)
	}
}

// The walk must not wander into the rest of the machine's cgroups: system.slice
// holds a hundred-odd units, some with children of their own.
func TestDiscoverSkipsUnrelatedSlices(t *testing.T) {
	root := newRoot(t)
	makeContainer(t, systemdContainerDir(root, 1, hexID(1)), 1000, 1<<20, 1<<18)
	for i := range 40 {
		unit := filepath.Join(root, "system.slice", "unit-"+string(rune('a'+i%26))+".service", "deep", "deeper")
		if err := os.MkdirAll(unit, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// A container-shaped directory parked outside any pod slice must not be
	// picked up either: cgroupid.Parse's shape verdict requires a pod segment.
	if err := os.MkdirAll(filepath.Join(root, "system.slice", "cri-containerd-"+hexID(9)+".scope"), 0o755); err != nil {
		t.Fatal(err)
	}
	ids := discoveredIDs(t, root)
	if len(ids) != 1 || ids[0] != hexID(1) {
		t.Fatalf("found %v, want only the pod's container", ids)
	}
}

// CRI-O parks crio-conmon-<id>.scope beside the container's own scope, with the
// SAME id in its name. Without the dedupe one container would produce two OTLP
// resources with identical identity in one payload.
func TestDiscoverDedupesTheConmonSiblingScope(t *testing.T) {
	root := newRoot(t)
	cid := hexID(4)
	pod := filepath.Join(root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	makeContainer(t, filepath.Join(pod, "crio-"+cid+".scope"), 1000, 1<<20, 1<<18)
	makeContainer(t, filepath.Join(pod, "crio-conmon-"+cid+".scope"), 5, 1<<10, 0)

	found, _, err := discoverContainers(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 {
		t.Fatalf("found %d entries, want 1 (the conmon sibling must fold into the container): %+v", len(found), found)
	}
	if base := filepath.Base(found[0].dir); base != "crio-"+cid+".scope" {
		t.Errorf("kept %q, want the container's own scope (the shorter basename)", base)
	}
}

// The dedupe must not depend on readdir order.
func TestDiscoverConmonDedupeIsOrderIndependent(t *testing.T) {
	root := newRoot(t)
	cid := hexID(4)
	pod := filepath.Join(root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	// Created in the opposite order to the test above. By name the conmon scope
	// sorts after an id starting 0-c and before one starting d-f.
	makeContainer(t, filepath.Join(pod, "crio-conmon-"+cid+".scope"), 5, 1<<10, 0)
	makeContainer(t, filepath.Join(pod, "crio-"+cid+".scope"), 1000, 1<<20, 1<<18)

	found, _, err := discoverContainers(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || filepath.Base(found[0].dir) != "crio-"+cid+".scope" {
		t.Fatalf("got %+v, want only the container's own scope", found)
	}
}

// Pointing the flag straight at the kubepods slice must work.
func TestDiscoverWhenRootIsTheKubepodsSlice(t *testing.T) {
	base := newRoot(t)
	makeContainer(t, systemdContainerDir(base, 1, hexID(1)), 1000, 1<<20, 1<<18)
	root := filepath.Join(base, "kubepods.slice")

	ids := discoveredIDs(t, root)
	if len(ids) != 1 {
		t.Fatalf("found %v, want the container", ids)
	}
}

func TestDiscoverEmptyRootFindsNothing(t *testing.T) {
	root := newRoot(t)
	if ids := discoveredIDs(t, root); len(ids) != 0 {
		t.Fatalf("found %v in an empty hierarchy", ids)
	}
}

func TestDiscoverUnreadableRootIsAnError(t *testing.T) {
	if _, _, err := discoverContainers(filepath.Join(t.TempDir(), "not-mounted")); err == nil {
		t.Fatal("expected an error for a root that does not exist")
	}
}

// A directory BELOW the root that cannot be listed is an incomplete pass, never an
// error: Sampler.walk drops the whole pass on an error, so one unreadable
// neighbour would stop every container on the node from being discovered.
func TestDiscoverUnreadableDirectoryBesideTheRootIsIncompleteNotAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0000 directory")
	}
	root := newRoot(t)
	makeContainer(t, systemdContainerDir(root, 1, hexID(1)), 1000, 1<<20, 1<<18)
	// A sibling of kubepods.slice that the depth-0 pass descends into (a custom
	// --cgroup-root can be named anything) and cannot list.
	locked := filepath.Join(root, "kubelet.slice")
	if err := os.Mkdir(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	found, complete, err := discoverContainers(root)
	if err != nil {
		t.Fatalf("an unreadable directory beside the root failed the whole pass: %v", err)
	}
	if complete {
		t.Error("the pass reported itself COMPLETE with a directory it could not read; discovery would then retire every container the failed subtree might have held")
	}
	if len(found) != 1 {
		t.Errorf("found %d containers, want the 1 under the readable root", len(found))
	}
}

// CRI-O creates the conmon scope BEFORE the container's own, so a pass can see only
// the supervisor. A tracked container must follow a BETTER path when one appears,
// or the supervisor's few MiB are reported under the workload's identity.
func TestTrackedContainerIsRepointedAtItsOwnScope(t *testing.T) {
	h := newHarness(t)
	cid := hexID(4)
	pod := filepath.Join(h.root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	conmon := filepath.Join(pod, "crio-conmon-"+cid+".scope")
	own := filepath.Join(pod, "crio-"+cid+".scope")

	// Pass one: only the supervisor exists.
	makeContainer(t, conmon, 1000, 4<<20, 0)
	h.discover()
	if got := h.tracked[cid]; got == nil || got.dir != conmon {
		t.Fatalf("the first pass tracked %v, want the only path there was", got)
	}
	h.advance(time.Second)

	// Pass two: the container's own scope is there now.
	makeContainer(t, own, 1000, 512<<20, 0)
	h.discover()
	c := h.tracked[cid]
	if c == nil || c.dir != own {
		t.Fatalf("still sampling %v; the supervisor's cgroup is reported under the container's identity for its whole life", c.dir)
	}

	// The supervisor's readings are gone with it: they belong to another cgroup, and
	// the CPU baseline would derive one enormous rate across the switch.
	if c.mem.n != 0 || c.cpu.n != 0 || c.havePrev {
		t.Errorf("the supervisor's window survived the re-point (mem n=%d cpu n=%d havePrev=%v)", c.mem.n, c.cpu.n, c.havePrev)
	}
	h.advance(time.Second)
	setUsage(t, own, 2_000_000)
	h.advance(time.Second)
	setUsage(t, own, 3_000_000)
	h.advance(time.Second)
	g := h.exportOnce(t)[cid]
	if g[nameMemMax] != float64(512<<20) {
		t.Errorf("%s = %v, want the container's own %v", nameMemMax, g[nameMemMax], float64(512<<20))
	}
}

// A re-point is announced only once it has HAPPENED. A better path that cannot be
// opened stays listed, so every pass retries it and would repeat a false line.
func TestARepointThatCannotOpenIsNotAnnounced(t *testing.T) {
	h := newHarness(t)
	cid := hexID(4)
	pod := filepath.Join(h.root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	conmon := filepath.Join(pod, "crio-conmon-"+cid+".scope")
	own := filepath.Join(pod, "crio-"+cid+".scope")
	makeContainer(t, conmon, 1000, 4<<20, 0)
	h.discover()
	if got := h.tracked[cid]; got == nil || got.dir != conmon {
		t.Fatalf("the first pass tracked %v, want the only path there was", got)
	}

	// The container's own scope appears without memory.stat, so it cannot open.
	writeFile(t, filepath.Join(own, fileCPUStat), cpuStat(1000))
	writeFile(t, filepath.Join(own, fileMemCurrent), "536870912\n")
	h.log.Reset()
	opens := obs.CgroupOpenErrors.Value()
	const passes = 4
	for range passes {
		h.advance(DefaultDiscoverInterval)
		h.discover()
	}
	if got := h.tracked[cid]; got == nil || got.dir != conmon {
		t.Fatalf("tracked %v, want the container still on the scope it could open", got)
	}
	if strings.Contains(h.log.String(), "re-pointed") {
		t.Errorf("a re-point that never happened was announced:\n%s", h.log.String())
	}
	if got := obs.CgroupOpenErrors.Value() - opens; got != passes {
		t.Errorf("open errors moved by %v in %d passes, want %d: the failure arm's counter is its only signal", got, passes, passes)
	}

	// Once the scope opens, the re-point happens and says so exactly once.
	writeFile(t, filepath.Join(own, fileMemStat), memStat(0))
	h.discover()
	if got := h.tracked[cid]; got == nil || got.dir != own {
		t.Fatalf("tracked %v, want the container's own scope", got)
	}
	out := h.log.String()
	if n := strings.Count(out, "re-pointed"); n != 1 {
		t.Errorf("%d re-point lines, want 1:\n%s", n, out)
	}
	if !strings.Contains(out, "from="+conmon) || !strings.Contains(out, "to="+own) {
		t.Errorf("the re-point line does not name both paths:\n%s", out)
	}
}

// At the END of a container's life its own scope is removed while conmon lingers.
// A re-point only ever goes to a better path, never down to the supervisor.
func TestTrackedContainerIsNotRepointedAtASupervisorScope(t *testing.T) {
	h := newHarness(t)
	cid := hexID(4)
	pod := filepath.Join(h.root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	own := filepath.Join(pod, "crio-"+cid+".scope")
	makeContainer(t, own, 1000, 512<<20, 0)
	makeContainer(t, filepath.Join(pod, "crio-conmon-"+cid+".scope"), 5, 4<<20, 0)
	h.discover()
	if h.tracked[cid].dir != own {
		t.Fatalf("tracked %q, want the container's own scope", h.tracked[cid].dir)
	}

	if err := os.RemoveAll(own); err != nil {
		t.Fatal(err)
	}
	h.discover()
	if got := h.tracked[cid]; got != nil && got.dir != own {
		t.Errorf("re-pointed to %q after the container's own scope went away; the supervisor would be measured as the workload", got.dir)
	}
}

// A GONE container is never re-pointed: it holds only the window markGone
// preserved, an OOM-killed container's last seconds. A re-point would reset that
// window and could charge the too_short counter for it.
func TestAGoneContainerIsNotRepointedAndKeepsItsFinalWindow(t *testing.T) {
	h := newHarness(t)
	cid := hexID(4)
	pod := filepath.Join(h.root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(5)+".slice")
	conmon := filepath.Join(pod, "crio-conmon-"+cid+".scope")
	own := filepath.Join(pod, "crio-"+cid+".scope")

	// Tracked at the only path there was, and measured.
	makeContainer(t, conmon, 0, 4<<20, 0)
	h.discover()
	if got := h.tracked[cid]; got == nil || got.dir != conmon {
		t.Fatalf("the first pass tracked %v, want the supervisor scope", got)
	}
	h.advance(time.Second)
	setUsage(t, conmon, 4_000_000)
	h.advance(time.Second) // 4 cores
	setUsage(t, conmon, 4_100_000)
	h.advance(time.Second) // 0.1 cores — two readings make a distribution

	// It vanishes from a COMPLETE listing: descriptors released, window kept.
	if err := os.RemoveAll(conmon); err != nil {
		t.Fatal(err)
	}
	h.discover()
	c := h.tracked[cid]
	if c == nil || !c.gone {
		t.Fatalf("tracked[%s] = %v, want a gone entry awaiting its final flush", cid, c)
	}

	// The id is listed again under a STRICTLY SHORTER basename before that flush,
	// which is the shape the re-point arm matches on.
	makeContainer(t, own, 9_000_000, 512<<20, 0)
	beforeShort := obs.CgroupWindowsDropped.WithLabelValues("too_short").Value()
	h.discover()

	if c := h.tracked[cid]; c == nil || c.dir != conmon || c.open {
		t.Fatalf("the gone container was re-pointed to %v (open=%v); its descriptors are respent and its final window is reset", c.dir, c.open)
	}

	g := h.exportOnce(t)[cid]
	if g == nil {
		t.Fatal("the gone container's final window was discarded by the re-point; that burst is what this package exists to keep")
	}
	if math.Abs(g[nameCPUMax]-4) > 1e-9 {
		t.Errorf("%s = %v, want the 4 cores measured before it went away", nameCPUMax, g[nameCPUMax])
	}
	if got := obs.CgroupWindowsDropped.WithLabelValues("too_short").Value(); got != beforeShort {
		t.Errorf("windows_dropped{too_short} moved to %v from %v: a container that WAS measured must not be reported as too short-lived to describe", got, beforeShort)
	}

	// Declining the re-point only defers it: once the final flush has retired the
	// gone entry, the next pass must track the id afresh at the path there now, or
	// the live container goes unmeasured for its whole life.
	h.discover()
	if c := h.tracked[cid]; c == nil || c.dir != own || !c.open || c.gone {
		if c == nil {
			t.Fatalf("after the final flush the id is not tracked again; the live container at %s goes unmeasured", own)
		}
		t.Errorf("after the final flush the id is tracked at %q (open=%v gone=%v), want its own scope %q, open and not gone", c.dir, c.open, c.gone, own)
	}
}

// A root that becomes unlistable after startup is a persisting STATE, so its
// complaint is throttled rather than logged on every discovery pass.
func TestAnUnlistableRootWarnsOnceNotEveryPass(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0000 directory")
	}
	h := newHarness(t)
	makeContainer(t, systemdContainerDir(h.root, 1, hexID(1)), 0, 100<<20, 0)
	h.discover()
	if h.Containers() != 1 {
		t.Fatalf("Containers() = %d, want 1 before the mount goes away", h.Containers())
	}

	// The mount is pulled out from under a running sampler.
	if err := os.Chmod(h.root, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(h.root, 0o700) })

	h.log.Reset()
	before := obs.CgroupDiscoveryErrors.WithLabelValues("root").Value()
	// The log throttle reads the wall clock, not h.t, so this asserts "not once per
	// pass" and not the throttle's cadence.
	for range 5 {
		h.t = h.t.Add(DefaultDiscoverInterval)
		h.discover()
	}
	if got := strings.Count(h.log.String(), "cgroup discovery failed"); got != 1 {
		t.Errorf("the unlistable root logged %d lines over five passes, want 1: an unchanging state is throttled through logdedupe, and the counter carries the rate\n%s", got, h.log.String())
	}
	if got := obs.CgroupDiscoveryErrors.WithLabelValues("root").Value(); got != before+5 {
		t.Errorf("discovery_errors{root} = %v, want %v: the throttle is on the LINE, never on the counter", got, before+5)
	}
}

// The two listing complaints hold SEPARATE throttles: an unreadable root (missing
// mount) and an unreadable subtree have different fixes, and neither may silence
// the other. Both ORDERS are driven, because one arm wrongly claiming the other's
// slot shows only when that arm fires first.
func TestRootAndPartialListingWarnIndependently(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0000 directory")
	}
	for _, rootFirst := range []bool{true, false} {
		name := "partial then root"
		if rootFirst {
			name = "root then partial"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			makeContainer(t, systemdContainerDir(h.root, 1, hexID(1)), 0, 100<<20, 0)
			h.discover()
			h.log.Reset()
			t.Cleanup(func() { _ = os.Chmod(h.root, 0o700) })

			// An unreadable root, discovered once, then restored.
			unreadableRoot := func() {
				if err := os.Chmod(h.root, 0o000); err != nil {
					t.Fatal(err)
				}
				h.t = h.t.Add(DefaultDiscoverInterval)
				h.discover()
				if err := os.Chmod(h.root, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			// A directory beside kubepods.slice that cannot be listed, discovered
			// once, then made readable again.
			unreadableSubtree := func() {
				locked := filepath.Join(h.root, "kubelet.slice")
				if err := os.Mkdir(locked, 0o000); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
				h.t = h.t.Add(DefaultDiscoverInterval)
				h.discover()
				if err := os.Chmod(locked, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if rootFirst {
				unreadableRoot()
				unreadableSubtree()
			} else {
				unreadableSubtree()
				unreadableRoot()
			}

			root := strings.Count(h.log.String(), "cgroup discovery failed")
			partial := strings.Count(h.log.String(), "could not list part of the hierarchy")
			if root != 1 || partial != 1 {
				t.Errorf("an unreadable root and an unreadable subtree (%s) logged %d root and %d partial-listing lines, want 1 and 1: "+
					"one complaint's throttle must not silence the other\n%s", name, root, partial, h.log.String())
			}
		})
	}
}

// A directory that cannot be listed is NOT evidence that the containers under it
// are gone: retiring them would discard their window and CPU baseline. Prune on a
// SUCCEEDED listing only.
func TestIncompleteListingRetiresNothingAndIsCounted(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a 0000 directory")
	}
	h := newHarness(t)
	pod := filepath.Join(h.root, "kubepods.slice", "kubepods-burstable.slice",
		"kubepods-burstable-pod"+systemdUID(1)+".slice")
	dir := filepath.Join(pod, "cri-containerd-"+hexID(1)+".scope")
	makeContainer(t, dir, 0, 100<<20, 0)
	h.discover()
	if h.Containers() != 1 {
		t.Fatalf("Containers() = %d, want 1", h.Containers())
	}
	h.advance(time.Second)
	setUsage(t, dir, 1_000_000)
	h.advance(time.Second)
	setUsage(t, dir, 2_000_000)
	h.advance(time.Second)

	// The pod slice becomes unlistable. The container is still there.
	if err := os.Chmod(pod, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(pod, 0o755) })

	// Counted as `subtree`, not `root`: the two have different remedies.
	beforeSub := obs.CgroupDiscoveryErrors.WithLabelValues("subtree").Value()
	beforeRoot := obs.CgroupDiscoveryErrors.WithLabelValues("root").Value()
	h.discover()
	if got := obs.CgroupDiscoveryErrors.WithLabelValues("subtree").Value(); got <= beforeSub {
		t.Errorf("a partially failed listing moved no discovery-error counter (%v -> %v)", beforeSub, got)
	}
	if got := obs.CgroupDiscoveryErrors.WithLabelValues("root").Value(); got != beforeRoot {
		t.Errorf("an unreadable pod slice was counted as an unreadable ROOT (%v -> %v); the root counter is what says the mount is missing and NOTHING is being exported", beforeRoot, got)
	}
	if got := h.Containers(); got != 1 {
		t.Fatalf("Containers() = %d after an unreadable directory; a listing that failed is not proof a container went away, and retiring it throws away its window and its CPU baseline", got)
	}
	if g := h.exportOnce(t)[hexID(1)]; g == nil || math.Abs(g[nameCPUMax]-1) > 1e-9 {
		t.Errorf("the window did not survive the failed listing: %v", g)
	}
}

func TestIsKubepodsSlice(t *testing.T) {
	for _, name := range []string{"kubepods", "kubepods.slice", "kubelet-kubepods.slice", "foo-kubepods.slice"} {
		if !isKubepodsSlice(name) {
			t.Errorf("%q should be a kubepods root", name)
		}
	}
	for _, name := range []string{"kubepods-burstable.slice", "system.slice", "kubelet.slice", "kubepodsx", "podkubepods-x"} {
		if isKubepodsSlice(name) {
			t.Errorf("%q should NOT be a kubepods root", name)
		}
	}
}
