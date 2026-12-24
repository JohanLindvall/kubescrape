// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// A fabricated cgroup v2 tree in t.TempDir(). Everything this package reads is a
// plain file, and checkCgroup2 decides on cgroup.controllers unless statfs reports
// cgroup v1.

// hexID builds a valid 64-hex runtime container id from a seed. It must be DISTINCT
// per seed: the sampler keys its tracked set by container id.
func hexID(seed int) string {
	b := make([]byte, 0, 64)
	b = fmt.Appendf(b, "%08x", uint32(seed))
	for len(b) < 64 {
		b = append(b, "0123456789abcdef"[(seed+len(b))%16])
	}
	return string(b)
}

// podUID is a canonical 8-4-4-4-12 uid derived from a seed.
func podUID(seed int) string {
	h := hexID(seed)
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[:8], h[8:12], h[12:16], h[16:20], h[20:32])
}

// systemdUID is the same uid as a systemd slice spells it.
func systemdUID(seed int) string {
	u := []byte(podUID(seed))
	for i, c := range u {
		if c == '-' {
			u[i] = '_'
		}
	}
	return string(u)
}

// The tree helpers take testing.TB so benchmarks can use them.

// newRoot creates an empty cgroup v2 root that checkCgroup2 accepts.
func newRoot(tb testing.TB) string {
	tb.Helper()
	root := tb.TempDir()
	writeFile(tb, filepath.Join(root, controllersFile), "cpu memory pids\n")
	return root
}

func writeFile(tb testing.TB, path, content string) {
	tb.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		tb.Fatal(err)
	}
}

// cpuStat renders a realistic cpu.stat, with a current kernel's field list.
func cpuStat(usageUsec uint64) string {
	return fmt.Sprintf("usage_usec %d\nuser_usec %d\nsystem_usec %d\nnr_periods 0\nnr_throttled 0\nthrottled_usec 0\nnr_bursts 0\nburst_usec 0\n",
		usageUsec, usageUsec*3/4, usageUsec/4)
}

// memStat renders a memory.stat with inactive_file where the kernel puts it, after
// twenty-odd other fields, so the scan cannot pass as a first-line special case.
func memStat(inactiveFile uint64) string {
	s := ""
	for _, k := range []string{
		"anon", "file", "kernel", "kernel_stack", "pagetables", "sec_pagetables",
		"percpu", "sock", "vmalloc", "shmem", "zswap", "zswapped", "file_mapped",
		"file_dirty", "file_writeback", "swapcached", "anon_thp", "file_thp",
		"shmem_thp", "inactive_anon", "active_anon",
	} {
		s += k + " 4096\n"
	}
	s += fmt.Sprintf("inactive_file %d\n", inactiveFile)
	for _, k := range []string{"active_file", "unevictable", "slab_reclaimable", "slab_unreclaimable", "slab"} {
		s += k + " 8192\n"
	}
	return s
}

// fmtUint renders a single-value cgroup file (memory.current).
func fmtUint(v uint64) string { return strconv.FormatUint(v, 10) + "\n" }

// makeContainer writes the three sampled files into a container cgroup dir.
func makeContainer(tb testing.TB, dir string, usageUsec, memCurrent, inactiveFile uint64) {
	tb.Helper()
	writeFile(tb, filepath.Join(dir, fileCPUStat), cpuStat(usageUsec))
	writeFile(tb, filepath.Join(dir, fileMemCurrent), fmtUint(memCurrent))
	writeFile(tb, filepath.Join(dir, fileMemStat), memStat(inactiveFile))
}

// closeAll releases every descriptor and forgets every container, as the tests'
// teardown; production uses Run's stop.
func (s *Sampler) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, c := range s.tracked {
		c.release()
		delete(s.tracked, id)
	}
	clear(s.pending)
	s.publishCountsLocked()
}

// kindContainerDir is a kind node's path: the whole tree nested under
// kubelet.slice, each systemd slice named for its full ancestry.
func kindContainerDir(root string, pod int, cid string) string {
	u := systemdUID(pod)
	return filepath.Join(root,
		"kubelet.slice",
		"kubelet-kubepods.slice",
		"kubelet-kubepods-besteffort.slice",
		"kubelet-kubepods-besteffort-pod"+u+".slice",
		"cri-containerd-"+cid+".scope")
}

// systemdContainerDir is a stock systemd-driver node (burstable QoS).
func systemdContainerDir(root string, pod int, cid string) string {
	u := systemdUID(pod)
	return filepath.Join(root,
		"kubepods.slice",
		"kubepods-burstable.slice",
		"kubepods-burstable-pod"+u+".slice",
		"cri-containerd-"+cid+".scope")
}

// guaranteedContainerDir has NO QoS segment, as the Guaranteed class looks on a
// systemd-driver node.
func guaranteedContainerDir(root string, pod int, cid string) string {
	u := systemdUID(pod)
	return filepath.Join(root,
		"kubepods.slice",
		"kubepods-pod"+u+".slice",
		"cri-containerd-"+cid+".scope")
}

// cgroupfsContainerDir is the cgroupfs driver's layout: bare names, no slices.
func cgroupfsContainerDir(root string, pod int, cid string) string {
	return filepath.Join(root, "kubepods", "besteffort", "pod"+podUID(pod), cid)
}

// fakeResolver records what it was asked about and writes a recognisable resource.
// The real one is *promscrape.Scraper.
//
// refuse means "the metadata service does not know this container id", a DEFINITIVE
// 404. down means the service could not be reached, which says nothing about any
// container and is retried differently. It is mutex-guarded because Run resolves on
// its discovery goroutine while the test reads the calls.
type fakeResolver struct {
	mu     sync.Mutex
	calls  []resolveCall
	refuse map[string]bool
	// down makes every lookup fail as UNANSWERED, whatever refuse says.
	down bool
	// delay is charged per call, for the resolution-budget test.
	delay time.Duration
	// extra is stamped on every resolved resource, standing for live metadata that
	// can CHANGE under a running container, such as an edited label.
	extra map[string]string
}

type resolveCall struct{ containerID, podUID string }

func (f *fakeResolver) FillContainerResource(ctx context.Context, res pcommon.Resource, containerID, podUID string) (bool, bool) {
	f.mu.Lock()
	f.calls = append(f.calls, resolveCall{containerID, podUID})
	refused := f.refuse[containerID]
	down := f.down
	delay := f.delay
	extra := make(map[string]string, len(f.extra))
	maps.Copy(extra, f.extra)
	f.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			// As the real resolver: a lookup must give up when the context does,
			// or the export rebuild's pass deadline bounds nothing. A lookup cut
			// short answered nothing, hence the second false.
			return false, false
		}
	}
	if down {
		// Unreachable: no verdict about this container at all.
		return false, false
	}
	if refused {
		// The real resolver still writes what the cgroup path told it; the
		// sampler must decline on the VERDICT, not on the resource being empty.
		res.Attributes().PutStr("container.id", containerID)
		return false, true
	}
	if containerID != "" {
		res.Attributes().PutStr("container.id", containerID)
	}
	if podUID != "" {
		res.Attributes().PutStr("k8s.pod.uid", podUID)
	}
	// Without a service.name the OTLP-to-Prometheus translation gives the series
	// no `job`.
	res.Attributes().PutStr("service.name", "workload")
	for k, v := range extra {
		res.Attributes().PutStr(k, v)
	}
	return true, true
}

// setDown makes the metadata service unreachable, which must never abandon a
// container.
func (f *fakeResolver) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

// set installs an attribute every later resolution will carry, as when somebody
// edits the pod's labels.
func (f *fakeResolver) set(key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.extra == nil {
		f.extra = map[string]string{}
	}
	f.extra[key] = value
}

// asked reports the lookups the resolver received.
func (f *fakeResolver) asked() []resolveCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]resolveCall(nil), f.calls...)
}

func (f *fakeResolver) reject(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuse == nil {
		f.refuse = map[string]bool{}
	}
	for _, id := range ids {
		f.refuse[id] = true
	}
}

func (f *fakeResolver) accept(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		delete(f.refuse, id)
	}
}
