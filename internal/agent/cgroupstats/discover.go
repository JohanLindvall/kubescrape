// SPDX-License-Identifier: MIT

package cgroupstats

// Finding the container cgroups without assuming a layout, since it differs by
// node:
//
//	kind (systemd driver, --cgroup-root=/kubelet.slice):
//	  <root>/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-besteffort.slice/
//	         kubelet-kubepods-besteffort-pod<uid_with_underscores>.slice/
//	         cri-containerd-<64hex>.scope
//	stock systemd driver:
//	  <root>/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod<uid_>.slice/
//	         cri-containerd-<64hex>.scope
//	cgroupfs driver:
//	  <root>/kubepods/burstable/pod<uid>/<64hex>
//
// Guaranteed pods have no QoS segment. pkg/cgroupid parses the segments; this file
// only decides which directories to hand it.

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/cgroupid"
)

const (
	// maxRootSearchDepth is how deep below the cgroup root the kubepods slice is
	// looked for. kind needs 1, a stock node 0.
	maxRootSearchDepth = 2
	// maxPodDepth is how deep below a kubepods root a container scope can sit:
	// QoS slice → pod slice → container scope.
	maxPodDepth = 3
	// maxScanDirs bounds one discovery pass against a pathological hierarchy.
	// Hitting it is counted and makes the listing incomplete.
	maxScanDirs = 8192
)

// cgroupRef is one discovered container cgroup.
type cgroupRef struct {
	id      string // 64-hex runtime container id
	podUID  string
	dir     string
	baseLen int // len(filepath.Base(dir)); see improvedBy
}

// improvedBy reports whether d names the same container at a BETTER path than r: a
// strictly shorter basename. CRI-O parks the supervisor's crio-conmon-<id>.scope
// beside the container's own crio-<id>.scope, under the same id.
func (r *cgroupRef) improvedBy(d cgroupRef) bool { return d.baseLen < r.baseLen }

// discover re-reads the container set, reconciles it and resolves what is new.
// reconcile holds the mutex the sweep uses; resolution can block and must not.
func (s *Sampler) discover(ctx context.Context, now time.Time) {
	found, complete, ok := s.walk()
	if !ok {
		return
	}
	s.reconcile(found, complete)
	s.resolvePending(ctx, now)
	s.warnIfExportingNothing()
}

func (s *Sampler) discoverLoop(ctx context.Context) {
	t := time.NewTicker(s.discoverEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.discover(ctx, s.now())
		}
	}
}

// walk lists the container cgroups under the root and reports whether the listing
// was COMPLETE. An incomplete one must not retire anything: an unreadable directory
// looks just like containers that went away.
func (s *Sampler) walk() (found []cgroupRef, complete, ok bool) {
	found, complete, err := discoverContainers(s.root)
	if err != nil {
		// The root itself is unreadable: a missing mount and a silent pipeline, so
		// it is counted apart from a partial listing.
		s.c.listErrRoot.Inc()
		if s.rootWarn.Allow(readWarnEvery) {
			s.log.Warn("cgroup discovery failed (throttled)", "root", s.root, "error", err)
		}
		return nil, false, false
	}
	if !complete {
		s.c.listErrSubtree.Inc()
		if s.listWarn.Allow(readWarnEvery) {
			s.log.Warn("cgroup discovery could not list part of the hierarchy (throttled); nothing is retired this pass, since an unreadable directory is indistinguishable from a container that went away",
				"root", s.root)
		}
	}
	return found, complete, true
}

func (s *Sampler) reconcile(found []cgroupRef, complete bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	clear(s.seen)
	for _, d := range found {
		s.seen[d.id] = struct{}{}
		if c, ok := s.tracked[d.id]; ok {
			// Never re-point a GONE container: that would reset the final window it
			// is kept for, and count it as too_short.
			if !c.gone && c.improvedBy(d) {
				s.repointLocked(c, d)
			}
			continue
		}
		if p, ok := s.pending[d.id]; ok {
			if p.improvedBy(d) {
				p.dir, p.baseLen = d.dir, d.baseLen
			}
			continue
		}
		// Only the memory cap is checked here. The descriptor cap belongs in
		// track, where descriptors are spent; here the permanently pending
		// sandboxes would crowd out real containers.
		if len(s.pending) >= s.maxPending {
			s.c.cappedPending.Inc()
			if !s.capped {
				s.capped = true
				s.log.Warn("cgroup sampler is at its unresolved-cgroup cap; further cgroups are not even offered to the resolver",
					"cap", s.maxPending, "root", s.root)
			}
			continue
		}
		s.pending[d.id] = &pendingContainer{cgroupRef: d}
	}

	if complete {
		for _, c := range s.tracked {
			if _, ok := s.seen[c.id]; ok {
				continue
			}
			// Release the descriptors now, but keep the container until the next
			// export carries its last window, which may hold the burst that got it
			// OOM-killed. Its identity still resolves then: the metadata service
			// keeps deleted pods for its -cache-ttl.
			c.markGone()
		}
		for id, p := range s.pending {
			if _, ok := s.seen[id]; !ok {
				delete(s.pending, p.id)
			}
		}
	}
	if len(s.pending) < s.maxPending {
		s.capped = false
	}
	s.publishCountsLocked()
}

// repointLocked moves a tracked container to a better cgroup path: CRI-O's conmon
// scope can appear first, and its numbers are the supervisor's.
//
// Only ever to a better one. Late in life the container's own scope goes first, and
// following the listing back to conmon would report the supervisor again.
//
// The window and the CPU baseline are discarded because they measured a different
// cgroup. Log only after the open succeeded, since a failure is retried every pass.
func (s *Sampler) repointLocked(c *container, d cgroupRef) {
	fds, err := openCgroupFDs(d.dir)
	if err != nil {
		obs.CgroupOpenErrors.Inc()
		return // the next pass retries
	}
	from := c.dir
	c.release()
	c.fds, c.open = fds, true
	c.dir, c.baseLen = d.dir, d.baseLen
	c.cpu.reset()
	c.mem.reset()
	c.heldCPU, c.heldMem = held{}, held{}
	c.havePrev = false
	s.log.Info("cgroup sampler re-pointed a container at a better cgroup path (a supervisor scope carrying the same container id was seen first)",
		"id", c.id, "from", from, "to", d.dir)
}

// resolvePending looks up every cgroup without an identity and starts sampling
// those that get one. Only the verdict is used here; the resource is rebuilt at
// every export. An unresolved container is not sampled at all, which also keeps out
// the sandboxes.
//
// The pass is budgeted (resolveBudget), so that a slow metadata service does not
// delay the next listing. What does not fit rolls to the next pass.
func (s *Sampler) resolvePending(ctx context.Context, now time.Time) {
	s.mu.Lock()
	s.todo = s.todo[:0]
	for _, p := range s.pending {
		if !s.dueLocked(p, now) {
			continue
		}
		s.todo = append(s.todo, pendingSnap{id: p.id, podUID: p.podUID, lastTry: p.lastTry})
	}
	s.mu.Unlock()

	// LEAST RECENTLY TRIED first. When the budget cuts the pass short, map order
	// would starve some containers at random; this rotates, and puts a never-tried
	// entry first.
	slices.SortFunc(s.todo, func(a, b pendingSnap) int {
		if c := a.lastTry.Compare(b.lastTry); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	})

	deadline := now.Add(s.resolveBudget)
	for i := range s.todo {
		t := s.todo[i]
		// Always attempt the first, or a pass might never make progress.
		if i > 0 && !s.now().Before(deadline) {
			break
		}
		res := pcommon.NewResource()
		rctx, cancel := context.WithTimeout(ctx, resolveTimeout)
		ok, answered := s.resolver.FillContainerResource(rctx, res, t.id, t.podUID)
		cancel()
		if ok {
			s.track(t.id, now)
		} else {
			s.resolveFailed(t.id, now, answered)
		}
	}
}

// dueLocked reports whether a pending cgroup should be offered to the resolver on
// this pass. resolveFailed and track set the clock. Caller holds mu.
func (s *Sampler) dueLocked(p *pendingContainer, now time.Time) bool {
	return !p.gaveUp || !now.Before(p.nextTry)
}

// track promotes a resolved cgroup into the sampled set. A container refused by the
// descriptor cap stays pending and is retried.
func (s *Sampler) track(id string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pending[id]
	if !ok {
		return // it went away while the lookup was in flight
	}
	// Stamp it even if refused below: a zero lastTry sorts to the front of every
	// truncated pass and starves the entries behind it.
	p.lastTry = now
	if live, _ := s.countsLocked(); live >= s.maxTracked {
		s.c.cappedTracked.Inc()
		if !s.cappedFDs {
			s.cappedFDs = true
			s.log.Warn("cgroup sampler is at its container cap; further containers are resolved but not sampled",
				"cap", s.maxTracked, "root", s.root)
		}
		// Re-arm a given-up entry, or its past nextTry makes it due every pass.
		// reconsiderEvery, because the refusal says nothing about this cgroup.
		if p.gaveUp {
			p.nextTry = now.Add(reconsiderEvery)
		}
		return
	}
	s.cappedFDs = false
	// Opened under the mutex so that the state this was decided from still holds.
	fds, err := openCgroupFDs(p.dir)
	if err != nil {
		// The container went away, or its controllers are not enabled. It stays
		// pending; the error is kept for warnIfExportingNothing.
		obs.CgroupOpenErrors.Inc()
		p.unreadable = true
		s.lastOpenErr = err
		// Re-arm a given-up entry, as above.
		if p.gaveUp {
			p.nextTry = now.Add(abandonRetryEvery)
		}
		return
	}
	delete(s.pending, id)
	s.tracked[id] = &container{cgroupRef: p.cgroupRef, fds: fds, open: true}
	s.publishCountsLocked()
}

// resolveFailed records one unsuccessful resolution and, past the grace period,
// gives up on the cgroup: the entry stays, retried far less often.
//
// Only a definitive miss (answered) counts toward that. A miss the service could
// not answer abandons nothing, and puts an already abandoned entry back on
// reconsiderEvery so that the node recovers soon after the service does.
func (s *Sampler) resolveFailed(id string, now time.Time, answered bool) {
	if answered {
		s.c.unresolvedPending.Inc()
	} else {
		s.c.unresolvedUnreachable.Inc()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.pending[id]
	if !ok {
		return
	}
	p.lastTry = now
	p.unreadable = false
	if !answered {
		// firstFail is kept: an outage in a run of 404s buys no new grace period.
		if p.gaveUp {
			p.nextTry = now.Add(reconsiderEvery)
		}
		return
	}
	if p.firstFail.IsZero() {
		// See maxUnresolvedAge for why the clock starts here.
		p.firstFail = now
	}
	if !p.gaveUp && now.Sub(p.firstFail) >= maxUnresolvedAge {
		p.gaveUp = true
		s.c.unresolvedAbandoned.Inc()
		s.log.Debug("cgroup sampler gave up resolving a container cgroup; it is not exported (one per pod is expected — the sandbox/pause cgroup appears in no pod's containerStatuses)",
			"dir", p.dir, "uid", p.podUID, "backoff", abandonRetryEvery)
	}
	if p.gaveUp {
		p.nextTry = now.Add(abandonRetryEvery)
	}
}

// discoverContainers walks root and returns every container cgroup under it, plus
// whether the listing was complete (see Sampler.walk).
func discoverContainers(root string) ([]cgroupRef, bool, error) {
	sc := &scan{root: root, budget: maxScanDirs, byID: map[string]int{}, complete: true,
		buf: make([]byte, dirBufBytes)}
	roots, err := sc.kubepodsRoots()
	if err != nil {
		return nil, false, err
	}
	for _, kp := range roots {
		sc.walkPods(kp, 0)
	}
	if sc.budget <= 0 {
		obs.CgroupScanTruncated.Inc()
		sc.complete = false
	}
	return sc.out, sc.complete, nil
}

// scan is one discovery pass.
type scan struct {
	root   string
	budget int
	out    []cgroupRef
	// byID keeps a helper scope carrying the container's id (CRI-O's conmon) from
	// becoming a second entry, which would export two resources with one identity.
	byID     map[string]int
	complete bool
	// buf is the getdents64 scratch shared by every directory of the pass.
	buf []byte
}

func (sc *scan) walkPods(dir string, depth int) {
	if depth > maxPodDepth || sc.budget <= 0 {
		return
	}
	names, err := subdirs(dir, sc.buf)
	if err != nil {
		sc.complete = false
		return
	}
	sc.budget--
	for _, name := range names {
		p := filepath.Join(dir, name)
		rel, err := filepath.Rel(sc.root, p)
		if err != nil {
			continue
		}
		// Relative to the cgroup root: cgroupid.Parse must not see the mount
		// point's own segments.
		podUID, cid, isContainer := cgroupid.Parse(rel)
		if isContainer {
			ref := cgroupRef{id: cid, podUID: podUID, dir: p, baseLen: len(name)}
			if j, ok := sc.byID[cid]; ok {
				if sc.out[j].improvedBy(ref) {
					sc.out[j] = ref
				}
				continue
			}
			sc.byID[cid] = len(sc.out)
			sc.out = append(sc.out, ref)
			continue
		}
		sc.walkPods(p, depth+1)
	}
}

// kubepodsRoots finds the directories the kubelet parents its pod cgroups under.
//
// The cgroup root's children are all visited, because a custom --cgroup-root can
// have any name. Below that only kubelet-looking names are descended into, or every
// systemd unit would be read on every pass.
func (sc *scan) kubepodsRoots() ([]string, error) {
	if isKubepodsSlice(filepath.Base(sc.root)) {
		return []string{sc.root}, nil
	}
	if sc.budget <= 0 {
		return nil, nil
	}
	// Only the root's own listing is an error: it is what an unmounted or
	// unreadable -cgroup-stats-root looks like.
	top, err := subdirs(sc.root, sc.buf)
	if err != nil {
		return nil, err
	}
	sc.budget--

	// Below the root a failed listing only makes the pass incomplete.
	var out []string
	var descend func(dir string, depth int)
	visit := func(dir string, depth int, names []string) {
		for _, name := range names {
			p := filepath.Join(dir, name)
			if isKubepodsSlice(name) {
				out = append(out, p)
				continue
			}
			if depth == 0 || strings.Contains(name, "kube") {
				descend(p, depth+1)
			}
		}
	}
	descend = func(dir string, depth int) {
		if depth > maxRootSearchDepth || sc.budget <= 0 {
			return
		}
		names, err := subdirs(dir, sc.buf)
		if err != nil {
			sc.complete = false
			return
		}
		sc.budget--
		visit(dir, depth, names)
	}
	visit(sc.root, 0, top)
	return out, nil
}

// isKubepodsSlice reports whether a cgroup directory name is the kubelet's pod root.
// A systemd slice is named for its whole ancestry with dashes, so only the last
// component must be "kubepods".
func isKubepodsSlice(name string) bool {
	name = strings.TrimSuffix(name, ".slice")
	return name == "kubepods" || strings.HasSuffix(name, "-kubepods")
}
