// SPDX-License-Identifier: MIT

// Package cgroupstats samples container cgroups at about 1s and exports, per
// scrape window, the DISTRIBUTION (stddev, max, min, mean, sample count) of the
// CPU rate and of the memory working set. A burst that averages away inside one
// scrape interval survives in _max.
//
// The statistics are computed here, unlike in internal/metrics, which leaves such
// aggregation to recording rules: a recording rule can only re-aggregate samples
// that reached the backend, and these never leave the node.
//
// A container's resource is rebuilt on every export through the code that builds
// cadvisor's (Resolver), because the gauges are meant to be joined to the cadvisor
// series; a cached resource would diverge on the first label edit. A container
// the metadata service cannot place is not exported at all, since a series
// without service.name has no Prometheus job and would change identity later.
// That also keeps out every pod's sandbox cgroup.
//
// The metric names are Prometheus-style, not OTel-dotted, to sit beside
// cadvisor's (names.go).
//
// At 200 containers this costs about 0.5% of one core and 5-7 MiB of RSS, nearly
// all of the CPU spent by the kernel rendering memory.stat. Do not read
// memory.stat on a slower cadence than memory.current: working set is their
// difference, so a stale inactive_file biases exactly the peaks wanted here.
package cgroupstats

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
)

const scopeName = "github.com/JohanLindvall/kubescrape/agent/cgroupstats"

// DefaultRoot is where a node's unified cgroup v2 hierarchy is mounted. The
// layout beneath it varies by driver and distribution, so it is discovered
// (discover.go).
const DefaultRoot = "/sys/fs/cgroup"

// DefaultInterval is the sampling period.
const DefaultInterval = time.Second

// MinInterval is the floor on the sampling period: a sweep costs three reads per
// container. An operator's lower value is refused (checkFlagValues), a
// programmatic one clamped (New).
const MinInterval = 100 * time.Millisecond

// DefaultDiscoverInterval is how often the container set is re-read, and the
// retry cadence for a container whose identity has not resolved yet.
//
// Discovery is the only way into the sampled set, so this is also a blind spot
// that cannot be counted: a container that starts and exits between two passes
// leaves no trace. For a lifetime L up to this interval D and a sampling period
// I, the share of containers described is (L-2I)/D and the share never seen is
// (D-L)/D; at the defaults every container living 17s or more is described. The
// remaining 2I/D is counted as obs.CgroupWindowsDropped{reason="too_short"}, so
// that counter understates the loss.
const DefaultDiscoverInterval = 15 * time.Second

// MinDiscoverInterval is the floor on the discovery interval. Every pass looks up
// each unresolved cgroup, and on a fresh node that includes every pod's sandbox
// for maxUnresolvedAge. Refused or clamped as for MinInterval.
const MinDiscoverInterval = time.Second

// maxUnresolvedAge is how long a cgroup the metadata service DEFINITIVELY does not
// know (a 404) is retried at the discovery cadence before being given up on. It
// exceeds the resolver's one-minute negative cache, within which retries prove
// nothing, so an id reaching the API server late is still picked up.
//
// It is measured from the first answered failure. Not from discovery: a budgeted
// pass may first ask minutes later. Not from any failure: an outage would abandon
// every real container on the node. An outage in the middle does not reset it.
const maxUnresolvedAge = 3 * time.Minute

// abandonRetryEvery is the retry cadence for a cgroup that has been given up on.
// Every pod has one permanently, its sandbox.
const abandonRetryEvery = 10 * time.Minute

// reconsiderEvery is the retry cadence an ABANDONED cgroup falls back to when the
// metadata service cannot answer: such a failure says nothing about the container,
// so the give-up may be unjustified. A minute is the depth of the resolver's
// negative cache, inside which a retry learns nothing.
//
// Do not trigger it on successful lookups elsewhere: on a healthy node those are
// constant, so every sandbox would be looked up every minute.
const reconsiderEvery = time.Minute

// resolveTimeout bounds ONE identity lookup.
const resolveTimeout = 5 * time.Second

// resolveBudget bounds a discovery pass's lookups; the first is always attempted
// so that progress cannot stall. What does not fit rolls to the next pass.
const resolveBudget = 2 * time.Second

// exportResolveBudget bounds the identity rebuild of a whole export
// (resolveExport). The windows have already been reset when it runs, so a rebuild
// outlasting the export cadence would silently stretch the next window. Dropping
// windows, counted in obs.CgroupWindowsDropped, is preferred.
const exportResolveBudget = 5 * time.Second

// maxContainers bounds the tracked set by the FILE DESCRIPTORS it holds, three
// per container. Only entries holding descriptors count against it
// (countsLocked): neither pending cgroups, which include every pod's sandbox, nor
// gone containers may crowd out a live one. Refusals are counted in
// obs.CgroupContainersCapped{cap=tracked}.
const maxContainers = 512

// maxPending bounds the MEMORY of the not-yet-attributed set. It must well exceed
// a full node's cgroup count, because a metadata outage puts every container here
// beside the sandboxes. It exists for a mis-pointed -cgroup-stats-root, where
// nothing else bounds the entries (maxScanDirs bounds directories descended into).
const maxPending = 4096

// maxHeldWindows bounds the sparse-window hold (see finish), which bridges a
// sampling gap such as a container discovered part-way through a window.
// Unbounded, a container still listed but no longer readable would republish its
// last measurement as fresh data forever.
const maxHeldWindows = 2

// maxDeadWindows is how many consecutive windows a tracked container may have
// every read fail before it is retired: descriptors released, entry dropped.
// Without it a container whose own scope is gone while a supervisor scope keeps
// it listed (CRI-O's conmon; repointLocked refuses to follow it) would hold three
// descriptors and fail three reads per sample forever.
//
// One past maxHeldWindows, so that retirement never cuts a held export short and
// the hold's expiry is still counted. A window with no read attempted does not
// count, and one successful read clears the streak.
const maxDeadWindows = maxHeldWindows + 1

// emptyWarnEvery throttles the "exports nothing" complaints, which describe a
// persisting state.
const emptyWarnEvery = 10 * time.Minute

// readWarnEvery throttles the "this cgroup file cannot be read" complaint.
const readWarnEvery = time.Minute

// Exporter sends one OTLP metrics payload.
type Exporter interface {
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// Resolver turns a cgroup-derived container identity into the OTLP resource the
// metrics are exported under. Implementations must use the code that builds the
// cadvisor resource (*promscrape.Resolver does): the series join only while the
// two are identical.
type Resolver interface {
	// FillContainerResource writes the resource attributes of the container with
	// this runtime id, whose pod slice carried this uid.
	//
	// ok reports whether the metadata service placed it; false means "do not
	// export", because the ids alone give no service.name.
	//
	// answered matters only when ok is false. true means the service replied that
	// it does not know the id, as it always will for a sandbox, and counts toward
	// giving up. false means it could not answer, which never does. An
	// implementation that cannot tell must report false, or an outage abandons
	// real containers.
	FillContainerResource(ctx context.Context, res pcommon.Resource, containerID, podUID string) (ok, answered bool)
}

// Config configures the sampler.
type Config struct {
	// Root is the cgroup v2 mount point (empty = DefaultRoot). Whether it was set
	// decides whether an unusable hierarchy is the operator's error or the node's
	// property; see ErrUnsupportedNode and v1Error.
	Root string
	// Interval is the sampling period (0 or negative = DefaultInterval, below
	// MinInterval = MinInterval).
	Interval time.Duration
	// DiscoverInterval is how often the container set is re-read (0 or negative =
	// DefaultDiscoverInterval, below MinDiscoverInterval = MinDiscoverInterval).
	DiscoverInterval time.Duration
	// Resolver builds each container's resource. Required.
	Resolver Resolver
	Logger   *slog.Logger

	// now is the injectable clock; nil = time.Now.
	now func() time.Time
	// check is the injectable cgroup-version probe; nil = checkCgroup2.
	check func(root string) error
}

// Sampler reads container cgroups on its own ticker and exports the distribution
// of each window.
//
// Run uses three goroutines: the sampler, the discoverer and the exporter.
// Nothing that can block on the metadata service or the collector may share the
// sampler's: after a stall the ticker fires twice in quick succession, and a CPU
// rate over milliseconds is accounting noise indistinguishable from a real burst.
// minElapsed is the backstop for other stalls.
//
// One mutex guards the tracked set. No export and no metadata lookup is made while
// holding it.
type Sampler struct {
	root     string
	interval time.Duration
	// minElapsed is the shortest interval a CPU rate may be derived over
	// (sampleOne).
	minElapsed    time.Duration
	discoverEvery time.Duration
	resolver      Resolver
	log           *slog.Logger
	now           func() time.Time
	// c is the obs label bindings (see counters).
	c *counters
	// resolveBudget, exportBudget, maxTracked and maxPending are the constants of
	// those names (exportResolveBudget, maxContainers), as fields so that a test
	// can shrink them.
	resolveBudget time.Duration
	exportBudget  time.Duration
	maxTracked    int
	maxPending    int

	// exportSem holds at most one token and serialises export(). FinalExport can
	// overlap Run's export loop, because the agent's shutdown joins its producers
	// under a bounded budget and proceeds when it expires; the two would race on
	// snap and interleave window resets.
	//
	// A channel because the wait must be bounded by the caller's context: the
	// disk buffer's drain needs the rest of the shutdown budget.
	exportSem chan struct{}

	mu      sync.Mutex
	tracked map[string]*container // resolved and sampled, by 64-hex runtime id
	// pending is what has been discovered but not resolved. Every pod contributes
	// one permanently, its sandbox cgroup.
	pending map[string]*pendingContainer
	// buf is the read scratch for every per-sample pread, guarded by mu.
	buf []byte
	// seen is discovery's reused id set (one pass's listing).
	seen map[string]struct{}
	// capped latches "pending is at maxPending", cappedFDs "tracked is at
	// maxContainers", so that each is warned about once and neither silences the
	// other.
	capped    bool
	cappedFDs bool
	// lastOpenErr is the most recent failure to open a resolved container's files,
	// for the nothing-is-sampled warning. Guarded by mu.
	lastOpenErr error

	// snap is export()'s reusable snapshot buffer, guarded by exportSem, not mu:
	// the payload is built from it with mu free.
	snap []windowPair
	// todo is the discovery goroutine's reusable work list; no other goroutine may
	// use it.
	todo []pendingSnap

	// Counts published to the obs gauges. Atomic, because the gauge funcs run on
	// the self-metrics export goroutine, which must not wait behind a sweep's mu.
	nSampled  atomic.Int64
	nPending  atomic.Int64
	nDiscover atomic.Int64

	// The ways to export nothing have different causes and fixes, so each has its
	// own throttle: one must not silence another.
	emptyWarn      logdedupe.Throttle
	unresolvedWarn logdedupe.Throttle
	unreadableWarn logdedupe.Throttle
	// readWarn names one offending path per interval; the counters are per file
	// kind and cannot say where.
	readWarn logdedupe.Throttle
	listWarn logdedupe.Throttle
	// rootWarn is apart from listWarn: an unreadable root is a missing mount, an
	// unreadable subtree one directory in a working hierarchy.
	rootWarn logdedupe.Throttle
	// retireWarn is apart from readWarn, whose failures precede every retirement
	// and would suppress it.
	retireWarn logdedupe.Throttle
}

// container is one tracked container cgroup.
type container struct {
	cgroupRef // where it lives; dir can move to a better path (repointLocked)

	fds cgroupFDs
	// open says fds are valid. Never read them once it is false: a closed descriptor's
	// number may already belong to another file in this process.
	open bool
	// gone marks a cgroup that vanished. Its descriptors are released; it stays
	// until the next export carries its last, partial window.
	gone bool

	// prevUsec is the last cpu.stat usage_usec, read at prevAt. A rate needs two
	// readings, so the first one, also after a counter reset, yields none.
	prevUsec uint64
	prevAt   time.Time
	havePrev bool

	cpu window // CPU rate over the window, in cores
	mem window // memory working set over the window, in bytes

	// The last DISTRIBUTION exported for each signal, re-emitted when a window is
	// too sparse to describe one (see finish).
	heldCPU held
	heldMem held

	// Read liveness for the window in progress: tried says a sweep reached this
	// container, readOK that at least one of its files answered.
	tried  bool
	readOK bool
	// deadWindows is the run of windows tried without a successful read; see
	// maxDeadWindows.
	deadWindows int
	// described records that some window of this container was exported; see
	// finalWindowLocked's too_short verdict.
	described bool
	// atShutdown says gone was set because this process is stopping, not because
	// the cgroup left the hierarchy, so it is no evidence of a short-lived
	// container (finalWindowLocked).
	atShutdown bool
}

func (c *container) release() {
	if c.open {
		c.fds.close()
		c.open = false
	}
}

// markGone releases the descriptors and marks the container for one final flush.
// Idempotent.
func (c *container) markGone() {
	c.release()
	c.gone = true
}

// endWindow folds the window's read outcome into the dead-window streak and
// reports whether the container is to be retired (maxDeadWindows). Caller holds
// mu.
func (c *container) endWindow() bool {
	switch {
	case c.readOK:
		c.deadWindows = 0
	case c.tried:
		c.deadWindows++
	}
	// A window nobody sampled says nothing and leaves the streak unchanged.
	c.tried, c.readOK = false, false
	return c.deadWindows >= maxDeadWindows
}

// unreadable reports whether this container is currently producing nothing.
// Caller holds mu.
func (c *container) unreadable() bool { return c.deadWindows > 0 }

// pendingContainer is a discovered cgroup whose identity has not resolved.
type pendingContainer struct {
	cgroupRef
	// firstFail is the first ANSWERED failure (a 404); see maxUnresolvedAge.
	firstFail time.Time
	// lastTry orders the budget-truncated queue (resolvePending). Every attempt
	// must stamp it, track()'s cap refusal included: a zero value sorts to the
	// front of every pass forever.
	lastTry time.Time
	// nextTry is only meaningful once gaveUp.
	nextTry time.Time
	gaveUp  bool
	// unreadable records that the latest attempt resolved the identity but the
	// cgroup's files then failed to open or read. It lets warnIfExportingNothing
	// tell a hierarchy problem from a metadata one.
	unreadable bool
}

// pendingSnap is one resolution request, copied out from under the lock.
type pendingSnap struct {
	id, podUID string
	lastTry    time.Time
}

// New builds a sampler and checks that the root is a cgroup v2 hierarchy and,
// with a warning only, that it contains pod cgroups.
//
// It resolves nothing: a lookup per container, against a service that may still be
// starting, would delay every other pipeline's start.
func New(cfg Config) (*Sampler, error) {
	if cfg.Resolver == nil {
		return nil, errors.New("cgroupstats: a Resolver is required")
	}
	root := cfg.Root
	if root == "" {
		root = DefaultRoot
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	interval := cfg.Interval
	switch {
	case interval <= 0:
		interval = DefaultInterval
	case interval < MinInterval:
		// Clamped for a programmatic Config; an operator's value is refused by
		// checkFlagValues instead.
		log.Warn("cgroup sampling period raised to the floor: a shorter one is three cgroup reads per container per period",
			"asked", interval, "using", MinInterval)
		interval = MinInterval
	}
	discoverEvery := cfg.DiscoverInterval
	switch {
	case discoverEvery <= 0:
		discoverEvery = DefaultDiscoverInterval
	case discoverEvery < MinDiscoverInterval:
		log.Warn("cgroup discovery interval raised to the floor: every pass re-offers each unresolved cgroup to the metadata service, and every pod contributes one permanently (its sandbox)",
			"asked", discoverEvery, "using", MinDiscoverInterval)
		discoverEvery = MinDiscoverInterval
	}
	check := cfg.check
	if check == nil {
		check = checkCgroup2
	}
	if err := check(root); err != nil {
		var v1 *v1Error
		if cfg.Root == "" || errors.As(err, &v1) {
			// The default root, or any root holding a genuine v1 hierarchy: a
			// property of the NODE, so the caller disables this pipeline and keeps
			// the others. The chart renders an explicit root by default, so calling
			// v1 there an operator error would CrashLoop every v1 node.
			return nil, fmt.Errorf("%w: %w", ErrUnsupportedNode, err)
		}
		// Any other unusable explicit root is an operator error, and fatal.
		return nil, err
	}
	now := cfg.now
	if now == nil {
		now = time.Now
	}
	s := &Sampler{
		root:     root,
		interval: interval,
		// Half the period: readings are a period apart give or take one sweep's
		// duration (about 20 ms at worst at maxContainers), so anything shorter
		// means the sampler was blocked and the ticker is catching up.
		minElapsed:    interval / 2,
		discoverEvery: discoverEvery,
		resolver:      cfg.Resolver,
		log:           log,
		now:           now,
		c:             newCounters(),
		resolveBudget: resolveBudget,
		exportBudget:  exportResolveBudget,
		maxTracked:    maxContainers,
		maxPending:    maxPending,
		exportSem:     make(chan struct{}, 1),
		tracked:       map[string]*container{},
		pending:       map[string]*pendingContainer{},
		seen:          map[string]struct{}{},
		buf:           make([]byte, readBufBytes),
	}
	// Walk, without resolving, so the startup line and the empty-root warning
	// describe this node.
	if found, complete, ok := s.walk(); ok {
		s.reconcile(found, complete)
	}
	// Warned, not refused: a freshly joined node has no workload pods yet, and
	// refusing would take its logs down too. Discovery repeats the complaint.
	s.warnIfEmpty()
	return s, nil
}

// warnIfExportingNothing states the "running and collecting nothing" complaint,
// throttled while it persists. Its causes need different answers: no cgroups at all
// is a missing mount, cgroups that never resolve are a metadata problem, and
// cgroups that resolve but do not open are a hierarchy problem. The cause is chosen
// before its throttle is claimed, so that one does not silence another.
func (s *Sampler) warnIfExportingNothing() {
	if s.nSampled.Load() > 0 {
		return
	}
	pending := s.nPending.Load()
	if pending == 0 {
		s.warnIfEmpty()
		return
	}
	s.mu.Lock()
	unreadable, lastErr := 0, s.lastOpenErr
	for _, p := range s.pending {
		if p.unreadable {
			unreadable++
		}
	}
	s.mu.Unlock()
	if unreadable > 0 {
		if !s.unreadableWarn.Allow(emptyWarnEvery) {
			return
		}
		args := []any{"root", s.root, "cgroups", unreadable,
			"hint", "their identities resolved; their cgroup files did not open or read — check kubescrape_cgroup_open_errors_total and kubescrape_cgroup_read_errors_total, and that the memory controller is enabled on the container cgroups (without it they have no memory.current or memory.stat)",
		}
		if lastErr != nil {
			args = append(args, "error", lastErr)
		}
		s.log.Warn("cgroup sampler resolved container cgroups but could not read their files: it is running and will export nothing", args...)
		return
	}
	if !s.unresolvedWarn.Allow(emptyWarnEvery) {
		return
	}
	s.log.Warn("cgroup sampler resolved none of the container cgroups it found: it is running and will export nothing",
		"root", s.root, "cgroups", pending,
		"hint", "the metadata service must resolve a container id before its samples can be attributed; check kubescrape_cgroup_unresolved_total and the agent's metadata-service connectivity",
	)
}

func (s *Sampler) warnIfEmpty() {
	if s.nDiscover.Load() > 0 || !s.emptyWarn.Allow(emptyWarnEvery) {
		return
	}
	s.log.Warn("cgroup sampler found no container cgroups: it is running and will export nothing",
		"root", s.root,
		"hint", "mount the host's "+DefaultRoot+" read-only into this container (the shipped DaemonSet does so behind the same flag), or point -cgroup-stats-root at the mount",
	)
}

// Containers reports how many container cgroups are currently sampled, for
// kubescrape_cgroup_containers.
func (s *Sampler) Containers() int { return int(s.nSampled.Load()) }

// Unresolved reports how many discovered cgroups are pending, for
// kubescrape_cgroup_unresolved_containers. On a healthy node it settles at about
// the pod count: each pod's sandbox cgroup never resolves. It also counts those that
// resolved but are not sampled: unreadable, or refused by the descriptor cap.
func (s *Sampler) Unresolved() int { return int(s.nPending.Load()) }

// Discovered reports every container cgroup found, resolved or not.
func (s *Sampler) Discovered() int { return int(s.nDiscover.Load()) }

// countsLocked counts the tracked containers for the descriptor cap and the
// gauges. Caller holds mu.
//
// live holds descriptors, which is what maxContainers bounds; a gone container has
// released its own. sampled leaves out the unreadable ones, so the gauge does not
// claim containers that yield nothing.
func (s *Sampler) countsLocked() (live, sampled int) {
	for _, c := range s.tracked {
		if c.gone {
			continue
		}
		live++
		if !c.unreadable() {
			sampled++
		}
	}
	return live, sampled
}

// publishCountsLocked refreshes the atomics the gauges read. Caller holds mu.
func (s *Sampler) publishCountsLocked() {
	live, sampled := s.countsLocked()
	s.nSampled.Store(int64(sampled))
	s.nPending.Store(int64(len(s.pending)))
	// An unreadable container was still discovered, so live and not sampled.
	s.nDiscover.Store(int64(live + len(s.pending)))
}

func (s *Sampler) Root() string { return s.root }

// Interval is the EFFECTIVE sampling period, after New's clamping.
func (s *Sampler) Interval() time.Duration { return s.interval }

// DiscoverInterval is the effective discovery period.
func (s *Sampler) DiscoverInterval() time.Duration { return s.discoverEvery }

// Run samples until ctx is done, exporting every exportEvery, which is the agent's
// -scrape-interval so that a window matches the one the cadvisor scrape averages.
//
// The LAST window is not exported here: Run marks every container for a final
// flush, and the caller ships it with FinalExport on its own shutdown budget.
func (s *Sampler) Run(ctx context.Context, exp Exporter, exportEvery time.Duration) {
	if exportEvery <= 0 {
		exportEvery = 30 * time.Second
	}
	// The first discovery pass is synchronous: New resolves nothing, so a sweep
	// before it would delay every container's first reading by an interval.
	s.discover(ctx, s.now())
	var wg sync.WaitGroup
	wg.Go(func() { s.exportLoop(ctx, exp, exportEvery) })
	wg.Go(func() { s.discoverLoop(ctx) })
	s.sampleLoop(ctx)
	wg.Wait()
	s.stop()
}

// stop releases every descriptor and marks every container for one final flush.
// Called by Run once all three loops have stopped.
//
// Containers still alive are marked atShutdown, or finalWindowLocked would count
// the whole node as too_short. One that had already vanished keeps its verdict.
func (s *Sampler) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.tracked {
		if !c.gone {
			c.atShutdown = true
		}
		c.markGone()
	}
	s.publishCountsLocked()
}
