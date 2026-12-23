// SPDX-License-Identifier: MIT

package promscrape

// The one identity path: every object an enriched pipeline describes is resolved
// (resolveContext) and its cadvisor-shaped resource built (fillIdentityResource)
// here. The pipelines' series join only while their resources are byte-identical,
// so there must be no second implementation.

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// MetaSource resolves pod and container metadata; implemented by
// metaclient.Client.
type MetaSource interface {
	PodByName(ctx context.Context, namespace, name string) (*kubemeta.Pod, error)
	Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error)
}

// Resolver is the identity path as a value, independent of scraping so the
// cgroup sampler (internal/agent/cgroupstats) can use it alone. What a lookup may
// cost is its caller's: a scrape's allowance is on the context (metabudget.go),
// any other caller is bounded by its context.
//
// Safe for concurrent use. Share one per process, because the cache is most of
// its value; a Scraper's is at Scraper.Resolver.
type Resolver struct {
	meta  MetaSource
	attrs *attrs.Builder
	node  nodeInfoSource

	// cacheSwept is when the expiry sweep last ran (see evictCacheLocked).
	cacheMu    sync.Mutex
	cache      map[string]podCacheEntry
	cacheSwept time.Time
}

// ResolverConfig configures a Resolver. The fields are Config's own.
type ResolverConfig struct {
	// Meta is the metadata service. Nil is valid only while nothing is resolved.
	Meta MetaSource
	// Node and NodeInfo describe the agent's node (Config.Node, Config.NodeInfo).
	Node     string
	NodeInfo func() *attrs.NodeInfo
	// Attrs holds the attribute builders. The resolver renders with the
	// cadvisor one, which its resources must join. Nil = the defaults.
	Attrs *attrs.Builders
}

// NewResolver creates a Resolver. It starts nothing and dials nothing.
func NewResolver(cfg ResolverConfig) *Resolver {
	r := &Resolver{
		meta:  cfg.Meta,
		node:  nodeInfoSource{name: cfg.Node, get: cfg.NodeInfo},
		cache: make(map[string]podCacheEntry),
	}
	if cfg.Attrs != nil {
		r.attrs = cfg.Attrs.Cadvisor
	}
	return r
}

// nodeInfoSource is the agent node's metadata: what the provider currently
// holds, or the bare name until it holds anything.
type nodeInfoSource struct {
	name string
	get  func() *attrs.NodeInfo // may be nil
}

func (n nodeInfoSource) info() *attrs.NodeInfo {
	if n.get != nil {
		if ni := n.get(); ni != nil {
			return ni
		}
	}
	return &attrs.NodeInfo{Name: n.name}
}

// FillContainerResource builds the resource for one container identified by its
// cgroup path (runtime container id, pod uid), exactly as a cadvisor row's is
// built. internal/agent/cgroupstats needs that: its gauges must join the cadvisor
// series.
//
// ok is false when the metadata service did not place the container. The caller
// must then not export: with only two ids the resource has no service.name and
// joins nothing. answered classifies the failure (see podCacheEntry.answered);
// cgroupstats.Resolver has the contract.
func (r *Resolver) FillContainerResource(ctx context.Context, res pcommon.Resource, containerID, podUID string) (ok, answered bool) {
	return r.fillIdentityResource(ctx, res, cadvisorIdentity{containerID: containerID, podUID: podUID, pathVouched: true})
}

// fillIdentityResource builds the resource for ident. It reports whether the
// metadata service placed the identity, as opposed to the resource coming from
// the caller's own labels, and whether it answered at all.
func (r *Resolver) fillIdentityResource(ctx context.Context, res pcommon.Resource, ident cadvisorIdentity) (bool, bool) {
	return r.fillIdentityResourceCreated(ctx, res, ident, time.Time{})
}

// fillIdentityResourceCreated is fillIdentityResource for a caller that knows
// when the container was created (zero = unknown); see containerIncarnation.
func (r *Resolver) fillIdentityResourceCreated(ctx context.Context, res pcommon.Resource, ident cadvisorIdentity, created time.Time) (bool, bool) {
	// lookupContainerID, not ident.containerID: a supervisor scope must not
	// inherit the identity of the container it supervises.
	actx, resolved, answered := r.resolveContextCreated(ctx, ident.lookupContainerID(), ident.namespace, ident.pod, ident.podUID, ident.container, created)
	actx.Node = r.node.info()
	if resolved && actx.Container == nil && ident.container != "" {
		// The placed pod's document does not name the container, or names only
		// an earlier incarnation, so attrs.Container has nothing to build from.
		res.Attributes().PutStr("k8s.container.name", ident.container)
	}

	if !resolved && (ident.pod != "" || ident.podUID != "" || ident.containerID != "") {
		// Keep the identity from the labels and the cgroup path. container.id is
		// a containerID-only row's only distinguisher, since its id/name/image
		// labels are elided from the data points.
		a := res.Attributes()
		if ident.namespace != "" {
			a.PutStr("k8s.namespace.name", ident.namespace)
		}
		if ident.pod != "" {
			a.PutStr("k8s.pod.name", ident.pod)
		}
		if ident.podUID != "" {
			a.PutStr("k8s.pod.uid", ident.podUID)
		}
		if ident.container != "" {
			a.PutStr("k8s.container.name", ident.container)
		}
		if ident.containerID != "" {
			a.PutStr("container.id", ident.containerID)
		}
		// Elided from container-row data points, so this is the only source.
		if ident.image != "" && (ident.container != "" || ident.containerID != "") {
			a.PutStr("container.image.name", ident.image)
		}
		// Without service.name the series has no Prometheus `job`, and it would
		// become a different series each time resolution fails or recovers. If a
		// pod context was returned, attrs.Pod overwrites this in Build below.
		if ident.pod != "" {
			a.PutStr("service.name", ident.pod)
		}
	}
	r.attrs.Build(res, actx)
	return resolved, answered
}

// resolveContext resolves an object to a pod/container: the exact incarnation by
// container id, else the pod by namespace+name (accepted only when Pod.AnswersFor
// uid) with the named container matched within it. The returned Context has no
// Node, and a nil Container if the pod's document does not name it.
//
// The first bool reports whether the row's IDENTITY resolved; on false the caller
// writes its own identity. A container id the store does not know yet returns the
// pod context together with false. The second is true when the metadata service
// answered, or nothing was asked: retrying soon cannot change the outcome.
func (r *Resolver) resolveContext(ctx context.Context, containerID, namespace, pod, uid, container string) (attrs.Context, bool, bool) {
	return r.resolveContextCreated(ctx, containerID, namespace, pod, uid, container, time.Time{})
}

// resolveContextCreated is resolveContext for a caller that knows when the named
// container was created (zero = unknown); see containerIncarnation.
func (r *Resolver) resolveContextCreated(ctx context.Context, containerID, namespace, pod, uid, container string, created time.Time) (attrs.Context, bool, bool) {
	var actx attrs.Context
	obj := objectShed{containerID: containerID, namespace: namespace, pod: pod, uid: uid, container: container}
	if containerID != "" {
		pmeta, cmeta, answered := r.containerMeta(ctx, containerID, &obj)
		if pmeta != nil {
			actx.Pod, actx.Container = pmeta, cmeta
			return actx, true, true
		}
		// Typically a just-started container whose id the API server does not have
		// yet. Matching the pod's container by NAME instead would stamp another
		// incarnation's id and restart count on this row's counters. Take the pod
		// for enrichment only and report unresolved, so the row keeps its own id.
		//
		// answered stays the container lookup's: the pod lookup says nothing
		// about that verdict.
		if pod != "" {
			if meta, _ := r.podMeta(ctx, namespace, pod, uid, &obj); meta != nil && meta.AnswersFor(uid) {
				actx.Pod = meta
			}
		}
		return actx, false, answered
	}
	if pod != "" {
		meta, answered := r.podMeta(ctx, namespace, pod, uid, &obj)
		if meta != nil && meta.AnswersFor(uid) {
			if container != "" {
				meta, actx.Container = r.containerIncarnation(ctx, meta, namespace, pod, uid, container, created, &obj)
			}
			actx.Pod = meta
			return actx, true, true
		}
		// A pod under a different uid is also an answer: the name belongs to
		// another pod now. A cached one cannot be stale across a recreation,
		// because podMeta's key includes the uid.
		return actx, false, answered
	}
	return actx, false, true
}

// containerIncarnation matches container by name inside meta, returning the
// document it settled on with the match: nil when the document does not name the
// container, or describes an earlier incarnation than the one created at
// `created` (zero = unknown, matching by name alone).
//
// A document cached before a restart names the previous incarnation's id, and
// stamping that on the new one's statistics breaks the join with cadvisor. Such a
// document is dropped from the cache and, if it predates the container, asked for
// once more. If it is still older, the match is withheld and the document not
// kept, so the next scrape asks again.
//
// Checked only inside incarnationWindow of the creation: a creation time that is
// wrong for another reason (cadvisor's is a cgroup directory mtime) then costs
// container.id for about a minute, not for the container's life.
func (r *Resolver) containerIncarnation(ctx context.Context, meta *kubemeta.Pod, namespace, pod, uid, container string, created time.Time, obj *objectShed) (*kubemeta.Pod, *kubemeta.Container) {
	c := containerNamed(meta, container)
	if c == nil || created.IsZero() || time.Since(created) >= incarnationWindow || !namesEarlierIncarnation(c, created) {
		return meta, c
	}
	key := podCacheKey(namespace, pod, uid)
	if r.cacheDrop(key, created) {
		// The document predates this container, so a fresh one can differ.
		if fresh, _ := r.podMeta(ctx, namespace, pod, uid, obj); fresh != nil && fresh.AnswersFor(uid) {
			meta = fresh
			if c = containerNamed(meta, container); c == nil || !namesEarlierIncarnation(c, created) {
				return meta, c
			}
			r.cacheDrop(key, time.Time{})
		}
	}
	return meta, nil
}

// incarnationWindow is the longest a document fetched before a container's
// creation can be served, plus slack for the one-second timestamp resolution.
const incarnationWindow = podMetaCacheTTL + 5*time.Second

// namesEarlierIncarnation reports whether c describes an incarnation older than
// the container created at `created`. Both timestamps have one-second resolution
// and a container is created before it starts, so only a start strictly before
// the creation's second is another container.
func namesEarlierIncarnation(c *kubemeta.Container, created time.Time) bool {
	if c.ID == "" {
		// No incarnation is named, so nothing wrong can be stamped.
		return false
	}
	if c.StartedAt != nil {
		return c.StartedAt.Truncate(time.Second).Before(created.Truncate(time.Second))
	}
	// An id with no start: CrashLoopBackOff keeps naming the dead incarnation,
	// and a container terminated without starting is not this one either. No
	// state at all says nothing and is taken as it is.
	return c.State == "waiting" || c.State == "terminated"
}

func containerNamed(meta *kubemeta.Pod, name string) *kubemeta.Container {
	for i := range meta.Containers {
		if meta.Containers[i].Name == name {
			return &meta.Containers[i]
		}
	}
	return nil
}

// podMetaCacheTTL bounds how long resolved or not-found metadata is reused.
const podMetaCacheTTL = time.Minute

// podCacheMaxEntries bounds the metadata cache. Each entry holds a full pod
// document, and a splitter describes the whole cluster's objects.
const podCacheMaxEntries = 8192

// podCacheLowWater is what a size trim leaves behind. Trimming below the cap
// amortizes the O(n) sweep, which holds the mutex every scrape's lookups share.
const podCacheLowWater = podCacheMaxEntries * 3 / 4

// podCacheSweepEvery is how often expired entries are swept below the cap.
const podCacheSweepEvery = time.Minute

type podCacheEntry struct {
	pod       *kubemeta.Pod       // nil: lookup failed / unknown
	container *kubemeta.Container // set for container-ID entries
	fetched   time.Time
	// answered says why a negative entry is negative: true means the metadata
	// service replied 404, false that it could not be reached or could not
	// answer. It must be cached with the entry: guessing it on a hit would make
	// one unreachable minute a definitive verdict, and cgroupstats' retry
	// policy depends on the difference.
	answered bool
}

// podMeta resolves pod metadata by name through the TTL cache; nil when unknown.
// The second value is podCacheEntry.answered.
//
// uid is the pod UID the caller asks about ("" if unknown). The request is by
// name, but uid must be in the cache key: otherwise a recreated StatefulSet pod
// hits its predecessor's entry and stays unresolved for podMetaCacheTTL.
func (r *Resolver) podMeta(ctx context.Context, namespace, pod, uid string, obj *objectShed) (*kubemeta.Pod, bool) {
	key := podCacheKey(namespace, pod, uid)
	if e, ok := r.cacheGet(key); ok {
		return e.pod, e.pod != nil || e.answered
	}
	lctx, spent, may := metaLookup(ctx, obj)
	if !may {
		// Nothing was asked, so nothing is cached.
		return nil, false
	}
	defer spent()
	meta, err := r.meta.PodByName(lctx, namespace, pod)
	answered := true
	if err != nil {
		meta = nil
		if lctx.Err() != nil {
			// A cancelled or cut-short lookup is not an answer; do not cache it.
			return nil, false
		}
		answered = metaclient.IsNotFound(err)
	}
	r.cachePut(key, podCacheEntry{pod: meta, fetched: time.Now(), answered: answered})
	return meta, meta != nil || answered
}

// podCacheKey is podMeta's cache key, length-prefixed because its parts are
// exporter labels that may contain any delimiter.
func podCacheKey(namespace, pod, uid string) string {
	// Stack scratch, so the key costs only the string's own allocation.
	var scratch [128]byte
	b := append(scratch[:0], 'n', 0)
	b = appendLP(b, namespace)
	b = appendLP(b, pod)
	return string(appendLP(b, uid))
}

// containerMeta resolves the exact container incarnation by runtime ID, without
// blocking. The pointers are the CACHED values: treat them as immutable.
//
// answered classifies a miss (see podCacheEntry.answered): a 404 is definitive
// for this id, anything else is about the service and worth retrying soon.
func (r *Resolver) containerMeta(ctx context.Context, containerID string, obj *objectShed) (pod *kubemeta.Pod, ctr *kubemeta.Container, answered bool) {
	key := "c\x00" + containerID
	if e, ok := r.cacheGet(key); ok {
		if e.pod == nil {
			return nil, nil, e.answered
		}
		return e.pod, e.container, true
	}
	lctx, spent, may := metaLookup(ctx, obj)
	if !may {
		return nil, nil, false // allowance spent; see podMeta
	}
	defer spent()
	md, err := r.meta.Container(lctx, containerID, 0)
	if err != nil {
		if lctx.Err() != nil {
			return nil, nil, false // do not negative-cache cancellations
		}
		answered := metaclient.IsNotFound(err)
		r.cachePut(key, podCacheEntry{fetched: time.Now(), answered: answered})
		return nil, nil, answered
	}
	r.cachePut(key, podCacheEntry{pod: &md.Pod, container: &md.Container, fetched: time.Now(), answered: true})
	return &md.Pod, &md.Container, true
}

func (r *Resolver) cacheGet(key string) (podCacheEntry, bool) {
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	e, ok := r.cache[key]
	if !ok || time.Since(e.fetched) >= podMetaCacheTTL {
		return podCacheEntry{}, false
	}
	return e, true
}

func (r *Resolver) cachePut(key string, e podCacheEntry) {
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	r.cache[key] = e
	r.evictCacheLocked(time.Now())
}

// cacheDrop forgets key and reports whether its entry was fetched before
// `before`, i.e. whether asking again could return anything newer.
func (r *Resolver) cacheDrop(key string, before time.Time) bool {
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	e, ok := r.cache[key]
	if !ok {
		return false
	}
	delete(r.cache, key)
	return e.fetched.Before(before)
}

// evictCacheLocked bounds the cache: expired entries first, then arbitrary ones
// down to the low-water mark. Expiry alone is no bound, because a splitter's
// entries all arrive inside one TTL window. Caller holds cacheMu.
func (r *Resolver) evictCacheLocked(now time.Time) {
	if len(r.cache) <= podCacheMaxEntries {
		if now.Sub(r.cacheSwept) < podCacheSweepEvery {
			return
		}
		r.cacheSwept = now
		r.sweepExpiredLocked(now)
		return
	}
	// The hard trim sweeps too, so the cadence counts from it.
	r.cacheSwept = now
	r.sweepExpiredLocked(now)
	for k := range r.cache {
		if len(r.cache) <= podCacheLowWater {
			break
		}
		delete(r.cache, k)
	}
}

// sweepExpiredLocked drops entries cacheGet would refuse. Caller holds cacheMu.
func (r *Resolver) sweepExpiredLocked(now time.Time) {
	for k, e := range r.cache {
		if now.Sub(e.fetched) >= podMetaCacheTTL {
			delete(r.cache, k)
		}
	}
}
