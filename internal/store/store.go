// SPDX-License-Identifier: MIT

// Package store maintains an in-memory view of pod and container metadata:
// pod records keyed by UID, indexed by container runtime ID, by node name, by
// namespace/name and by pod IP.
//
// The store is populated from a pod informer (initial LIST, then WATCH
// events). Lookups for container IDs that are not yet known can block until
// the metadata arrives. Metadata for deleted pods and for replaced container
// IDs (container restarts) is retained for a configurable TTL so that
// short-lived workloads can still be resolved shortly after they are gone.
package store

import (
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta/kubeconvert"
)

// Store is safe for concurrent use.
type Store struct {
	ttl time.Duration
	now func() time.Time

	// maxWaiters caps the blocked container lookups, here and in TryPark's
	// caller together; see DefaultMaxWaiters.
	maxWaiters int

	mu          sync.RWMutex
	pods        map[types.UID]*record
	byContainer map[string]*containerEntry
	byNode      map[string]map[types.UID]*record
	// byPodName indexes pods by "namespace/name", including tombstones until a
	// new pod takes the name.
	byPodName map[string]*record
	// byPodIP indexes LIVE pods by pod IP. hostNetwork pods share the node's
	// address and are excluded, and deleted pods are removed at once, since pod
	// IPs are recycled quickly.
	byPodIP map[string]*record
	// ipClaimants indexes EVERY record reporting a pod IP, not just the holder
	// in byPodIP. Without it, promotion after a release would scan all pods
	// under the write lock on every pod deletion.
	ipClaimants map[string]map[string]*record
	// waiters holds blocked GetContainer calls by normalized container ID; each
	// channel is closed when that ID becomes resolvable. nWaiters counts the
	// channels.
	waiters  map[string][]chan struct{}
	nWaiters int
	// nExternal counts the lookups parked outside this store, through TryPark.
	// The cap applies to nWaiters+nExternal.
	nExternal int
	// draining is set by Drain and never cleared: after it no lookup may park,
	// or it would still be parked when the process exits and get no response at
	// all.
	draining bool
	// ipSeq orders pod-IP acquisitions; see claimOneIPLocked.
	ipSeq uint64
	// pending lists every stamped, unswept tombstone; see stampLocked.
	pending []pendingExpiry

	// shed counts lookups refused by the waiter cap. Published through
	// obs.RegisterWaiterStats.
	shed atomic.Int64
	// drained counts lookups refused at shutdown. Separate from shed, so that
	// an alert on the cap does not fire on every rolling update.
	drained atomic.Int64
	// nameReused counts pods that arrived under a namespace/name another live
	// UID still held, i.e. a missed delete. A counter, not a log line, because
	// it is decided under the write lock. Published through
	// obs.RegisterStoreAnomalies.
	nameReused atomic.Int64
	// ipContested counts pod-IP claims decided between two live records; see
	// noteContested.
	ipContested atomic.Int64
	// gen is the store-wide change token. nodeGen is minted from it, and
	// callers use the tokens to prove a derived answer is still current. Two
	// ordering rules bind both:
	//
	//   - The WRITER bumps AFTER the mutation is visible. Bumping first lets a
	//     reader memoise old data under the new token, and serve it until the
	//     next change.
	//   - The READER loads the token BEFORE the data, so that a change during
	//     the derivation forces a rebuild.
	//
	// It must advance only on a real change: bumping for a resync re-delivery
	// would invalidate every memo on a timer.
	gen atomic.Uint64
	// nodeGen is the gen value of the last mutation that changed each node's
	// pod set, so an event elsewhere does not lapse that node's memos. An entry
	// exists exactly while byNode[node] does, which bounds it.
	nodeGen map[string]uint64
}

type record struct {
	pod             kubemeta.Pod
	ownerRefs       []metav1.OwnerReference
	resourceVersion string
	// containerIDs are the normalized IDs currently reported by the pod.
	containerIDs map[string]struct{}
	// expireAt is the tombstone expiry time; zero while the pod exists.
	expireAt time.Time
	// terminating is true once the pod has a deletionTimestamp. It does not
	// affect IP precedence (claimOneIPLocked), only what noteContested counts.
	terminating bool
	// ipSeq is Store.ipSeq when this record last ACQUIRED an address. Per
	// record, so a dual-stack pod gaining an address also gains precedence on
	// its other one; accepted, because the kubelet writes podIPs whole.
	ipSeq uint64
}

type containerEntry struct {
	podUID    types.UID
	container kubemeta.Container
	// expireAt is zero while the ID is currently reported by a live pod.
	expireAt time.Time
}

// New creates a store that retains metadata for deleted pods and replaced
// container IDs for ttl. A ttl <= 0 disables the tombstone cache.
func New(ttl time.Duration, opts ...Option) *Store {
	s := &Store{
		ttl:         ttl,
		now:         time.Now,
		maxWaiters:  DefaultMaxWaiters,
		pods:        make(map[types.UID]*record),
		byContainer: make(map[string]*containerEntry),
		byNode:      make(map[string]map[types.UID]*record),
		nodeGen:     make(map[string]uint64),
		byPodName:   make(map[string]*record),
		byPodIP:     make(map[string]*record),
		ipClaimants: make(map[string]map[string]*record),
		waiters:     make(map[string][]chan struct{}),
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Option tunes a Store at construction (New).
type Option func(*Store)

// ContainerResult is the outcome of a successful container lookup. Pod.Owners
// is left nil; the caller resolves the chain from OwnerRefs.
//
// It is a shallow copy: its maps and slices are shared with the store and with
// concurrent requests, so a caller must replace them, never modify them.
// The store itself replaces a record's pod whole and sets only DeletedAt in place.
type ContainerResult struct {
	Container kubemeta.Container
	Pod       kubemeta.Pod
	OwnerRefs []metav1.OwnerReference
}

// NodePod is one pod scheduled on a node, shared like ContainerResult.
type NodePod struct {
	Pod       kubemeta.Pod
	OwnerRefs []metav1.OwnerReference
}

// UpsertPod records the current state of a pod, for informer add and update
// events.
func (s *Store) UpsertPod(p *corev1.Pod) {
	// Probe BEFORE converting: a resync re-delivers every pod, and FromPod's
	// deep copy and the exclusive lock would be wasted on each.
	if s.resyncNoOp(p) {
		return
	}

	pod, containers := kubeconvert.FromPod(p)
	// Counted here, once per informer event, because kubemeta must not import
	// internal/obs.
	if kubemeta.AnnotationsOmitted(pod.Annotations) {
		obs.MetadataAnnotationsOmitted.WithLabelValues("Pod").Inc()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// Deferred, so that it runs after the mutation and before the unlock (see
	// gen). touched names the nodes the pod left and joined.
	var touched [2]string
	defer func() { s.bumpLocked(touched[:]...) }()

	rec := s.pods[p.UID]
	// Re-checked, since the probe dropped its lock.
	if unchangedLocked(rec, p) {
		return // periodic resync, nothing changed
	}
	// A first sighting does not show when the pod acquired its addresses; see
	// claimOneIPLocked.
	firstSighting := rec == nil
	var oldNode string
	var oldIPs []string
	var oldIDs map[string]struct{}
	if rec == nil {
		rec = &record{}
		s.pods[p.UID] = rec
	} else {
		oldNode = rec.pod.NodeName
		oldIPs = podAddresses(rec.pod)
		oldIDs = rec.containerIDs
	}

	rec.pod = pod
	rec.ownerRefs = cloneOwnerRefs(p.OwnerReferences)
	rec.resourceVersion = p.ResourceVersion
	rec.expireAt = time.Time{} // resurrect if a late update follows a delete
	// Taken from the converted model, which is also what the API serves and
	// scrape.Scrapeable filters on.
	rec.terminating = pod.DeletionTimestamp != nil

	s.indexContainersLocked(rec, p.UID, containers, oldIDs)

	touched = [2]string{oldNode, pod.NodeName}
	if oldNode != pod.NodeName {
		s.removeFromNodeLocked(oldNode, p.UID)
	}
	if pod.NodeName != "" {
		m := s.byNode[pod.NodeName]
		if m == nil {
			m = make(map[types.UID]*record)
			s.byNode[pod.NodeName] = m
		}
		m[p.UID] = rec
	}
	// A name held by another live record means that pod is gone but its delete
	// was missed. Tombstone it, or it would be served as a scrape target
	// forever.
	nameKey := pod.Namespace + "/" + pod.Name
	if prev := s.byPodName[nameKey]; prev != nil && prev != rec && prev.expireAt.IsZero() {
		s.nameReused.Add(1)
		s.deletePodLocked(types.UID(prev.pod.UID))
	}
	s.byPodName[nameKey] = rec

	s.claimPodIPLocked(rec, pod, oldIPs, firstSighting && rec.terminating)
}

// resyncNoOp reports whether the store already holds this delivery's
// resourceVersion for a live record. A tombstoned record is never a no-op: the
// upsert resurrects it.
func (s *Store) resyncNoOp(p *corev1.Pod) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return unchangedLocked(s.pods[p.UID], p)
}

// unchangedLocked reports whether rec is live and already holds this delivery's
// resourceVersion. An empty one (hand-built objects) never counts as unchanged.
func unchangedLocked(rec *record, p *corev1.Pod) bool {
	return rec != nil && rec.expireAt.IsZero() &&
		p.ResourceVersion != "" && rec.resourceVersion == p.ResourceVersion
}

// indexContainersLocked replaces the record's container-ID index, waking the
// lookups blocked on new IDs. IDs the pod no longer reports are tombstoned, so
// that a restarted container stays resolvable for the TTL.
func (s *Store) indexContainersLocked(rec *record, uid types.UID, containers map[string]kubemeta.Container, oldIDs map[string]struct{}) {
	ids := make(map[string]struct{}, len(containers))
	for id, c := range containers {
		ids[id] = struct{}{}
		s.byContainer[id] = &containerEntry{podUID: uid, container: c}
		s.wakeLocked(id)
	}
	rec.containerIDs = ids
	for id := range oldIDs {
		if _, ok := ids[id]; ok {
			continue
		}
		if e := s.byContainer[id]; e != nil && e.podUID == uid && e.expireAt.IsZero() {
			s.expireEntryLocked(id, e)
		}
	}
}

// NameReuses counts pods that arrived under a namespace/name another live UID
// still held. Published through obs.RegisterStoreAnomalies.
func (s *Store) NameReuses() int64 { return s.nameReused.Load() }

// NodeGeneration is the change token for what PodsOnNode(node) returns. Load it
// BEFORE reading that data.
//
// A node with no pods answers with the store-wide token. A constant would
// equate "empty before a pod arrived" with "empty after it left", and a memo
// built across the first transition would be served after the second.
func (s *Store) NodeGeneration(node string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if g, ok := s.nodeGen[node]; ok {
		return g
	}
	return s.gen.Load()
}

// bumpLocked advances the store-wide token and stamps the named nodes with it.
// Call it with the write lock held, AFTER the mutation. A node left without
// pods loses its entry, which bounds nodeGen.
func (s *Store) bumpLocked(nodes ...string) {
	g := s.gen.Add(1)
	for _, n := range nodes {
		if n == "" {
			continue
		}
		if _, ok := s.byNode[n]; ok {
			s.nodeGen[n] = g
		} else {
			delete(s.nodeGen, n)
		}
	}
}

// cloneOwnerRefs deep-copies owner references: a struct copy would alias the
// informer object's *bool fields.
func cloneOwnerRefs(refs []metav1.OwnerReference) []metav1.OwnerReference {
	if len(refs) == 0 {
		return nil
	}
	out := make([]metav1.OwnerReference, len(refs))
	for i, r := range refs {
		out[i] = r
		if r.Controller != nil {
			c := *r.Controller
			out[i].Controller = &c
		}
		if r.BlockOwnerDeletion != nil {
			b := *r.BlockOwnerDeletion
			out[i].BlockOwnerDeletion = &b
		}
	}
	return out
}

// DeletePod tombstones a pod. Its metadata and container IDs stay resolvable
// for the TTL; it stops being a scrape target immediately.
func (s *Store) DeletePod(uid types.UID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletePodLocked(uid)
}

func (s *Store) deletePodLocked(uid types.UID) {
	rec := s.pods[uid]
	if rec == nil {
		return // nothing changed, so the change token must not move
	}
	defer s.bumpLocked(rec.pod.NodeName)
	now := s.now()
	s.removeFromNodeLocked(rec.pod.NodeName, uid)
	// EVERY address the pod held: sweep never revisits byPodIP, so a missed one
	// would resolve to a deleted pod forever.
	for _, ip := range recordAddresses(rec) {
		s.releaseIPLocked(rec, ip)
	}

	if s.ttl <= 0 {
		s.removeRecordLocked(rec, uid)
		return
	}

	deletedAt := now
	rec.pod.DeletedAt = &deletedAt
	rec.expireAt = now.Add(s.ttl)
	s.stampLocked(pendingExpiry{when: rec.expireAt, uid: uid, isPod: true})
	// A replayed delete extends the pod's tombstone but not its containers',
	// which only need to expire no later than the pod.
	for id := range rec.containerIDs {
		if e := s.byContainer[id]; e != nil && e.podUID == uid && e.expireAt.IsZero() {
			e.expireAt = rec.expireAt
			// Listed on its own: if the pod is resurrected without this ID, no
			// pod sweep will reclaim the entry.
			s.stampLocked(pendingExpiry{when: e.expireAt, id: id})
		}
	}
}

// Stats reports current cache sizes.
func (s *Store) Stats() (pods, containers int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.pods), len(s.byContainer)
}

// removeRecordLocked removes a pod record, its name index entry and its
// container IDs, except those a successor has taken over. IP claims are the
// caller's: the delete path releases them, the sweep path only forgets them.
func (s *Store) removeRecordLocked(rec *record, uid types.UID) {
	s.dropNameIndexLocked(rec)
	for id := range rec.containerIDs {
		if e := s.byContainer[id]; e != nil && e.podUID == uid {
			delete(s.byContainer, id)
		}
	}
	delete(s.pods, uid)
}

// dropNameIndexLocked removes rec from the name index unless a newer pod has
// taken the name.
func (s *Store) dropNameIndexLocked(rec *record) {
	key := rec.pod.Namespace + "/" + rec.pod.Name
	if s.byPodName[key] == rec {
		delete(s.byPodName, key)
	}
}

func (s *Store) removeFromNodeLocked(node string, uid types.UID) {
	if node == "" {
		return
	}
	m := s.byNode[node]
	if m == nil {
		return
	}
	delete(m, uid)
	if len(m) == 0 {
		delete(s.byNode, node)
	}
}
