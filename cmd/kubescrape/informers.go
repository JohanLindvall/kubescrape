// SPDX-License-Identifier: MIT

package main

// Informer wiring: the handlers that fill the store and service index, the
// owner/namespace metadata informers, and freshness and watch-error reporting.

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/owners"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// typedHandler builds informer callbacks for payloads of type T, ignoring any
// other type and unwrapping a delete's tombstone.
func typedHandler[T any](note func(), upsert, del func(T)) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			note()
			if v, ok := obj.(T); ok {
				upsert(v)
			}
		},
		UpdateFunc: func(oldObj, obj any) {
			if !isResync(oldObj, obj) {
				note()
			}
			if v, ok := obj.(T); ok {
				upsert(v)
			}
		},
		DeleteFunc: func(obj any) {
			note()
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if v, ok := obj.(T); ok {
				del(v)
			}
		},
	}
}

// isResync reports a periodic resync: client-go replaying its own cache, not the
// watch delivering. Pointer identity is exact: a resync passes the cached object
// as both halves, while anything the API server sent is freshly decoded. The
// informers must deliver pointer types: == panics on a non-comparable one.
func isResync(oldObj, newObj any) bool { return oldObj == newObj }

// informerFreshness holds each informer's last-event time, published as
// kubescrape_informer_last_event_timestamp_seconds. It notices an established
// watch that silently stopped delivering, which the reachability probe
// (apiserver.go) cannot. A resync must not stamp it: resyncs continue through
// exactly that stall.
type informerFreshness struct {
	mu    sync.Mutex
	slots map[string]*atomic.Int64
}

// slot registers a resource and returns the stamp its handlers call per event.
func (f *informerFreshness) slot(resource string) func() {
	s := new(atomic.Int64)
	f.mu.Lock()
	if f.slots == nil {
		f.slots = map[string]*atomic.Int64{}
	}
	f.slots[resource] = s
	f.mu.Unlock()
	return func() { s.Store(time.Now().Unix()) }
}

// snapshot returns every registered resource's last event time, 0 before the first.
func (f *informerFreshness) snapshot() map[string]float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]float64, len(f.slots))
	for resource, s := range f.slots {
		out[resource] = float64(s.Load())
	}
	return out
}

// freshness is package-level because the informers are wired in three functions.
var freshness informerFreshness

// registerCoreInformers wires the pod and service informers into the store
// and the service index.
//
// The gates must be the handler REGISTRATIONS' HasSynced, never the informer's:
// that one flips once the initial LIST is drained, before our handlers have run,
// so /readyz would report 200 over a half-filled store.
//
// podsSynced closes with the pod gate, for a consumer that needs only that cache:
// waiting for every gate would let an unrelated informer stuck on RBAC block it.
func registerCoreInformers(factory informers.SharedInformerFactory, st *store.Store, svcIndex *services.Index) (gates []syncGate, podsSynced <-chan struct{}, err error) {
	podInformer := factory.Core().V1().Pods().Informer()
	if err := watchErrors(podInformer, "pods"); err != nil {
		return nil, nil, fmt.Errorf("pod watch error handler: %w", err)
	}
	podReg, err := podInformer.AddEventHandler(typedHandler(freshness.slot("pods"),
		func(pod *corev1.Pod) { st.UpsertPod(pod) },
		func(pod *corev1.Pod) { st.DeletePod(pod.UID) },
	))
	if err != nil {
		return nil, nil, fmt.Errorf("registering pod event handler: %w", err)
	}

	svcInformer := factory.Core().V1().Services().Informer()
	if err := watchErrors(svcInformer, "services"); err != nil {
		return nil, nil, fmt.Errorf("service watch error handler: %w", err)
	}
	svcReg, err := svcInformer.AddEventHandler(typedHandler(freshness.slot("services"),
		func(svc *corev1.Service) { svcIndex.Upsert(svc) },
		func(svc *corev1.Service) { svcIndex.Delete(svc.Namespace, svc.UID) },
	))
	if err != nil {
		return nil, nil, fmt.Errorf("registering service event handler: %w", err)
	}
	return []syncGate{{"pods", podReg.HasSynced}, {"services", svcReg.HasSynced}}, podReg.HasSyncedChecker().Done(), nil
}

// registerOwnerInformers wires a metadata-only informer per owner GVR,
// returning the listers the owner resolver reads and their sync gates.
func registerOwnerInformers(metaFactory metadatainformer.SharedInformerFactory, changes *owners.Changes) (map[schema.GroupVersionResource]cache.GenericLister, []syncGate, error) {
	listers := make(map[schema.GroupVersionResource]cache.GenericLister, len(owners.AllGVRs))
	var synced []syncGate
	for _, gvr := range owners.AllGVRs {
		inf := metaFactory.ForResource(gvr)
		if err := inf.Informer().SetTransform(stripManagedFields); err != nil {
			return nil, nil, fmt.Errorf("setting %s informer transform: %w", gvr.Resource, err)
		}
		if err := watchErrors(inf.Informer(), gvr.Resource); err != nil {
			return nil, nil, fmt.Errorf("%s watch error handler: %w", gvr.Resource, err)
		}
		// The resolver reads these through the listers, so the handler only
		// advances the change token behind the node-targets ETag memo.
		if _, err := inf.Informer().AddEventHandler(ownerChangeHandler(ownerTokenFor(gvr, changes), freshness.slot(gvr.Resource))); err != nil {
			return nil, nil, fmt.Errorf("%s change handler: %w", gvr.Resource, err)
		}
		listers[gvr] = inf.Lister()
		synced = append(synced, syncGate{gvr.Resource, inf.Informer().HasSynced})
	}
	return listers, synced, nil
}

// ownerTokenFor is the change token gvr's informer feeds, or nil (which accepts
// Bump) for Nodes: no targets derivation reads Node metadata, and routine node
// churn would lapse every node's targets memo. If a derivation ever reads it,
// this exclusion must go, or the memo serves a stale list.
func ownerTokenFor(gvr schema.GroupVersionResource, changes *owners.Changes) *owners.Changes {
	if gvr == owners.NodeGVR {
		return nil
	}
	return changes
}

// ownerChangeHandler bumps the owner change token only when something the
// resolver serves changed. Not on resourceVersion: status-only writes (node
// heartbeats, rollouts) change it constantly, and every node's memo shares the
// token, so none would ever validate.
//
// The UID counts because an owner recreated under its old name within a relist
// gap arrives as an update, and the owner references because re-adopting a
// ReplicaSet changes its pods' chain while nothing else bumps.
func ownerChangeHandler(changes *owners.Changes, note func()) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { note(); changes.Bump() },
		UpdateFunc: func(oldObj, newObj any) {
			// Before the shortcut below: an update that bumps no token is
			// still the watch delivering.
			if !isResync(oldObj, newObj) {
				note()
			}
			o, okOld := oldObj.(*metav1.PartialObjectMetadata)
			n, okNew := newObj.(*metav1.PartialObjectMetadata)
			// Raw maps: filtering annotations on every event would cost more
			// than the spare bump it saves.
			if okOld && okNew &&
				o.UID == n.UID &&
				maps.Equal(o.Labels, n.Labels) &&
				maps.Equal(o.Annotations, n.Annotations) &&
				owners.SameServedRefs(o.OwnerReferences, n.OwnerReferences) {
				return
			}
			changes.Bump()
		},
		DeleteFunc: func(any) { note(); changes.Bump() },
	}
}

// watchErrors installs a watch-error handler that counts before delegating to
// client-go's default. It must be called before the informer is started.
//
// Readiness latches at the initial sync, so without this a list/watch that breaks
// later (revoked RBAC, a deleted CRD) shows only as a klog line while the served
// cache goes stale. An unreachable server is not reliably reported here; the probe
// in apiserver.go covers that.
func watchErrors(inf cache.SharedInformer, resource string) error {
	return inf.SetWatchErrorHandlerWithContext(func(ctx context.Context, r *cache.Reflector, err error) {
		obs.InformerWatchErrors.WithLabelValues(resource).Inc()
		cache.DefaultWatchErrorHandler(ctx, r, err)
	})
}
