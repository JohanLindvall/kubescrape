// SPDX-License-Identifier: MIT

// Package services maintains an in-memory index of Services so pods can be
// matched against the Services that select them (for service-annotation
// based scrape discovery).
package services

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Service is the subset of a Kubernetes Service needed for scrape discovery.
// Instances are immutable once published; do not mutate them.
type Service struct {
	Name        string
	Namespace   string
	UID         string
	Labels      map[string]string
	Annotations map[string]string
	Selector    map[string]string
	Ports       []Port
	// resourceVersion lets Upsert recognise a re-delivery that changes nothing.
	// Not served.
	resourceVersion string
}

// Port is one service port with its target-port mapping.
type Port struct {
	Name string
	Port int32
	// Protocol is TCP, UDP or SCTP; empty means TCP.
	Protocol string
	// TargetPortName is set when targetPort references a named container
	// port; otherwise TargetPortNum holds the numeric target port (0 means
	// unset, in which case the target port equals Port).
	TargetPortName string
	TargetPortNum  int32
}

// Index is safe for concurrent use.
type Index struct {
	mu          sync.RWMutex
	byNamespace map[string]map[types.UID]*Service
	// byName maps "namespace/name" to the UID holding it, so Upsert can see a
	// name reused by a recreated Service.
	byName map[string]types.UID
	// gen changes on every mutation, so that consumers can hold what they
	// derive from the index until it changes.
	gen atomic.Uint64
	// nameReused counts Services that arrived under a namespace/name a
	// different UID still held, i.e. a missed delete; see Upsert.
	nameReused atomic.Int64
	// reads counts locked reads; see Reads.
	reads atomic.Int64

	// sortMu guards the InNamespaces memo. It is never held together with mu.
	sortMu sync.Mutex
	// sorted memoises InNamespaces' name-sorted lists, valid for sortedGen and
	// cleared whole on any change. A nil entry records that the namespace has
	// no Services; without it an empty namespace would rebuild on every
	// request.
	sorted    map[string][]*Service
	sortedGen uint64
}

// Generation changes whenever the indexed services change. It is a token to
// compare for equality, not a count.
func (ix *Index) Generation() uint64 { return ix.gen.Load() }

// NameReuses counts Services that arrived under a namespace/name a different
// UID still held. Published through obs.RegisterStoreAnomalies.
func (ix *Index) NameReuses() int64 { return ix.nameReused.Load() }

// Reads counts locked reads of the index, so that tests can pin the read
// pattern: one per targets request, not one per pod.
func (ix *Index) Reads() int64 { return ix.reads.Load() }

// NewIndex creates an empty index.
func NewIndex() *Index {
	return &Index{
		byNamespace: make(map[string]map[types.UID]*Service),
		byName:      make(map[string]types.UID),
	}
}

// Upsert records the current state of a service.
func (ix *Index) Upsert(svc *corev1.Service) {
	// Probe BEFORE converting: a resync re-delivers every Service, and
	// converting would allocate a copy to discard and count the omitted
	// annotations again.
	if ix.resyncNoOp(svc) {
		return
	}
	// CopyMeta filters the annotations, which reach the unauthenticated
	// node-targets route; kubectl's last-applied-configuration must not.
	labels, annotations := kubemeta.CopyMeta(svc.Labels, svc.Annotations)
	// Counted here, once per informer event, because kubemeta must not import
	// internal/obs.
	if kubemeta.AnnotationsOmitted(annotations) {
		obs.MetadataAnnotationsOmitted.WithLabelValues("Service").Inc()
	}
	// A plain copy: the selector is matching input, so the annotation filter
	// must not apply. An ExternalName Service has no endpoints: Kubernetes ignores
	// its selector, which the API server keeps when a Service changes to that type.
	var selector map[string]string
	if len(svc.Spec.Selector) > 0 && svc.Spec.Type != corev1.ServiceTypeExternalName {
		selector = maps.Clone(svc.Spec.Selector)
	}
	rec := &Service{
		Name:            svc.Name,
		Namespace:       svc.Namespace,
		UID:             string(svc.UID),
		Labels:          labels,
		Annotations:     annotations,
		Selector:        selector,
		resourceVersion: svc.ResourceVersion,
	}
	for _, p := range svc.Spec.Ports {
		port := Port{Name: p.Name, Port: p.Port, Protocol: string(p.Protocol)}
		switch p.TargetPort.Type {
		case intstr.String:
			port.TargetPortName = p.TargetPort.StrVal
		case intstr.Int:
			port.TargetPortNum = p.TargetPort.IntVal
		}
		rec.Ports = append(rec.Ports, port)
	}

	ix.mu.Lock()
	defer ix.mu.Unlock()
	m := ix.byNamespace[svc.Namespace]
	// Re-checked, since the probe dropped its lock.
	if unchangedLocked(m[svc.UID], svc) {
		return
	}
	ix.gen.Add(1)
	if m == nil {
		m = make(map[types.UID]*Service)
		ix.byNamespace[svc.Namespace] = m
	}
	// A name held by a DIFFERENT UID means the old Service is gone but its
	// delete never arrived: a delete and recreate inside a relist gap is
	// delivered as an update with a new UID. Drop the old record, or it keeps
	// matching pods and yielding targets until restart. store.UpsertPod does
	// the same.
	nameKey := svc.Namespace + "/" + svc.Name
	if prev, ok := ix.byName[nameKey]; ok && prev != svc.UID {
		// Counted, not logged: this runs under the write lock.
		ix.nameReused.Add(1)
		delete(m, prev)
	}
	ix.byName[nameKey] = svc.UID
	m[svc.UID] = rec
}

// resyncNoOp reports whether the index already holds this delivery's
// resourceVersion.
func (ix *Index) resyncNoOp(svc *corev1.Service) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return unchangedLocked(ix.byNamespace[svc.Namespace][svc.UID], svc)
}

// unchangedLocked reports whether the record already holds this delivery's
// resourceVersion. Such a re-delivery must not move the change token, or every
// informer resync would rebuild the server's monitor→Service cross product. An
// empty resourceVersion (hand-built objects) counts as changed.
func unchangedLocked(cur *Service, svc *corev1.Service) bool {
	return cur != nil && svc.ResourceVersion != "" && cur.resourceVersion == svc.ResourceVersion
}

func (ix *Index) Delete(namespace string, uid types.UID) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	m := ix.byNamespace[namespace]
	if m == nil {
		return
	}
	svc, ok := m[uid]
	if !ok {
		// Do not move the change token: nothing changed. This happens when
		// Upsert's name-reuse guard already removed the Service.
		return
	}
	ix.gen.Add(1)
	// Only if this UID still holds the name: a late delete must not unindex the
	// recreated Service.
	nameKey := namespace + "/" + svc.Name
	if cur, ok := ix.byName[nameKey]; ok && cur == uid {
		delete(ix.byName, nameKey)
	}
	delete(m, uid)
	if len(m) == 0 {
		delete(ix.byNamespace, namespace)
	}
}

// All returns the services in the given namespaces (nil = every namespace),
// each once, in first-occurrence order of the namespaces.
func (ix *Index) All(namespaces []string) []*Service {
	ix.reads.Add(1)
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []*Service
	appendNS := func(ns string) {
		for _, svc := range ix.byNamespace[ns] {
			out = append(out, svc)
		}
	}
	if namespaces == nil {
		for ns := range ix.byNamespace {
			appendNS(ns)
		}
		return out
	}
	if len(namespaces) == 1 {
		// The common case must not pay for the map.
		appendNS(namespaces[0])
		return out
	}
	// A ServiceMonitor's matchNames may repeat an entry; without this check its
	// Services would be returned, and scraped for, again. The order is kept
	// because the caller derives the merged relabel chain from it.
	seen := make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if _, dup := seen[ns]; dup {
			continue
		}
		seen[ns] = struct{}{}
		appendNS(ns)
	}
	return out
}

// InNamespaces returns the services of each named namespace, sorted by name so
// that the Service a URL-deduped target is attributed to is deterministic.
// Absent namespaces are missing from the result. Match pods by taking one
// snapshot and filtering it with Service.Selects.
//
// The lists are memoised and SHARED with concurrent callers: never sort, append
// to or modify them.
//
// gen is read BEFORE the data. The other order could stamp stale data with a
// fresh gen and keep serving a Service that is gone.
func (ix *Index) InNamespaces(namespaces []string) map[string][]*Service {
	gen := ix.gen.Load()

	out := make(map[string][]*Service, len(namespaces))
	var missing []string
	usable := true

	ix.sortMu.Lock()
	switch {
	case gen > ix.sortedGen:
		clear(ix.sorted)
		ix.sortedGen = gen
	case gen < ix.sortedGen:
		// A concurrent caller has seen a newer generation. Build without the
		// memo rather than moving sortedGen backwards.
		usable = false
	}
	if usable {
		for _, ns := range namespaces {
			list, ok := ix.sorted[ns]
			if !ok {
				missing = append(missing, ns)
				continue
			}
			if list != nil {
				out[ns] = list
			}
		}
	} else {
		missing = namespaces
	}
	ix.sortMu.Unlock()

	if len(missing) == 0 {
		return out
	}

	built := make([][]*Service, len(missing))
	ix.reads.Add(1)
	ix.mu.RLock()
	for i, ns := range missing {
		if out[ns] != nil {
			// A namespace named twice. Record its list again: a hole here would
			// be memoised below as an empty namespace.
			built[i] = out[ns]
			continue
		}
		m := ix.byNamespace[ns]
		if len(m) == 0 {
			continue // a nil entry: remembered below as a fact, not as a miss
		}
		list := make([]*Service, 0, len(m))
		for _, svc := range m {
			list = append(list, svc)
		}
		if len(list) > 1 {
			slices.SortFunc(list, func(a, b *Service) int { return cmp.Compare(a.Name, b.Name) })
		}
		built[i] = list
		out[ns] = list
	}
	ix.mu.RUnlock()

	if !usable {
		return out
	}
	ix.sortMu.Lock()
	// Only if the memo still describes the generation we built against.
	if ix.sortedGen == gen {
		if ix.sorted == nil {
			ix.sorted = make(map[string][]*Service, len(built))
		}
		for i, ns := range missing {
			ix.sorted[ns] = built[i]
		}
	}
	ix.sortMu.Unlock()
	return out
}

// Selects reports whether this Service's selector matches a pod's labels. A
// Service without a selector never matches: its endpoints are not derived from
// pods.
func (s *Service) Selects(podLabels map[string]string) bool {
	if len(s.Selector) == 0 {
		return false
	}
	return selects(s.Selector, podLabels)
}

func selects(selector, labels map[string]string) bool {
	for k, v := range selector {
		// The key must be PRESENT: comparing labels[k] alone would let an empty
		// value match pods lacking the label.
		got, ok := labels[k]
		if !ok || got != v {
			return false
		}
	}
	return true
}
