// SPDX-License-Identifier: MIT

// Package owners resolves related-object metadata for pods from
// metadata-only informer caches: the full ownership chain
// (Pod -> ReplicaSet -> Deployment, Pod -> Job -> CronJob, and the
// direct-owner kinds Pod -> StatefulSet / DaemonSet) including the owners'
// labels and annotations, and the metadata of the pod's namespace.
package owners

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/cache"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// GVRs whose metadata the resolver consumes.
var (
	ReplicaSetGVR  = appsv1.SchemeGroupVersion.WithResource("replicasets")
	DeploymentGVR  = appsv1.SchemeGroupVersion.WithResource("deployments")
	StatefulSetGVR = appsv1.SchemeGroupVersion.WithResource("statefulsets")
	DaemonSetGVR   = appsv1.SchemeGroupVersion.WithResource("daemonsets")
	JobGVR         = batchv1.SchemeGroupVersion.WithResource("jobs")
	CronJobGVR     = batchv1.SchemeGroupVersion.WithResource("cronjobs")
	NamespaceGVR   = corev1.SchemeGroupVersion.WithResource("namespaces")
	NodeGVR        = corev1.SchemeGroupVersion.WithResource("nodes")
)

// ownerKindRow is one owner-reference kind the resolver can enrich. Matching
// ignores the reference's version: a v1beta1 ReplicaSet is cached by the same
// metadata informer.
type ownerKindRow struct {
	group string
	kind  string
	gvr   schema.GroupVersionResource
	// follow marks kinds whose own owners belong in the chain
	// (ReplicaSet -> Deployment, Job -> CronJob).
	follow bool
}

// ownerKinds is every owner kind the resolver enriches. A new row also needs a
// rule in BOTH ClusterRoles (deploy/kubernetes.yaml and
// charts/kubescrape/templates/service.yaml) and an entry in
// internal/agent/attrs's kindTable: without the rule that informer's LIST gets
// a 403 forever, caches never sync and /readyz stays 503.
var ownerKinds = []ownerKindRow{
	{appsv1.GroupName, "ReplicaSet", ReplicaSetGVR, true},
	{appsv1.GroupName, "Deployment", DeploymentGVR, false},
	{appsv1.GroupName, "StatefulSet", StatefulSetGVR, false},
	{appsv1.GroupName, "DaemonSet", DaemonSetGVR, false},
	{batchv1.GroupName, "Job", JobGVR, true},
	{batchv1.GroupName, "CronJob", CronJobGVR, false},
}

// AllGVRs lists every resource main wires a metadata informer for: the owner
// kinds, then Namespace and Node (never matched as owners). Keep the order
// stable.
var AllGVRs = func() []schema.GroupVersionResource {
	out := make([]schema.GroupVersionResource, 0, len(ownerKinds)+2)
	for _, k := range ownerKinds {
		out = append(out, k.gvr)
	}
	return append(out, NamespaceGVR, NodeGVR)
}()

// getFunc fetches cached metadata for an object, nil if unknown. namespace is
// empty for cluster-scoped resources.
type getFunc func(gvr schema.GroupVersionResource, namespace, name string) *metav1.PartialObjectMetadata

// Resolver resolves pod owner chains and namespace metadata.
type Resolver struct {
	get getFunc
	// warnDedupe and debugDedupe throttle the per-object failure log; nil means
	// count without logging. Two tables, because a full table suppresses new
	// keys: ordinary not_found chatter must not silence the RBAC-shaped
	// warnings.
	warnDedupe  *logdedupe.Table
	debugDedupe *logdedupe.Table
	// capThrottle throttles the MaxOwners line; see ownersCapWarnEvery.
	capThrottle logdedupe.Throttle
	// log is the failure logger; nil means slog.Default().
	log *slog.Logger
}

// resolveWarnEvery bounds how often one object may log a failed metadata read.
// The conditions are states, re-noticed per reference per request; the counter
// carries the rate.
const resolveWarnEvery = 5 * time.Minute

// maxResolveWarnKeys bounds each throttle table; keys are (kind, reason,
// object), so an empty owner informer would mint one per workload.
const maxResolveWarnKeys = 512

// MaxOwners bounds how many entries one pod's resolved owner chain may carry.
// Kubernetes does not bound ownerReferences, and every resolved owner adds its
// labels and annotations to a pod document that is re-marshalled on each agent
// poll: a tenant pointing pods at 100 fat ReplicaSets makes ~25 MB per pod.
//
// A Kubernetes-managed pod needs 2 (its controller and that controller's
// parent); the rest is room for garbage-collection references. Refusals are
// counted (reason="owners_capped"), logged, and served as
// kubemeta.Pod.OwnersOmitted.
const MaxOwners = 8

// ownersCapWarnEvery throttles the cap's log line. The throttle is keyless: a
// tenant controls how many pods trip the cap, so keyed entries would fill
// warnDedupe and suppress the RBAC-shaped warnings.
const ownersCapWarnEvery = 5 * time.Minute

// Changes is the change token for the owner and namespace metadata a Resolver
// reads from informer caches. Whoever registers the informers calls Bump on
// every event; whoever holds a derived answer compares Generation. Bump AFTER
// the informer has applied the event, and load Generation BEFORE reading what
// it describes, or a stale answer is kept.
//
// Node events are deliberately not fed into it (cmd/kubescrape's
// ownerTokenFor): no targets derivation reads Node metadata. A consumer that
// derives from Resolver.Node needs its own token.
//
// A nil *Changes accepts Bump and always reports 0, which looks like a source
// that never changes; callers must check that every source is wired before
// trusting the token.
type Changes struct{ gen atomic.Uint64 }

// Bump records that owner or namespace metadata changed.
func (c *Changes) Bump() {
	if c != nil {
		c.gen.Add(1)
	}
}

// Generation is the current token. Zero from a nil receiver.
func (c *Changes) Generation() uint64 {
	if c == nil {
		return 0
	}
	return c.gen.Load()
}

// NewFromListers builds a Resolver backed by metadata informer listers,
// keyed by resource.
func NewFromListers(listers map[schema.GroupVersionResource]cache.GenericLister) *Resolver {
	r := &Resolver{
		warnDedupe:  logdedupe.New(maxResolveWarnKeys, resolveWarnEvery),
		debugDedupe: logdedupe.New(maxResolveWarnKeys, resolveWarnEvery),
	}
	r.get = func(gvr schema.GroupVersionResource, namespace, name string) *metav1.PartialObjectMetadata {
		lister := listers[gvr]
		if lister == nil {
			// A wiring bug: main started no informer for this kind.
			r.report(gvr, namespace, name, reasonNoInformer, nil)
			return nil
		}
		var obj any
		var err error
		if namespace == "" {
			obj, err = lister.Get(name)
		} else {
			obj, err = lister.ByNamespace(namespace).Get(name)
		}
		if err != nil {
			// NotFound is ordinary (a deleted owner under a pod tombstone, a
			// cache still filling). Anything else is a broken cache, such as a
			// revoked RBAC rule.
			if apierrors.IsNotFound(err) {
				r.report(gvr, namespace, name, reasonNotFound, nil)
			} else {
				r.report(gvr, namespace, name, reasonListerError, err)
			}
			return nil
		}
		m, ok := obj.(*metav1.PartialObjectMetadata)
		if !ok {
			// A wiring bug: the informer was built for another type.
			r.report(gvr, namespace, name, reasonWrongType, nil)
			return nil
		}
		return m
	}
	return r
}

// The reason label values of kubescrape_owner_resolve_failures_total. obs's
// help text enumerates them; keep the two in step.
const (
	reasonNotFound      = "not_found"
	reasonListerError   = "lister_error"
	reasonNoInformer    = "no_informer"
	reasonWrongType     = "wrong_type"
	reasonBadAPIVersion = "bad_api_version"
	reasonUIDMismatch   = "uid_mismatch"
	reasonOwnersCapped  = "owners_capped"
)

// report counts one failed metadata read and names the object in a throttled
// log line: Warn for the wiring and RBAC reasons, Debug for the ordinary ones.
// The kind label comes from the GVR, never from the reference, so its
// cardinality is bounded by AllGVRs.
func (r *Resolver) report(gvr schema.GroupVersionResource, namespace, name, reason string, err error) {
	r.reportObj(gvrKind(gvr), namespace, name, reason, err)
}

// reportObj is report for a failure that happens before a GVR exists. kind must
// come from knownKind, to keep the metric label bounded.
func (r *Resolver) reportObj(kind, namespace, name, reason string, err error) {
	obs.OwnerResolveFailures.WithLabelValues(kind, reason).Inc()

	warn := reason == reasonListerError || reason == reasonNoInformer || reason == reasonWrongType
	log := r.log
	if log == nil {
		log = slog.Default()
	}
	// Check the level before the throttle: a line the handler drops must not
	// take a dedupe slot, nor build the args below.
	if !warn && !log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	table := r.debugDedupe
	if warn {
		table = r.warnDedupe
	}
	if table == nil {
		return
	}
	allow, saturated := table.Allow(kind + "\x00" + reason + "\x00" + namespace + "/" + name)
	if !allow && !saturated {
		return
	}
	if saturated {
		table := "debug"
		if warn {
			table = "warn"
		}
		log.Warn("owner-metadata dedupe table is full; further distinct objects are suppressed",
			"table", table, "count", maxResolveWarnKeys)
	}
	if !allow {
		return
	}
	args := []any{"kind", kind, "reason", reason, "namespace", namespace, "name", name,
		"note", "the pod is still served, with the bare owner reference and no owner labels or annotations; " +
			"service.name and the workload labels derived from it are degraded until this resolves. Further " +
			"reports for this object are suppressed for " + resolveWarnEvery.String()}
	if err != nil {
		args = append(args, "error", err)
	}
	if warn {
		log.Warn("reading an owner's cached metadata failed", args...)
		return
	}
	log.Debug("an owner's cached metadata was not available", args...)
}

// gvrKind names the Kind behind a watched resource, for the metric's kind
// label.
func gvrKind(gvr schema.GroupVersionResource) string {
	for i := range ownerKinds {
		if ownerKinds[i].gvr == gvr {
			return ownerKinds[i].kind
		}
	}
	switch gvr {
	case NamespaceGVR:
		return "Namespace"
	case NodeGVR:
		return "Node"
	}
	return "unknown"
}

// Resolve returns the owner chain for an object in namespace with the given
// direct owner references, and how many entries MaxOwners refused. Direct
// owners always appear; ReplicaSets and Jobs are followed to their own owners.
// Owners of watched kinds carry their labels and annotations.
//
// The chain keeps the references' own order, so the served ETag is stable. The
// caller must put the second value on kubemeta.Pod.OwnersOmitted, so that a
// truncated chain does not read as a complete one.
//
// Past the cap a reference is only counted, as owners_capped: no lister read,
// no other failure reason, and no growth of the dedup set, so the work stays
// bounded however many references a tenant writes. A refused UID that repeats
// is therefore counted each time, making omitted an upper bound.
func (r *Resolver) Resolve(namespace string, refs []metav1.OwnerReference) ([]kubemeta.Owner, int) {
	if len(refs) == 0 {
		return nil, 0
	}
	capacity := min(len(refs)+1, MaxOwners)
	out := make([]kubemeta.Owner, 0, capacity)
	// Only served owners are inserted, so the set is bounded by the chain.
	seen := make(map[string]struct{}, capacity)
	omitted := 0
	// capped tallies refused references by knownKind.
	var capped []kindCount
	// top marks one of the pod's own references; only those have their parents
	// followed.
	var add func(ref metav1.OwnerReference, top bool)
	add = func(ref metav1.OwnerReference, top bool) {
		if _, ok := seen[string(ref.UID)]; ok {
			return
		}
		if len(out) >= MaxOwners {
			// Counted and logged after the walk: thousands of references must
			// not cost thousands of counter lookups or log lines.
			capped = tally(capped, knownKind(ref.Kind))
			omitted++
			return
		}
		seen[string(ref.UID)] = struct{}{}
		owner := servedRefOf(ref).owner()
		if row := r.ownerRow(ref); row != nil {
			gvr := row.gvr
			// The cache is keyed by namespace+name. Check the UID so that an
			// owner recreated under the same name does not lend its metadata to
			// the old reference.
			m := r.get(gvr, namespace, ref.Name)
			if m != nil && ref.UID != "" && ref.UID != m.UID {
				r.report(gvr, namespace, ref.Name, reasonUIDMismatch, nil)
			} else if m != nil {
				// CopyOwnerMeta, not CopyMeta: an owner's labels need bounding
				// too, since they ride on every pod naming it.
				owner.Labels, owner.Annotations = kubemeta.CopyOwnerMeta(m.Labels, m.Annotations)
				r.countAnnotationsOmitted(gvrKind(gvr), owner.Annotations)
				if kubemeta.LabelsOmitted(owner.Annotations) {
					obs.MetadataLabelsOmitted.WithLabelValues(gvrKind(gvr)).Inc()
				}
				out = append(out, owner)
				if top && row.follow {
					for _, parent := range m.OwnerReferences {
						add(parent, false)
					}
				}
				return
			}
		}
		out = append(out, owner)
	}
	for _, ref := range refs {
		add(ref, true)
	}
	for _, c := range capped {
		obs.OwnerResolveFailures.WithLabelValues(c.kind, reasonOwnersCapped).Add(float64(c.n))
	}
	if omitted > 0 {
		r.reportOwnersCapped(namespace, refs, len(out), omitted)
	}
	return out, omitted
}

// kindCount is the number of refused references of one kind.
type kindCount struct {
	kind string
	n    int
}

func tally(counts []kindCount, kind string) []kindCount {
	for i := range counts {
		if counts[i].kind == kind {
			counts[i].n++
			return counts
		}
	}
	return append(counts, kindCount{kind: kind, n: 1})
}

// reportOwnersCapped logs one MaxOwners refusal, naming the first reference:
// usually the controller, the object an operator can look up.
func (r *Resolver) reportOwnersCapped(namespace string, refs []metav1.OwnerReference, served, omitted int) {
	if !r.capThrottle.Allow(ownersCapWarnEvery) {
		return
	}
	log := r.log
	if log == nil {
		log = slog.Default()
	}
	log.Warn("an object names more owners than the resolver serves; the chain is truncated",
		"namespace", namespace, "refs", len(refs), "firstRef", knownKind(refs[0].Kind)+"/"+refs[0].Name,
		"served", served, "omitted", omitted, "limit", MaxOwners,
		"note", "every ScrapeTarget embeds the whole pod document and each resolved owner adds its labels and "+
			"annotations to it, so an unbounded ownerReferences list is an unbounded response; the served "+
			"document says so through kubemeta.Pod.OwnersOmitted. Further reports are suppressed for "+
			ownersCapWarnEvery.String())
}

// countAnnotationsOmitted counts an object whose annotations were cut by
// kubemeta's budget. pkg/kubemeta cannot count it: it must not import
// internal/obs.
func (r *Resolver) countAnnotationsOmitted(kind string, annotations map[string]string) {
	if kubemeta.AnnotationsOmitted(annotations) {
		obs.MetadataAnnotationsOmitted.WithLabelValues(kind).Inc()
	}
}

// Namespace returns the metadata of a namespace, or nil if unknown.
func (r *Resolver) Namespace(name string) *kubemeta.ObjectMeta {
	return r.clusterScoped(NamespaceGVR, name)
}

// Node returns the metadata of a node, or nil if unknown.
func (r *Resolver) Node(name string) *kubemeta.ObjectMeta {
	return r.clusterScoped(NodeGVR, name)
}

func (r *Resolver) clusterScoped(gvr schema.GroupVersionResource, name string) *kubemeta.ObjectMeta {
	m := r.get(gvr, "", name)
	if m == nil {
		return nil
	}
	labels, annotations := kubemeta.CopyMeta(m.Labels, m.Annotations)
	r.countAnnotationsOmitted(gvrKind(gvr), annotations)
	return &kubemeta.ObjectMeta{
		UID:         string(m.UID),
		Labels:      labels,
		Annotations: annotations,
	}
}

// ownerKind resolves an owner reference against ownerKinds. A nil row with a
// nil error is a kind the service does not watch; an error is an apiVersion
// that does not parse.
func ownerKind(ref metav1.OwnerReference) (*ownerKindRow, error) {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return nil, err
	}
	for i := range ownerKinds {
		if gv.Group == ownerKinds[i].group && ref.Kind == ownerKinds[i].kind {
			return &ownerKinds[i], nil
		}
	}
	return nil, nil
}

// ownerRow is ownerKind with an unparseable apiVersion counted as
// bad_api_version. Call it once per reference, or one is counted twice.
func (r *Resolver) ownerRow(ref metav1.OwnerReference) *ownerKindRow {
	k, err := ownerKind(ref)
	if err != nil {
		r.reportObj(knownKind(ref.Kind), "", ref.Name, reasonBadAPIVersion, err)
		return nil
	}
	return k
}

// servedRef holds the fields of an owner reference that Resolve serves. Resolve
// builds from it and SameServedRefs compares through it, so the change token
// cannot drift from the response. APIVersion also decides ownerRow's match.
type servedRef struct {
	apiVersion, kind, name, uid string
	controller                  bool
}

func servedRefOf(ref metav1.OwnerReference) servedRef {
	return servedRef{
		apiVersion: ref.APIVersion,
		kind:       ref.Kind,
		name:       ref.Name,
		uid:        string(ref.UID),
		controller: ref.Controller != nil && *ref.Controller,
	}
}

// owner is the served Owner for the reference, before any cached metadata is
// attached.
func (s servedRef) owner() kubemeta.Owner {
	return kubemeta.Owner{
		APIVersion: s.apiVersion,
		Kind:       s.kind,
		Name:       s.name,
		UID:        s.uid,
		Controller: s.controller,
	}
}

// SameServedRefs reports whether two owner-reference lists are identical, in
// order, on the fields Resolve serves. A difference changes the chain of every
// dependent pod. BlockOwnerDeletion is not compared: it is not served, and the
// garbage collector rewriting it must not invalidate the node-targets memos.
func SameServedRefs(a, b []metav1.OwnerReference) bool {
	return slices.EqualFunc(a, b, func(x, y metav1.OwnerReference) bool {
		return servedRefOf(x) == servedRefOf(y)
	})
}

// knownKind maps a reference's Kind to a watched kind or "unknown", so that CRD
// kinds cannot mint metric label values.
func knownKind(kind string) string {
	for i := range ownerKinds {
		if ownerKinds[i].kind == kind {
			return kind
		}
	}
	return "unknown"
}
