// SPDX-License-Identifier: MIT

// Package attrs maps kubescrape metadata onto OpenTelemetry resource
// attributes, following the k8s semantic conventions (and the
// k8sattributes-processor conventions for labels).
package attrs

import (
	"maps"
	"slices"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// kindTable enumerates the Kubernetes kinds this package maps to attributes.
// TestKindTableCoversOwnerResolver checks it against internal/owners.AllGVRs.
//
// workload is false for ReplicaSet, whose Deployment is the workload, and for Node,
// whose owner reference (static pods) is placement.
var kindTable = map[string]struct {
	attr     string // the k8s.<kind>.name resource attribute
	workload bool   // ServiceName derives from owners of this kind
}{
	"ReplicaSet":  {attr: "k8s.replicaset.name"},
	"Deployment":  {attr: "k8s.deployment.name", workload: true},
	"StatefulSet": {attr: "k8s.statefulset.name", workload: true},
	"DaemonSet":   {attr: "k8s.daemonset.name", workload: true},
	"Job":         {attr: "k8s.job.name", workload: true},
	"CronJob":     {attr: "k8s.cronjob.name", workload: true},
	"Node":        {attr: "k8s.node.name"},
}

// ServiceName derives the OTLP service.name for a pod: the name of its workload
// owner, falling back to the pod name.
func ServiceName(pod kubemeta.Pod) string {
	name := pod.Name
	for _, o := range pod.Owners {
		if e, ok := kindTable[o.Kind]; ok && e.workload {
			name = o.Name
		}
	}
	return name
}

// KindAttribute maps a Kubernetes kind to its k8s.<kind>.name resource attribute;
// ok is false for a kind without one.
func KindAttribute(kind string) (string, bool) {
	e, ok := kindTable[kind]
	return e.attr, ok
}

// Pod sets the pod-level resource attributes. Empty fields are omitted: an empty
// k8s.namespace.name would still take part in routing and series identity.
func Pod(res pcommon.Resource, pod kubemeta.Pod) {
	a := res.Attributes()
	if pod.Namespace != "" {
		a.PutStr("k8s.namespace.name", pod.Namespace)
	}
	if pod.Name != "" {
		a.PutStr("k8s.pod.name", pod.Name)
	}
	if pod.UID != "" {
		a.PutStr("k8s.pod.uid", pod.UID)
	}
	if pod.NodeName != "" {
		a.PutStr("k8s.node.name", pod.NodeName)
	}
	if pod.PodIP != "" {
		a.PutStr("k8s.pod.ip", pod.PodIP)
	}

	for _, o := range pod.Owners {
		if attr, ok := KindAttribute(o.Kind); ok {
			a.PutStr(attr, o.Name)
		}
	}
	if name := ServiceName(pod); name != "" {
		a.PutStr("service.name", name)
	}

	var nsLabels map[string]string
	if pod.NamespaceMetadata != nil {
		nsLabels = pod.NamespaceMetadata.Labels
	}
	if len(pod.Labels)+len(nsLabels) > bulkLabelThreshold {
		putLabelsBulk(a, pod.Labels, nsLabels)
		return
	}
	for k, v := range pod.Labels {
		a.PutStr(prefixedKey(podLabelKeys, podLabelPrefix, k), v)
	}
	for k, v := range nsLabels {
		a.PutStr(prefixedKey(nsLabelKeys, nsLabelPrefix, k), v)
	}
}

// bulkLabelThreshold is the attribute count above which Pod and Merge write in one
// linear pass. PutStr scans the map for the key first, so n labels cost O(n²), and
// the label count is tenant-authored: at 40k labels one resource took 7 s. Below
// the threshold the loop allocates less (TestBuildAllocationBudget).
const bulkLabelThreshold = 64

// putLabelsBulk writes the prefixed pod and namespace labels into a, with the
// result of the PutStr loop but in linear time.
//
// Two differences are harmless here: attribute order is random, and a key the
// resource carried twice collapses to its last value.
func putLabelsBulk(a pcommon.Map, podLabels, nsLabels map[string]string) {
	raw := a.AsRaw()
	for k, v := range podLabels {
		raw[prefixedKey(podLabelKeys, podLabelPrefix, k)] = v
	}
	for k, v := range nsLabels {
		raw[prefixedKey(nsLabelKeys, nsLabelPrefix, k)] = v
	}
	// FromRaw fails only on a value type AsRaw never produces.
	_ = a.FromRaw(raw)
}

// The prefixed key of each label is memoized, to save an allocation per label per
// resource. The cache evicts, so label keys minted from data cannot grow it without
// bound.
const (
	podLabelPrefix = "k8s.pod.label."
	nsLabelPrefix  = "k8s.namespace.label."
	maxLabelKeys   = 4096
)

var (
	podLabelKeys = newGenCache[string](maxLabelKeys)
	nsLabelKeys  = newGenCache[string](maxLabelKeys)
)

func prefixedKey(c *genCache[string], prefix, key string) string {
	if full, ok := c.load(key); ok {
		return full
	}
	full := prefix + key
	c.store(key, full)
	return full
}

// Container adds the container-level resource attributes on top of Pod's. Empty
// fields are omitted, as in Pod.
func Container(res pcommon.Resource, c kubemeta.Container) {
	a := res.Attributes()
	if c.Name != "" {
		a.PutStr("k8s.container.name", c.Name)
	}
	if c.ID != "" {
		a.PutStr("container.id", c.ID)
	}
	if c.Image != "" {
		a.PutStr("container.image.name", c.Image)
	}
	if c.RestartCount > 0 {
		a.PutInt("k8s.container.restart_count", int64(c.RestartCount))
	}
}

// Service adds attributes identifying the Service a scrape target was discovered
// through. Empty fields are omitted, as in Pod.
func Service(res pcommon.Resource, svc *kubemeta.Service) {
	if svc == nil {
		return
	}
	a := res.Attributes()
	if svc.Name != "" {
		a.PutStr("k8s.service.name", svc.Name)
	}
	if svc.UID != "" {
		a.PutStr("k8s.service.uid", svc.UID)
	}
}

// Identity sets service.namespace and service.instance.id, from which a Prometheus
// backend derives job and instance. It reads the attributes already on the
// resource and never overwrites either one, so a template wins.
//
// service.instance.id falls back in order: container.id, pod.uid[/container],
// namespace/pod[/container], node.name.
func Identity(res pcommon.Resource) {
	a := res.Attributes()
	get := func(k string) string {
		if v, ok := a.Get(k); ok {
			return v.AsString()
		}
		return ""
	}
	ns := get("k8s.namespace.name")
	if ns != "" {
		if _, ok := a.Get("service.namespace"); !ok {
			a.PutStr("service.namespace", ns)
		}
	}
	if _, ok := a.Get("service.instance.id"); ok {
		return
	}
	pod, container := get("k8s.pod.name"), get("k8s.container.name")
	uid, cid, node := get("k8s.pod.uid"), get("container.id"), get("k8s.node.name")
	var inst string
	switch {
	case cid != "":
		inst = cid
	case uid != "" && container != "":
		inst = uid + "/" + container
	case uid != "":
		inst = uid
	case ns != "" && pod != "" && container != "":
		inst = ns + "/" + pod + "/" + container
	case ns != "" && pod != "":
		inst = ns + "/" + pod
	case node != "":
		inst = node
	}
	if inst != "" {
		a.PutStr("service.instance.id", inst)
	}
}

// FillAbsent adds src's attributes to dst, never overwriting a key dst already has.
func FillAbsent(src, dst pcommon.Map) { Merge(src, dst, nil) }

// Merge writes src's attributes into dst: a key dst lacks is added, and a key dst
// already has is replaced only when replace(key) reports true (nil replaces
// nothing). src is only read.
//
// It must stay linear in the attribute count: on the ingest path both sides are
// tenant-authored, and pcommon.Map scans for the key on every Get and PutEmpty.
func Merge(src, dst pcommon.Map, replace func(key string) bool) {
	if src.Len() > bulkLabelThreshold {
		mergeBulk(src, dst, replace)
		return
	}
	src.Range(func(k string, v pcommon.Value) bool {
		if _, exists := dst.Get(k); !exists || (replace != nil && replace(k)) {
			v.CopyTo(dst.PutEmpty(k))
		}
		return true
	})
}

// mergeBulk is Merge in one pass. dst's values are moved, not copied through AsRaw,
// since a sender's structured values can be large; src's are copied.
//
// Two differences from the loop are harmless here: attribute order is random, and a
// key dst carried twice collapses to its first entry, the one Get reads.
func mergeBulk(src, dst pcommon.Map, replace func(key string) bool) {
	type slot struct {
		v       pcommon.Value
		fromSrc bool
	}
	slots := make(map[string]slot, dst.Len()+src.Len())
	dst.Range(func(k string, v pcommon.Value) bool {
		if _, dup := slots[k]; !dup {
			slots[k] = slot{v: v}
		}
		return true
	})
	changed := false
	src.Range(func(k string, v pcommon.Value) bool {
		if _, exists := slots[k]; !exists || (replace != nil && replace(k)) {
			slots[k] = slot{v: v, fromSrc: true}
			changed = true
		}
		return true
	})
	if !changed {
		return
	}
	keys := make(map[string]any, len(slots))
	for k := range slots {
		keys[k] = nil
	}
	out := pcommon.NewMap()
	// FromRaw cannot fail on nil values.
	_ = out.FromRaw(keys)
	out.Range(func(k string, ov pcommon.Value) bool {
		if s := slots[k]; s.fromSrc {
			s.v.CopyTo(ov)
		} else {
			s.v.MoveTo(ov)
		}
		return true
	})
	out.MoveTo(dst)
}

// PrefixInstance prepends prefix (+ "-") to service.instance.id, so that an
// exporter describing other objects (cadvisor, kube-state-metrics) does not collide
// with their own metrics on (job, instance) and flap target_info. A resource
// without an instance is left alone: a bare prefix would give them all the same
// one. No-op for "".
func PrefixInstance(res pcommon.Resource, prefix string) {
	if prefix == "" {
		return
	}
	a := res.Attributes()
	if v, ok := a.Get("service.instance.id"); ok {
		a.PutStr("service.instance.id", prefix+"-"+v.AsString())
	}
}

// identityKeys is every fixed resource-attribute key that Pod, Container, Service
// and Identity put. TestIdentityKeysCoverEveryFixedEmission checks it. The label
// attributes are left out: their keys are data, and consumers strip by exact key.
var identityKeys = func() []string {
	set := map[string]struct{}{
		// Pod
		"k8s.namespace.name": {},
		"k8s.pod.name":       {},
		"k8s.pod.uid":        {},
		"k8s.node.name":      {},
		"k8s.pod.ip":         {},
		// Container
		"k8s.container.name":          {},
		"container.id":                {},
		"container.image.name":        {},
		"k8s.container.restart_count": {},
		// Service
		"k8s.service.name": {},
		"k8s.service.uid":  {},
		// ServiceName (via Pod) and Identity
		"service.name":        {},
		"service.namespace":   {},
		"service.instance.id": {},
	}
	for _, e := range kindTable {
		set[e.attr] = struct{}{}
	}
	return slices.Sorted(maps.Keys(set))
}()

// IdentityKeys returns a copy of every fixed resource-attribute key this package
// can emit, sorted. A receiver strips SenderIdentityKeys instead; this list is the
// independent check on that one in otlpingest's tests.
func IdentityKeys() []string {
	return slices.Clone(identityKeys)
}

// senderOnlyIdentityKeys name a resource's own object but are never emitted here;
// SDK detectors set them.
var senderOnlyIdentityKeys = []string{
	// Set by Go's resource.WithContainer, the Java ContainerResource detector and
	// the collector's resourcedetection processor.
	"container.name",
}

// SenderIdentityKeys returns a copy of every resource-attribute key that names
// whose data a resource is, sorted: IdentityKeys plus the ones only a sender sets.
//
// The ingest splitter strips these before re-labelling a sender's resource as a
// described object's. A key missing here would leak from the exporter onto every
// object it describes.
func SenderIdentityKeys() []string {
	out := append(slices.Clone(identityKeys), senderOnlyIdentityKeys...)
	slices.Sort(out)
	return out
}

var reservedIdentity = map[string]struct{}{
	"k8s.namespace.name":  {},
	"k8s.pod.name":        {},
	"k8s.pod.uid":         {},
	"k8s.pod.ip":          {},
	"k8s.container.name":  {},
	"k8s.node.name":       {},
	"container.id":        {},
	"container.name":      {},
	"service.namespace":   {},
	"service.instance.id": {},
}

// ReservedIdentity reports whether key is a resolved-identity resource attribute,
// which a workload (pod annotation) or a log line must never set.
//
// This is a security boundary: internal/agent/route keys tenancy on
// k8s.namespace.name, so anyone who can annotate a pod could otherwise send its
// telemetry to another tenant. The other keys forge series identity. The
// operator's Filter cannot stand in, because it runs in Builder.Build, before those
// attributes are applied.
//
// service.name is not reserved: renaming the workload's own series is what the pod
// annotation is for.
func ReservedIdentity(key string) bool {
	_, bad := reservedIdentity[key]
	return bad
}

// ReservedIdentityKeys returns the reserved key set, sorted.
func ReservedIdentityKeys() []string {
	return slices.Sorted(maps.Keys(reservedIdentity))
}

// reservedPlumbing is kubescrape's own control-plane resource attributes. The
// literals are copies, because importing route and transform would be a cycle;
// TestReservedPlumbingMatchesTheMarkers checks them.
var reservedPlumbing = map[string]struct{}{
	"kubescrape.route":    {}, // == route.ScriptMarker
	"__kubescrape_drop__": {}, // == transform.DropMarker
}

// ReservedPlumbing reports whether key is one of kubescrape's own control-plane
// markers, which a workload (pod annotation) or a log line must never set.
//
// This is a security boundary, like ReservedIdentity: the router honours its marker
// before the namespace globs, so a pod annotation could otherwise steer telemetry
// to another tenant's route and headers. The ingest listeners strip the same keys
// (otlpingest.ReservedAttrs).
func ReservedPlumbing(key string) bool {
	_, bad := reservedPlumbing[key]
	return bad
}

// ReservedPlumbingKeys returns the reserved plumbing set, sorted.
func ReservedPlumbingKeys() []string {
	return slices.Sorted(maps.Keys(reservedPlumbing))
}
