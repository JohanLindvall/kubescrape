// SPDX-License-Identifier: MIT

package promscrape

// The cadvisor scrape batcher: routes kubelet series into one OTLP resource per
// pod/container by cgroup identity, resolved through metaresolve.go.

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/cgroupid"
)

// cadvisorBatcher implements sink, routing each point to a resource chosen by
// its cgroup path and namespace/pod/container labels. Those labels move onto
// the resource; the rest stay on the data point.
type cadvisorBatcher struct {
	s        *Scraper
	ctx      context.Context
	startTS  pcommon.Timestamp
	scrapeTS pcommon.Timestamp

	md     pmetric.Metrics
	scopes map[string]pmetric.ScopeMetrics // resource key -> scope
	byKey  map[string]pmetric.Metric       // resource key + metric name
	points int
	bytes  int

	// Last-seen memos: cadvisor series arrive grouped by family and cgroup, so
	// a struct compare usually replaces the key building and map probes.
	lastIdent    cadvisorIdentity
	lastScope    pmetric.ScopeMetrics
	lastScopeOK  bool
	lastMetIdent cadvisorIdentity
	lastName     string
	lastMetric   pmetric.Metric
	lastPodScope bool
	lastOK       bool
	// keyBuf is the scratch buffer for keys; probe with map[string(keyBuf)],
	// which does not allocate.
	keyBuf []byte

	// cgroupMemo caches cgroupid.Parse per raw "id" value, which recurs in
	// every family of the scrape. The mapping is pure, so it survives reset().
	cgroupMemo map[string]cgroupPair
}

type cgroupPair struct {
	podUID, containerID string
	// podContainer: the container scope is the pod slice's immediate child.
	podContainer bool
}

func newCadvisorBatcher(ctx context.Context, s *Scraper, scrape time.Time) *cadvisorBatcher {
	cb := &cadvisorBatcher{
		s:          s,
		ctx:        ctx,
		startTS:    pcommon.NewTimestampFromTime(s.cfg.StartTime),
		scrapeTS:   pcommon.NewTimestampFromTime(scrape),
		cgroupMemo: make(map[string]cgroupPair, 256),
	}
	cb.reset()
	return cb
}

func (cb *cadvisorBatcher) reset() {
	cb.md = pmetric.NewMetrics()
	if cb.scopes == nil {
		cb.scopes = make(map[string]pmetric.ScopeMetrics)
		cb.byKey = make(map[string]pmetric.Metric)
	} else {
		clear(cb.scopes)
		clear(cb.byKey)
	}
	cb.points = 0
	cb.bytes = 0
	// The memoized handles point into the previous batch's payload.
	cb.lastScopeOK = false
	cb.lastOK = false
}

func (cb *cadvisorBatcher) take() pmetric.Metrics {
	md := cb.md
	cb.reset()
	return md
}

func (cb *cadvisorBatcher) count() int { return cb.points }

func (cb *cadvisorBatcher) size() int { return cb.bytes }

// cadvisorIdentity is the resource identity of one cadvisor sample, from its
// labels and the cgroup path in its "id" label.
type cadvisorIdentity struct {
	namespace, pod, container string
	podUID, containerID       string
	image                     string // "image" label, container rows only
	hasCgroup                 bool   // an "id" label was present
	// sandbox marks the pod's sandbox row (see isSandbox). It is not part of
	// appendKey, since the row shares the pod's resource, but putFilteredLabels
	// needs it to keep the `id` label: without that the sandbox and pod-cgroup
	// points of a family have identical attributes, i.e. one series downstream.
	sandbox bool
	// pathVouched is the caller's statement that the cgroup path really names
	// the container whose id it carries. cgroupstats sets it, having already
	// collapsed supervisor scopes; identityOf never does, because a cadvisor
	// row must prove it with labels (see lookupContainerID).
	pathVouched bool
}

// lookupContainerID is the container id that may be RESOLVED through the
// metadata service: empty unless the row names its pod or container.
//
// CRI-O's crio-conmon-<containerID>.scope is the supervisor's cgroup but carries
// the supervised container's id. Resolving it would build a second resource
// identical to the real container's, so each cumulative series would get two
// conflicting samples per scrape. The path cannot tell the two apart, so a row
// naming nothing keeps only its path identity, even at the cost of enrichment
// for a container whose CRI lookup failed inside cadvisor.
func (id cadvisorIdentity) lookupContainerID() string {
	if id.pathVouched || id.container != "" || (id.namespace != "" && id.pod != "") {
		return id.containerID
	}
	return ""
}

// keepsCgroupID reports whether the row's `id` label must survive
// putFilteredLabels because it is all that separates its points from another
// row's: the sandbox row, which shares the pod's resource, and any row cadvisor
// attributed to no pod, whose resource looks like every other such row's.
func (id cadvisorIdentity) keepsCgroupID() bool {
	return id.sandbox || id.namespace == "" || id.pod == ""
}

func (cb *cadvisorBatcher) identityOf(labels []Label) cadvisorIdentity {
	var ident cadvisorIdentity
	labelledPOD, podContainer := false, false
	for _, l := range labels {
		switch l.Name {
		case "namespace":
			ident.namespace = l.Value
		case "pod":
			ident.pod = l.Value
		case "container":
			if l.Value == "POD" {
				labelledPOD = true
			} else {
				ident.container = l.Value
			}
		case "image":
			ident.image = l.Value
		case "id":
			ident.hasCgroup = true
			pair, ok := cb.cgroupMemo[l.Value]
			if !ok {
				pair.podUID, pair.containerID, pair.podContainer = cgroupid.Parse(l.Value)
				if len(cb.cgroupMemo) < maxTrackedFamilies {
					cb.cgroupMemo[l.Value] = pair
				}
			}
			ident.podUID, ident.containerID = pair.podUID, pair.containerID
			podContainer = pair.podContainer
		}
	}
	// The sandbox's container ID is not among the pod's container statuses and
	// its image is the pause image. Clearing both makes the row share the pod's
	// resource instead of minting an unresolvable one.
	if isSandbox(ident, labelledPOD, podContainer) {
		ident.containerID = ""
		ident.image = ""
		ident.sandbox = true
	}
	return ident
}

// isSandbox reports whether a cadvisor row describes the pod's sandbox (pause)
// container. labelledPOD is the container="POD" label, already stripped from
// ident; podContainer is cgroupid.Parse's verdict that the scope sits directly
// beneath a pod slice.
//
// It needs positive evidence because the errors are not symmetric: a wrongly
// folded row can be the one that names the pod's whole resource (scope() fills
// it from the first identity), while not folding costs one extra resource.
//
// Two shapes must be caught:
//   - dockershim and CRI-O label the infra container container="POD";
//   - containerd's sandbox carries the pod's labels but no container name, like
//     the pod cgroup row; only the container id in its path separates the two.
//
// Both require the row's own pod attribution: cadvisor learns pod and container
// from the same CRI labels, so impostors (raw cgroups, crio-conmon scopes,
// kata/gVisor helpers) carry neither. It also bounds a mis-fold to the right pod.
//
// The pause image is only decisive under a custom --cgroup-root, where the path
// yields no pod uid: sandbox_image is configurable and may have any name.
//
// Known gaps, where the row keeps its own resource: a custom --cgroup-root
// together with a custom sandbox_image, and a runtime whose sandbox row carries
// no pod attribution.
func isSandbox(ident cadvisorIdentity, labelledPOD, podContainer bool) bool {
	if ident.namespace == "" || ident.pod == "" {
		return false
	}
	if labelledPOD {
		return true // the runtime said so
	}
	if ident.container != "" || ident.containerID == "" {
		return false // a named workload container, or not a container cgroup at all
	}
	if podContainer {
		return true
	}
	// No parseable pod segment (a custom --cgroup-root): only the image is left.
	// With one, a scope not directly under the pod slice is a helper cgroup.
	return ident.podUID == "" && isPauseImage(ident.image)
}

// archSuffixes are the GOARCH values Kubernetes publishes pause images for.
var archSuffixes = []string{"amd64", "arm64", "arm", "ppc64le", "s390x", "386", "riscv64"}

func isArchPause(image string) bool {
	rest, ok := strings.CutPrefix(image, "pause-")
	if !ok {
		return false
	}
	return slices.Contains(archSuffixes, rest)
}

// isPauseImage reports whether an image reference names a sandbox image. It
// matches the repository's last path segment, so a registry host or namespace
// containing "pause" does not count. Allocation-free: it can run per sample.
func isPauseImage(image string) bool {
	if i := strings.IndexByte(image, '@'); i >= 0 {
		image = image[:i] // digest
	}
	if i := strings.LastIndexByte(image, '/'); i >= 0 {
		image = image[i+1:] // registry host (which may carry a :port) and namespace
	}
	if i := strings.IndexByte(image, ':'); i >= 0 {
		image = image[:i] // tag
	}
	// Only known architectures after "pause-": registry.k8s.io/pause-monitor is
	// a plausible workload image.
	return image == "pause" || isArchPause(image) || strings.HasSuffix(image, "-pause")
}

// rollup reports whether the sample belongs to a cgroup above pod level.
func (id cadvisorIdentity) rollup() bool {
	return id.hasCgroup && id.pod == "" && id.podUID == "" && id.containerID == ""
}

// appendKey appends the resource identity key to b, a caller-owned scratch
// buffer. The pod UID separates same-name pod recreations, the container ID
// restarted containers.
func (id cadvisorIdentity) appendKey(b []byte) []byte {
	// uid and container id are validated and cannot contain the separator;
	// namespace/pod/container are exporter labels, so they are length-prefixed
	// to keep hostile values from aliasing another identity.
	if id.podUID != "" {
		b = append(b, 'u', 0)
		b = append(b, id.podUID...)
		b = append(b, 0)
		b = append(b, id.containerID...)
		b = append(b, 0)
		b = appendLP(b, id.container)
		// namespace and pod take part here too: an unattributable child of a pod
		// slice (kata's kata_<sandbox-id>) parses to (uid, "") like the pod's own
		// cgroup, and sharing its key would let that row name the pod's resource
		// without namespace, pod or service.name, depending on row order.
		b = appendLP(b, id.namespace)
		return appendLP(b, id.pod)
	}
	// containerID must take part: a standalone non-k8s container has no labels,
	// and all of them would otherwise merge into one resource.
	b = append(b, 'n', 0)
	b = appendLP(b, id.namespace)
	b = appendLP(b, id.pod)
	b = appendLP(b, id.container)
	return append(b, id.containerID...)
}

// appendLP appends one length-prefixed key part: the package's rule for any
// data-derived text in a map or cache key. Label values and secret PEM may
// contain any delimiter byte, so a delimiter join can merge two keys.
func appendLP(b []byte, v string) []byte {
	b = strconv.AppendInt(b, int64(len(v)), 10)
	b = append(b, ':')
	return append(b, v...)
}

// isIdentityLabel reports whether a label moves onto the resource.
func isIdentityLabel(name string) bool {
	return name == "namespace" || name == "pod" || name == "container"
}

// redundantOnPodRow reports whether a label repeats, or for a network row's
// pause image/name contradicts, the resource of a pod- or container-identified
// row. Rollup rows keep "id": it is all that separates their cgroups.
func redundantOnPodRow(name string) bool {
	return name == "id" || name == "name" || name == "image"
}

func (id cadvisorIdentity) podScoped() bool {
	return id.pod != "" || id.podUID != "" || id.containerID != "" || id.container != ""
}

// scope returns the ScopeMetrics for ident's resource, creating and enriching
// it on first use per batch.
func (cb *cadvisorBatcher) scope(ident cadvisorIdentity) pmetric.ScopeMetrics {
	if cb.lastScopeOK && ident == cb.lastIdent {
		return cb.lastScope
	}
	cb.keyBuf = ident.appendKey(cb.keyBuf[:0])
	sm, ok := cb.scopes[string(cb.keyBuf)] // no alloc: map read elides the copy
	if !ok {
		key := string(cb.keyBuf)
		rm := cb.md.ResourceMetrics().AppendEmpty()
		cb.fillResource(rm.Resource(), ident)
		sm = rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(scopeNameCadvisor)
		sm.Scope().SetVersion(obs.ScopeVersion)
		cb.scopes[key] = sm
		cb.bytes += resourceBytes(rm.Resource(), scopeNameCadvisor)
	}
	cb.lastIdent, cb.lastScope, cb.lastScopeOK = ident, sm, true
	return sm
}

// fillResource builds the resource attributes for one identity, and reports one
// the metadata service did not place. It runs once per resource per chunk.
func (cb *cadvisorBatcher) fillResource(res pcommon.Resource, ident cadvisorIdentity) {
	// Counted only for an identity the metadata service was asked about: a row
	// naming no pod or container (conmon, kata helpers) is never looked up, and
	// would keep the counter moving on healthy CRI-O and kata nodes.
	resolved, _ := cb.s.objects.fillIdentityResource(cb.ctx, res, ident)
	switch {
	case !resolved && ident.podScoped() && ident.lookedUp():
		cb.s.reportCadvisorIdentity(ident)
	case !resolved && ident.podScoped():
		cb.s.debugUnattributable(ident)
	case ident.sandbox:
		cb.s.debugSandboxFold(ident)
	}
}

// lookedUp reports whether resolveContext asks the metadata service anything
// for this identity.
func (id cadvisorIdentity) lookedUp() bool {
	return id.lookupContainerID() != "" || id.pod != ""
}

// reportCadvisorIdentity counts a cadvisor resource the metadata service did not
// place, and names it at Debug.
func (s *Scraper) reportCadvisorIdentity(ident cadvisorIdentity) {
	level := "pod"
	if ident.containerID != "" || ident.container != "" {
		level = "container"
	}
	obs.CadvisorUnresolved.WithLabelValues(level).Inc()
	if !s.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	// Not "level": that is slog's severity key, and a second one makes a
	// logfmt reader take "container" as the severity.
	s.log.Debug("the metadata service did not place a cadvisor row; it is exported with the identity its own labels carried",
		"objectLevel", level, "namespace", ident.namespace, "pod", ident.pod,
		"container", ident.container, "id", ident.containerID, "uid", ident.podUID)
}

// debugSandboxFold names a pod whose sandbox row was folded into its resource.
func (s *Scraper) debugSandboxFold(ident cadvisorIdentity) {
	if !s.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	s.log.Debug("folded a pod sandbox row into the pod's resource",
		"namespace", ident.namespace, "pod", ident.pod, "uid", ident.podUID)
}

// debugUnattributable names a row exported without a lookup, which
// reportCadvisorIdentity does not count.
func (s *Scraper) debugUnattributable(ident cadvisorIdentity) {
	if !s.log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	s.log.Debug("a cadvisor row names no pod or container, so it was not looked up; it is exported with its cgroup-path identity",
		"uid", ident.podUID, "id", ident.containerID)
}

// metric returns the metric for one sample's identity, and whether the row is
// pod/container-scoped. shape must not be retained (see the shape funcs).
func (cb *cadvisorBatcher) metric(ident cadvisorIdentity, name string, meta metricMeta, shape func(pmetric.Metric)) (pmetric.Metric, bool) {
	if cb.lastOK && name == cb.lastName && ident == cb.lastMetIdent {
		return cb.lastMetric, cb.lastPodScope
	}
	cb.keyBuf = ident.appendKey(cb.keyBuf[:0])
	cb.keyBuf = append(cb.keyBuf, 0)
	cb.keyBuf = append(cb.keyBuf, name...)
	m, ok := cb.byKey[string(cb.keyBuf)] // no alloc: map read elides the copy
	if !ok {
		// Before scope(), which reuses keyBuf.
		key := string(cb.keyBuf)
		m = cb.scope(ident).Metrics().AppendEmpty()
		m.SetName(name)
		shape(m)
		cb.byKey[key] = m
		cb.bytes += chargeDescriptor(m, name, meta)
	}
	cb.lastMetIdent, cb.lastName, cb.lastMetric, cb.lastPodScope, cb.lastOK = ident, name, m, ident.podScoped(), true
	return m, cb.lastPodScope
}

// drop applies the rollup filter (see KubeletConfig.DisableRollups).
func (cb *cadvisorBatcher) drop(name string, ident cadvisorIdentity) bool {
	if !cb.s.cfg.Kubelet.DisableRollups {
		return false
	}
	if ident.rollup() {
		return true // above pod level
	}
	// Pod level: the pod cgroup row, which sums its containers, and the folded
	// sandbox row. The sandbox's usage is reported nowhere else, but the flag
	// means workload-container series only.
	if ident.hasCgroup && ident.container == "" && ident.containerID == "" &&
		(ident.pod != "" || ident.podUID != "") && !podScopedFamily(name) {
		return true
	}
	return false
}

// podScopedFamily reports whether a cadvisor metric exists only at pod level:
// network counters are measured on the pod sandbox's network namespace.
func podScopedFamily(name string) bool {
	return strings.HasPrefix(name, "container_network_")
}

func (cb *cadvisorBatcher) addNumber(s Sample, monotonic bool) {
	ident := cb.identityOf(s.Labels)
	if cb.drop(s.Name, ident) {
		return
	}
	m, podScoped := cb.metric(ident, s.Name, sampleMeta(s), func(m pmetric.Metric) {
		shapeNumber(m, monotonic)
	})

	dp, ok := numberDataPoint(m, cb.startTS)
	if !ok {
		return
	}
	dp.SetDoubleValue(s.Value)
	dp.SetTimestamp(pointTS(s.TimestampMs, cb.scrapeTS))
	cb.putFilteredLabels(dp.Attributes(), s.Labels, podScoped, ident.keepsCgroupID())
	cb.points++
	cb.bytes += numberBytes(s)
}

func (cb *cadvisorBatcher) addHistogram(family string, acc *histAcc) {
	ident := cb.identityOf(acc.labels)
	if cb.drop(family, ident) {
		return
	}
	m, podScoped := cb.metric(ident, family, acc.meta, shapeHistogram)
	dp, ok := histogramDataPoint(m, cb.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, cb.scrapeTS))
	fillHistogramPoint(dp, acc)
	cb.putFilteredLabels(dp.Attributes(), acc.labels, podScoped, ident.keepsCgroupID())
	cb.points++
	cb.bytes += histBytes(acc)
}

func (cb *cadvisorBatcher) addSummary(family string, acc *summAcc) {
	ident := cb.identityOf(acc.labels)
	if cb.drop(family, ident) {
		return
	}
	m, podScoped := cb.metric(ident, family, acc.meta, shapeSummary)
	dp, ok := summaryDataPoint(m, cb.startTS)
	if !ok {
		return
	}
	dp.SetTimestamp(pointTS(acc.ts, cb.scrapeTS))
	fillSummaryPoint(dp, acc)
	cb.putFilteredLabels(dp.Attributes(), acc.labels, podScoped, ident.keepsCgroupID())
	cb.points++
	cb.bytes += summBytes(acc)
}

func (cb *cadvisorBatcher) putFilteredLabels(attrs pcommon.Map, labels []Label, podScoped, keepID bool) {
	for _, l := range labels {
		keepCgroupID := keepID && l.Name == "id"
		if isIdentityLabel(l.Name) || (podScoped && redundantOnPodRow(l.Name) && !keepCgroupID) {
			continue
		}
		attrs.PutStr(l.Name, l.Value)
	}
}
