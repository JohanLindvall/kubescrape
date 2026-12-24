// SPDX-License-Identifier: MIT

package promscrape

// The /stats/summary batcher: the metric set, the resource each statistic lands
// on, and the chunking.
//
// Every statistic lands on the resource of the object it DESCRIBES (a volume's on
// its pod's), built by the code a cadvisor row goes through
// (Resolver.fillIdentityResource): the series are only useful while they join the
// cadvisor series for the same object.
//
// Names follow the OpenTelemetry Collector's kubeletstatsreceiver where it has
// one. The deliberate divergences:
//
//   - inode counts have the unit {inode}, not 1: the OTLP->Prometheus translation
//     turns a "1" on a gauge into a _ratio suffix, and never appends a braced
//     unit;
//   - k8s.volume.usage, not k8s.pod.volume.usage, to match its k8s.volume.*
//     siblings;
//   - k8s.node.filesystem.inodes[.free|.used], not inode.count/inode.free: one
//     inode spelling at every level;
//   - k8s.node.imagefs.*, k8s.node.containerfs.* and k8s.node.process.* have no
//     counterpart there.

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// A count is never dimensionless: a bare "1" renames a gauge (see above).
const (
	unitBytes     = "By"
	unitInodes    = "{inode}"
	unitProcesses = "{process}"
)

// The data-point attribute keys. Use an attribute only where its values partition
// an additive whole, as fs.type's do (rootfs plus logs is a container's ephemeral
// storage); otherwise use separate metric names.
const (
	attrFsType       = "fs.type"
	attrVolumeName   = "k8s.volume.name"
	attrPVCName      = "k8s.persistentvolumeclaim.name"
	attrPVCNamespace = "k8s.persistentvolumeclaim.namespace"
)

// The two container filesystem label sets, shared to save a per-point allocation.
// Never mutate them.
var (
	fsTypeRootfs = []Label{{Name: attrFsType, Value: "rootfs"}}
	fsTypeLogs   = []Label{{Name: attrFsType, Value: "logs"}}
)

// summaryMetric is one exported series. Keep desc to one short sentence: it is
// repeated per resource, and long ones dominate the payload.
type summaryMetric struct {
	name string
	unit string
	desc string
}

// The per-container set, as in the kubeletstats receiver. Its
// container.filesystem.usage is not emitted: it is the rootfs half of this.
var (
	metContainerEphemeralUsage = summaryMetric{
		"k8s.container.ephemeral_storage.usage", unitBytes,
		"Bytes the container has written to the filesystem named by fs.type (rootfs or logs).",
	}
	metContainerEphemeralInodesUsed = summaryMetric{
		"k8s.container.ephemeral_storage.inodes.used", unitInodes,
		"Inodes the container uses on the filesystem named by fs.type (rootfs or logs).",
	}
)

// The per-pod set. The receiver's k8s.pod.filesystem.usage is the pod's ephemeral
// storage, which the description spells out.
var (
	metPodFilesystemUsage = summaryMetric{
		"k8s.pod.filesystem.usage", unitBytes,
		"Pod ephemeral-storage bytes in use (writable layers, container logs and emptyDir) — what eviction and limits.ephemeral-storage measure.",
	}
	metPodFilesystemInodesUsed = summaryMetric{
		"k8s.pod.filesystem.inodes.used", unitInodes,
		"Inodes the pod's ephemeral storage uses.",
	}
	// The kubelet's own per-pod figure, not a sum of cadvisor's
	// container_processes: the two differ. It also survives
	// -cadvisor-rollups=false, which deletes cadvisor's pod-cgroup row.
	metPodProcessCount = summaryMetric{
		"k8s.pod.process.count", unitProcesses,
		"Processes running in the pod.",
	}
)

// fsMetrics is the metric family one filesystem contributes.
type fsMetrics struct {
	usage, available, capacity     summaryMetric
	inodes, inodesFree, inodesUsed summaryMetric
}

// The per-volume set, on the pod's resource. There is no k8s.volume.type: it is
// in the pod spec, whose volumes the metadata service does not keep.
var volumeMetrics = fsMetrics{
	usage:      summaryMetric{"k8s.volume.usage", unitBytes, "Bytes in use on the volume."},
	available:  summaryMetric{"k8s.volume.available", unitBytes, "Bytes available on the volume."},
	capacity:   summaryMetric{"k8s.volume.capacity", unitBytes, "Total bytes of the volume."},
	inodes:     summaryMetric{"k8s.volume.inodes", unitInodes, "Total inodes of the volume."},
	inodesFree: summaryMetric{"k8s.volume.inodes.free", unitInodes, "Free inodes on the volume."},
	inodesUsed: summaryMetric{"k8s.volume.inodes.used", unitInodes, "Inodes in use on the volume."},
}

// The three node filesystems. Separate names, not an fs.name attribute: they can
// be one device reported three times, so a sum across them would be wrong.
var (
	nodeFsMetrics = fsMetrics{
		usage:      summaryMetric{"k8s.node.filesystem.usage", unitBytes, "Bytes in use on the node filesystem (nodefs)."},
		available:  summaryMetric{"k8s.node.filesystem.available", unitBytes, "Bytes available on the node filesystem (nodefs)."},
		capacity:   summaryMetric{"k8s.node.filesystem.capacity", unitBytes, "Total bytes of the node filesystem (nodefs)."},
		inodes:     summaryMetric{"k8s.node.filesystem.inodes", unitInodes, "Total inodes of the node filesystem (nodefs)."},
		inodesFree: summaryMetric{"k8s.node.filesystem.inodes.free", unitInodes, "Free inodes on the node filesystem (nodefs)."},
		inodesUsed: summaryMetric{"k8s.node.filesystem.inodes.used", unitInodes, "Inodes in use on the node filesystem (nodefs)."},
	}
	nodeImageFsMetrics = fsMetrics{
		usage:      summaryMetric{"k8s.node.imagefs.usage", unitBytes, "Bytes in use on the node's image filesystem (imagefs)."},
		available:  summaryMetric{"k8s.node.imagefs.available", unitBytes, "Bytes available on the node's image filesystem (imagefs)."},
		capacity:   summaryMetric{"k8s.node.imagefs.capacity", unitBytes, "Total bytes of the node's image filesystem (imagefs)."},
		inodes:     summaryMetric{"k8s.node.imagefs.inodes", unitInodes, "Total inodes of the node's image filesystem (imagefs)."},
		inodesFree: summaryMetric{"k8s.node.imagefs.inodes.free", unitInodes, "Free inodes on the node's image filesystem (imagefs)."},
		inodesUsed: summaryMetric{"k8s.node.imagefs.inodes.used", unitInodes, "Inodes in use on the node's image filesystem (imagefs)."},
	}
	nodeContainerFsMetrics = fsMetrics{
		usage:      summaryMetric{"k8s.node.containerfs.usage", unitBytes, "Bytes in use on the node's container filesystem (containerfs)."},
		available:  summaryMetric{"k8s.node.containerfs.available", unitBytes, "Bytes available on the node's container filesystem (containerfs)."},
		capacity:   summaryMetric{"k8s.node.containerfs.capacity", unitBytes, "Total bytes of the node's container filesystem (containerfs)."},
		inodes:     summaryMetric{"k8s.node.containerfs.inodes", unitInodes, "Total inodes of the node's container filesystem (containerfs)."},
		inodesFree: summaryMetric{"k8s.node.containerfs.inodes.free", unitInodes, "Free inodes on the node's container filesystem (containerfs)."},
		inodesUsed: summaryMetric{"k8s.node.containerfs.inodes.used", unitInodes, "Inodes in use on the node's container filesystem (containerfs)."},
	}
	metNodeProcessCount = summaryMetric{"k8s.node.process.count", unitProcesses, "Processes running on the node."}
	metNodeProcessMax   = summaryMetric{"k8s.node.process.max", unitProcesses, "Maximum PIDs the node allows."}
)

// summaryMetrics is the exported set with the object each metric describes, for
// the test that pins the names and units.
var summaryMetrics = []struct {
	m     summaryMetric
	level string
}{
	{metContainerEphemeralUsage, levelContainer},
	{metContainerEphemeralInodesUsed, levelContainer},

	{metPodFilesystemUsage, levelPod},
	{metPodFilesystemInodesUsed, levelPod},
	{metPodProcessCount, levelPod},

	{volumeMetrics.usage, levelVolume},
	{volumeMetrics.available, levelVolume},
	{volumeMetrics.capacity, levelVolume},
	{volumeMetrics.inodes, levelVolume},
	{volumeMetrics.inodesFree, levelVolume},
	{volumeMetrics.inodesUsed, levelVolume},

	{nodeFsMetrics.usage, levelNode},
	{nodeFsMetrics.available, levelNode},
	{nodeFsMetrics.capacity, levelNode},
	{nodeFsMetrics.inodes, levelNode},
	{nodeFsMetrics.inodesFree, levelNode},
	{nodeFsMetrics.inodesUsed, levelNode},
	{nodeImageFsMetrics.usage, levelNode},
	{nodeImageFsMetrics.available, levelNode},
	{nodeImageFsMetrics.capacity, levelNode},
	{nodeImageFsMetrics.inodes, levelNode},
	{nodeImageFsMetrics.inodesFree, levelNode},
	{nodeImageFsMetrics.inodesUsed, levelNode},
	{nodeContainerFsMetrics.usage, levelNode},
	{nodeContainerFsMetrics.available, levelNode},
	{nodeContainerFsMetrics.capacity, levelNode},
	{nodeContainerFsMetrics.inodes, levelNode},
	{nodeContainerFsMetrics.inodesFree, levelNode},
	{nodeContainerFsMetrics.inodesUsed, levelNode},
	{metNodeProcessCount, levelNode},
	{metNodeProcessMax, levelNode},
}

// The object levels.
const (
	levelPod       = "pod"
	levelContainer = "container"
	levelVolume    = "volume"
	levelNode      = "node"
)

// summaryTarget names the resource one statistic lands on. It is resolved on every
// add and never held as a handle: a chunk flush replaces the payload, and a held
// ScopeMetrics would point into the batch already sent.
type summaryTarget struct {
	ident cadvisorIdentity
	node  bool
	// level is the object this target describes, for the unresolved accounting.
	level string
	// created is a container's creation time as the kubelet reports it, zero if
	// unknown or for other levels (see Resolver.containerIncarnation).
	created time.Time
}

// summaryNodeKey is the node resource's key. appendKey's keys start with 'u' or
// 'n', so it cannot collide with an object's.
const summaryNodeKey = "\x00node"

// summaryScope is one object's place in the current batch: its scope and the key
// its metrics are memoized under.
type summaryScope struct {
	sm  pmetric.ScopeMetrics
	key string
}

// summaryBatcher accumulates one /stats/summary conversion, chunked by the shared
// batch bound.
//
// It must not reuse cadvisorBatcher.addNumber, whose rollup filter deletes
// pod-level rows: under -cadvisor-rollups=false every pod-level summary series
// would silently disappear.
type summaryBatcher struct {
	s        *Scraper
	ctx      context.Context
	url      string
	scrapeTS pcommon.Timestamp

	md     pmetric.Metrics
	scopes map[string]summaryScope
	byKey  map[string]pmetric.Metric
	points int
	bytes  int
	// scraped counts every point the document produced, across chunks and before
	// the filter: kubescrape_scrape_samples_total is defined that way. points
	// resets with the batch.
	scraped int
	keyBuf  []byte

	// filter sees the OTLP metric name and the data point attributes.
	filter  *filterSession
	dropped int

	// exportErr is sticky, so an export failure leaving an ArrayEach callback is
	// not read as a decode failure.
	exportErr error

	malformed struct{ pods, containers, volumes, node int }
	// unresolved counts objects whose series cannot join cadvisor's; see scope.
	unresolved struct{ pods, containers int }

	// The GetPaths output buffers, one per element shape so a nested walk cannot
	// clobber the slots its caller is still reading.
	podSlots, ctrSlots, volSlots, nodeSlots [][]byte
	// volLabels backs one volume's attributes; putLabels copies them at once, so
	// one buffer serves every volume.
	volLabels []Label
}

func newSummaryBatcher(ctx context.Context, s *Scraper, url string, scrape time.Time) *summaryBatcher {
	sb := &summaryBatcher{
		s:         s,
		ctx:       ctx,
		url:       url,
		scrapeTS:  pcommon.NewTimestampFromTime(scrape),
		filter:    s.cfg.Filters.filterFor(pipelineSummary).session(),
		volLabels: make([]Label, 0, 3),
	}
	sb.reset()
	return sb
}

func (sb *summaryBatcher) reset() {
	sb.md = pmetric.NewMetrics()
	if sb.scopes == nil {
		sb.scopes = make(map[string]summaryScope)
		sb.byKey = make(map[string]pmetric.Metric)
	} else {
		// The handles point into the payload that was just taken.
		clear(sb.scopes)
		clear(sb.byKey)
	}
	sb.points = 0
	sb.bytes = 0
}

func (sb *summaryBatcher) take() pmetric.Metrics {
	md := sb.md
	sb.reset()
	return md
}

func (sb *summaryBatcher) count() int { return sb.points }
func (sb *summaryBatcher) size() int  { return sb.bytes }

// flushIfFull ships the accumulated chunk once it reaches either batch bound.
func (sb *summaryBatcher) flushIfFull() error {
	if !sb.s.chunkFull(sb) {
		return nil
	}
	return sb.flush()
}

// flush exports the accumulated chunk, if any: an empty payload would cost an RPC
// and, with -buffer-dir, a durable queue record.
func (sb *summaryBatcher) flush() error {
	if sb.points == 0 {
		return nil
	}
	if err := sb.s.exportChunk(sb.ctx, sb); err != nil {
		sb.exportErr = err
		return err
	}
	return nil
}

// scope returns the scope for a target's resource, creating it on first use per
// chunk.
func (sb *summaryBatcher) scope(t summaryTarget) summaryScope {
	if t.node {
		if sc, ok := sb.scopes[summaryNodeKey]; ok {
			return sc
		}
		return sb.newScope(summaryNodeKey, sb.fillNodeResource)
	}
	sb.keyBuf = t.ident.appendKey(sb.keyBuf[:0])
	if sc, ok := sb.scopes[string(sb.keyBuf)]; ok { // no alloc: the map read elides the copy
		return sc
	}
	return sb.newScope(string(sb.keyBuf), func(res pcommon.Resource) {
		// An unresolved object is still exported, unlike in cgroupstats: the
		// payload names its pod and container, so the label fallback still gives a
		// placeable resource.
		resolved, _ := sb.s.objects.fillIdentityResourceCreated(sb.ctx, res, t.ident, t.created)
		switch t.level {
		case levelPod:
			if !resolved {
				sb.unresolved.pods++
			}
		case levelContainer:
			// Counted on the absence of container.id, not on `resolved`: the join
			// with cadvisor's service.instance.id is made of it. resolved stays
			// true for a placed pod whose document does not name the container,
			// lists it from the spec without a status yet, or describes an earlier
			// incarnation.
			if _, ok := res.Attributes().Get("container.id"); !ok {
				sb.unresolved.containers++
			}
		}
	})
}

func (sb *summaryBatcher) newScope(key string, fill func(pcommon.Resource)) summaryScope {
	rm := sb.md.ResourceMetrics().AppendEmpty()
	fill(rm.Resource())
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(scopeNameSummary)
	sm.Scope().SetVersion(obs.ScopeVersion)
	sc := summaryScope{sm: sm, key: key}
	sb.scopes[key] = sc
	sb.bytes += resourceBytes(rm.Resource(), scopeNameSummary)
	return sc
}

// fillNodeResource builds the node-level resource under the summary pipeline's
// builder, whose instance prefix keeps it apart from the /metrics scrape's; they
// would otherwise share (job, instance) with different attributes. The node is
// always this agent's, never the payload's nodeName (see addNode).
func (sb *summaryBatcher) fillNodeResource(res pcommon.Resource) {
	sb.s.fillKubeletResource(res, pipelineSummary, sb.url)
}

// metric returns the resource's gauge for met, creating it on first use per chunk.
func (sb *summaryBatcher) metric(sc summaryScope, met summaryMetric) pmetric.Metric {
	sb.keyBuf = append(sb.keyBuf[:0], sc.key...)
	sb.keyBuf = append(sb.keyBuf, 0)
	sb.keyBuf = append(sb.keyBuf, met.name...)
	if m, ok := sb.byKey[string(sb.keyBuf)]; ok { // no alloc: the map read elides the copy
		return m
	}
	key := string(sb.keyBuf)
	m := sc.sm.Metrics().AppendEmpty()
	m.SetName(met.name)
	m.SetEmptyGauge()
	sb.byKey[key] = m
	sb.bytes += chargeDescriptor(m, met.name, metricMeta{help: met.desc, unit: met.unit})
	return m
}

// addOpt emits one optional statistic. A slot that is absent, null or unreadable
// must produce no point, never a zero, which would read as real usage of none.
func (sb *summaryBatcher) addOpt(t summaryTarget, met summaryMetric, raw []byte, tsMs int64, labels []Label) {
	v, ok := parseCount(raw)
	if !ok {
		return
	}
	sb.add(t, met, v, tsMs, labels)
}

func (sb *summaryBatcher) add(t summaryTarget, met summaryMetric, v uint64, tsMs int64, labels []Label) {
	// Before the filter, so that samples minus dropped is what was exported.
	sb.scraped++
	if !sb.filter.Keep(met.name, labels) {
		sb.dropped++
		return
	}
	m := sb.metric(sb.scope(t), met)
	dp := m.Gauge().DataPoints().AppendEmpty()
	// Int: every value is a count, and parseCount refuses inexact ones.
	dp.SetIntValue(int64(v))
	dp.SetTimestamp(pointTS(tsMs, sb.scrapeTS))
	putLabels(dp.Attributes(), labels)
	sb.points++
	sb.bytes += numberBytes(Sample{Labels: labels})
}

// addFS emits one filesystem's six statistics from the fsFields slots at base.
func (sb *summaryBatcher) addFS(t summaryTarget, fm fsMetrics, slots [][]byte, base int, labels []Label) {
	ts := statTime(slots[base+fTime])
	sb.addOpt(t, fm.usage, slots[base+fUsed], ts, labels)
	sb.addOpt(t, fm.available, slots[base+fAvailable], ts, labels)
	sb.addOpt(t, fm.capacity, slots[base+fCapacity], ts, labels)
	sb.addOpt(t, fm.inodes, slots[base+fInodes], ts, labels)
	sb.addOpt(t, fm.inodesFree, slots[base+fInodesFree], ts, labels)
	sb.addOpt(t, fm.inodesUsed, slots[base+fInodesUsed], ts, labels)
}

// report tallies the scrape's accounting. Defer it: an aborted scrape filtered and
// skipped elements too.
func (sb *summaryBatcher) report() {
	if sb.dropped > 0 {
		obs.ScrapeSamplesDropped.WithLabelValues(pipelineSummary, "filter").Add(float64(sb.dropped))
	}
	m := sb.malformed
	if n := m.pods + m.containers + m.volumes + m.node; n > 0 {
		obs.ScrapeMalformed.WithLabelValues(pipelineSummary).Add(float64(n))
		sb.s.warnOnce("summarymalformed:"+sb.url,
			"the kubelet's /stats/summary had elements that could not be decoded; they were skipped and the rest of the document was exported",
			"url", sb.url, "pods", m.pods, "containers", m.containers, "volumes", m.volumes, "node", m.node)
	}
	if u := sb.unresolved; u.pods+u.containers > 0 {
		// Per object. A container counts when its resource has no container.id,
		// so it can count although its pod was placed; see scope.
		if u.pods > 0 {
			obs.SummaryUnresolved.WithLabelValues(levelPod).Add(float64(u.pods))
		}
		if u.containers > 0 {
			obs.SummaryUnresolved.WithLabelValues(levelContainer).Add(float64(u.containers))
		}
		// What is lost is the join, not the series, until a lookup succeeds. Logged
		// once; the counter is the ongoing signal.
		sb.s.warnOnce("summaryunresolved:"+sb.url,
			"the metadata service could not place objects in the kubelet's /stats/summary; they are exported with their label identity, but until the lookups succeed their series do not join the cadvisor series for the same objects",
			"url", sb.url, "pods", u.pods, "containers", u.containers)
	}
}
