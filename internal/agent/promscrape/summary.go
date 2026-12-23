// SPDX-License-Identifier: MIT

package promscrape

// The kubelet's /stats/summary scrape, whose payload is JSON.
//
// It reports what cadvisor cannot: ephemeral-storage accounting (what eviction and
// limits["ephemeral-storage"] measure), container log bytes, volumes, inodes used,
// and which node filesystem is nodefs, imagefs or containerfs. The node filesystem
// families and PVC-backed volumes overlap other scrapes; see
// docs/CONFIGURATION-METRICS.md, "What overlaps". Statistics both endpoints fully
// cover (cpu, memory, network, swap) are not exported here.
//
// Two rules hold throughout:
//
//   - An absent field is not a zero. The kubelet's nil means NOT REPORTED, so the
//     decode yields nil slots and addOpt turns them into no point.
//   - An element that does not decode costs its own metrics only, while a failure
//     of the document, a broken array walk included, fails the scrape.
//
// k8s.io/kubelet is not a dependency: decoding into its schema would build tens of
// thousands of objects per scrape for about 20 leaves.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	ljson "github.com/JohanLindvall/lightning/pkg/json"

	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/logline"
)

// maxSummaryBytes bounds the body, which is resident during the walk. A dense
// node's is ~0.5 MB. Over the cap the scrape fails, because a truncated JSON
// document has no meaning.
const maxSummaryBytes = 16 << 20

// maxExactCount bounds the integers float64 holds exactly. A value at or above it
// is refused rather than rounded.
const maxExactCount = 1 << 53

// scrapeSummary scrapes <kubelet>/stats/summary. It returns the number of data
// points the document produced before the series filter.
func (s *Scraper) scrapeSummary(ctx context.Context) (int, error) {
	ctx, cancel := s.scrapeContext(ctx, s.kubeletTimeout(), pipelineSummary)
	defer cancel()

	url := s.kubeletURLs.summary
	resp, err := s.kubeletGet(ctx, url, acceptJSON)
	if err != nil {
		s.reportKubeletRefusal(pipelineSummary, url, err)
		return 0, err
	}
	defer drainClose(resp.Body)

	// Not classified here: only the cap refusal is a `body` failure, and a
	// timeout or reset mid-body must keep its own reason.
	body, err := readCapped(resp.Body, maxSummaryBytes)
	if err != nil {
		return 0, err
	}
	return s.convertSummary(ctx, url, body, time.Now())
}

// readCapped reads r whole, refusing a body over limit. It reads limit+1 bytes to
// tell a body at the limit from one over it. A read error is returned as it came,
// for failureReason to classify by type.
func readCapped(r io.Reader, limit int) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(b) > limit {
		return nil, classify(reasonBody, fmt.Errorf("body over the %d-byte maxSummaryBytes cap", limit))
	}
	return b, nil
}

// convertSummary decodes one summary document into gauges and exports them. A
// document-level failure drops what was accumulated, unlike an aborted
// exposition: a document without the expected shape says nothing trustworthy about
// the part already walked. A chunk flushed mid-walk stays flushed.
func (s *Scraper) convertSummary(ctx context.Context, url string, body []byte, scrape time.Time) (int, error) {
	// Consumed: chunks are never re-sent, so the transform wrapper may run its
	// script in place (see newScrapeSession).
	ctx = transform.Consumed(ctx)
	sb := newSummaryBatcher(ctx, s, url, scrape)
	defer sb.report()

	if err := sb.addNode(body); err != nil {
		return sb.scraped, err
	}
	if err := sb.addPods(body); err != nil {
		return sb.scraped, err
	}
	if err := sb.flush(); err != nil {
		return sb.scraped, err
	}
	return sb.scraped, nil
}

// addPods walks the document's pods array. A pod that does not decode is counted
// and skipped; anything wrong with the array fails the scrape.
func (sb *summaryBatcher) addPods(body []byte) error {
	err := ljson.ArrayEach(body, func(elem []byte) error {
		if !sb.addPod(elem) {
			sb.malformed.pods++
		}
		// The only error a callback may raise: an export failure must abort the
		// walk (see exportErr).
		return sb.flushIfFull()
	}, "pods")
	if err != nil && sb.exportErr == nil {
		return fmt.Errorf("decoding the pods array: %w", err)
	}
	return err
}

// addPod emits one pod's own statistics and walks its containers and volumes. It
// reports whether the element decoded.
func (sb *summaryBatcher) addPod(elem []byte) bool {
	slots, err := ljson.GetPaths(elem, podPaths, sb.podSlots)
	sb.podSlots = slots
	if err != nil {
		return false
	}
	ns, pod, uid := rawString(slots[pPodNamespace]), rawString(slots[pPodName]), rawString(slots[pPodUID])
	if ns == "" || pod == "" {
		// Without an identity, all such elements would share one series.
		return false
	}
	t := summaryTarget{
		ident: cadvisorIdentity{namespace: ns, pod: pod, podUID: uid},
		level: levelPod,
	}
	// available/capacity/inodes/inodesFree are not read: the kubelet copies the
	// node's rootfs numbers onto every pod, and they are exported at node level.
	ephTS := statTime(slots[pPodEphTime])
	sb.addOpt(t, metPodFilesystemUsage, slots[pPodEphUsed], ephTS, nil)
	sb.addOpt(t, metPodFilesystemInodesUsed, slots[pPodEphInodesUsed], ephTS, nil)
	// ProcessStats carries no time of its own: 0 means the scrape's.
	sb.addOpt(t, metPodProcessCount, slots[pPodProcessCount], 0, nil)

	sb.addVolumes(elem, t.ident)
	sb.addContainers(elem, t.ident)
	return true
}

// addVolumes emits one pod's volume statistics onto the POD's resource, with the
// volume named on the points. Unlike the OTel receiver it mints no resource per
// volume: service.instance.id has no volume component, so those would share one
// (job, instance) with different attributes.
func (sb *summaryBatcher) addVolumes(elem []byte, ident cadvisorIdentity) {
	t := summaryTarget{ident: ident, level: levelPod}
	err := ljson.ArrayEach(elem, func(v []byte) error {
		if !sb.addVolume(t, v) {
			sb.malformed.volumes++
		}
		return nil
	}, "volume")
	// A pod with no measured volumes has no array at all.
	if err != nil && !errors.Is(err, ljson.ErrKeyNotFound) {
		sb.malformed.volumes++
	}
}

func (sb *summaryBatcher) addVolume(t summaryTarget, v []byte) bool {
	slots, err := ljson.GetPaths(v, volumePaths, sb.volSlots)
	sb.volSlots = slots
	if err != nil {
		return false
	}
	name := rawString(slots[pVolName])
	if name == "" {
		// Indistinguishable from every other unnamed volume of the pod.
		return false
	}
	labels := append(sb.volLabels[:0], Label{Name: attrVolumeName, Value: name})
	if pvc := rawString(slots[pVolPVCName]); pvc != "" {
		labels = append(labels, Label{Name: attrPVCName, Value: pvc})
		if pns := rawString(slots[pVolPVCNamespace]); pns != "" {
			labels = append(labels, Label{Name: attrPVCNamespace, Value: pns})
		}
	}
	sb.volLabels = labels
	sb.addFS(t, volumeMetrics, slots, pVolFs, labels)
	return true
}

// addContainers emits one pod's per-container statistics, each on its own
// container resource. The kubelet never lists the pause container here.
func (sb *summaryBatcher) addContainers(elem []byte, ident cadvisorIdentity) {
	err := ljson.ArrayEach(elem, func(c []byte) error {
		if !sb.addContainer(ident, c) {
			sb.malformed.containers++
		}
		return nil
	}, "containers")
	if err != nil && !errors.Is(err, ljson.ErrKeyNotFound) {
		sb.malformed.containers++
	}
}

func (sb *summaryBatcher) addContainer(ident cadvisorIdentity, c []byte) bool {
	slots, err := ljson.GetPaths(c, containerPaths, sb.ctrSlots)
	sb.ctrSlots = slots
	if err != nil {
		return false
	}
	name := rawString(slots[pCtrName])
	if name == "" {
		return false
	}
	// A cadvisor row's identity minus the container id, which the resolver
	// supplies by matching this name in the pod document.
	ident.container = name
	t := summaryTarget{ident: ident, level: levelContainer}
	if ms := statTime(slots[pCtrStartTime]); ms != 0 {
		t.created = time.UnixMilli(ms)
	}

	rootTS := statTime(slots[pCtrRootfsTime])
	sb.addOpt(t, metContainerEphemeralUsage, slots[pCtrRootfsUsed], rootTS, fsTypeRootfs)
	sb.addOpt(t, metContainerEphemeralInodesUsed, slots[pCtrRootfsInodesUsed], rootTS, fsTypeRootfs)
	logsTS := statTime(slots[pCtrLogsTime])
	sb.addOpt(t, metContainerEphemeralUsage, slots[pCtrLogsUsed], logsTS, fsTypeLogs)
	sb.addOpt(t, metContainerEphemeralInodesUsed, slots[pCtrLogsInodesUsed], logsTS, fsTypeLogs)
	return true
}

// addNode emits the node-level block. An absent "node" key is not a fault, and a
// node object that does not decode is counted and skipped: the pods still ship.
func (sb *summaryBatcher) addNode(body []byte) error {
	node, err := ljson.Lookup(body, "node")
	if err != nil {
		if errors.Is(err, ljson.ErrKeyNotFound) {
			return nil
		}
		// Anything else is about the document: a root that is no JSON object, or
		// one broken before the key.
		return fmt.Errorf("decoding the summary document: %w", err)
	}
	slots, err := ljson.GetPaths(node, nodePaths, sb.nodeSlots)
	sb.nodeSlots = slots
	if err != nil {
		sb.malformed.node++
		return nil
	}
	if reported := rawString(slots[pNodeName]); reported != "" && reported != sb.s.cfg.Node {
		// This agent is scraping another node's kubelet, and would attribute its
		// filesystems to itself. The reported name is payload content, so it is
		// clipped and not in the key.
		sb.s.warnOnce("summarynode:"+sb.url,
			"the kubelet's /stats/summary reports a different node than this agent's -node; its statistics are being exported under this agent's node",
			"reported", clipForLog(reported), "node", sb.s.cfg.Node, "url", sb.url)
	}
	t := summaryTarget{node: true}
	sb.addFS(t, nodeFsMetrics, slots, pNodeFs, nil)
	sb.addFS(t, nodeImageFsMetrics, slots, pNodeImageFs, nil)
	sb.addFS(t, nodeContainerFsMetrics, slots, pNodeContainerFs, nil)
	rlimitTS := statTime(slots[pNodeRlimitTime])
	sb.addOpt(t, metNodeProcessCount, slots[pNodeProcessCount], rlimitTS, nil)
	sb.addOpt(t, metNodeProcessMax, slots[pNodeProcessMax], rlimitTS, nil)
	return sb.flushIfFull()
}

// The decode path tables: one GetPaths pass per element. An absent path leaves a
// nil slot, which is how "not reported" is represented.

// fsFields are the leaves of the kubelet's FsStats, in the order of the f* offsets.
var fsFields = []string{"time", "usedBytes", "availableBytes", "capacityBytes", "inodes", "inodesFree", "inodesUsed"}

const (
	fTime = iota
	fUsed
	fAvailable
	fCapacity
	fInodes
	fInodesFree
	fInodesUsed
	nFsFields
)

// fsPathsUnder returns the FsStats paths rooted at parent; none means the element
// itself, which is how VolumeStats inlines them.
func fsPathsUnder(parent ...string) [][]string {
	out := make([][]string, 0, nFsFields)
	for _, leaf := range fsFields {
		path := make([]string, 0, len(parent)+1)
		out = append(out, append(append(path, parent...), leaf))
	}
	return out
}

// Pod element (PodStats).
const (
	pPodName = iota
	pPodNamespace
	pPodUID
	pPodEphUsed
	pPodEphInodesUsed
	pPodEphTime
	pPodProcessCount
)

var podPaths = [][]string{
	pPodName:          {"podRef", "name"},
	pPodNamespace:     {"podRef", "namespace"},
	pPodUID:           {"podRef", "uid"},
	pPodEphUsed:       {"ephemeral-storage", "usedBytes"},
	pPodEphInodesUsed: {"ephemeral-storage", "inodesUsed"},
	pPodEphTime:       {"ephemeral-storage", "time"},
	pPodProcessCount:  {"process_stats", "process_count"},
}

// Container element (ContainerStats). rootfs and logs also carry the node's own
// available/capacity/inodes numbers; do not export those per container.
//
// startTime is the container's CREATION time, read only for
// Resolver.containerIncarnation.
const (
	pCtrName = iota
	pCtrStartTime
	pCtrRootfsUsed
	pCtrRootfsInodesUsed
	pCtrRootfsTime
	pCtrLogsUsed
	pCtrLogsInodesUsed
	pCtrLogsTime
)

var containerPaths = [][]string{
	pCtrName:             {"name"},
	pCtrStartTime:        {"startTime"},
	pCtrRootfsUsed:       {"rootfs", "usedBytes"},
	pCtrRootfsInodesUsed: {"rootfs", "inodesUsed"},
	pCtrRootfsTime:       {"rootfs", "time"},
	pCtrLogsUsed:         {"logs", "usedBytes"},
	pCtrLogsInodesUsed:   {"logs", "inodesUsed"},
	pCtrLogsTime:         {"logs", "time"},
}

// Volume element (VolumeStats, which inlines FsStats at the element root).
const (
	pVolFs           = 0
	pVolName         = nFsFields
	pVolPVCName      = pVolName + 1
	pVolPVCNamespace = pVolPVCName + 1
	nVolumePaths     = pVolPVCNamespace + 1
)

var volumePaths = func() [][]string {
	out := make([][]string, 0, nVolumePaths)
	out = append(out, fsPathsUnder()...)
	out = append(out, []string{"name"}, []string{"pvcRef", "name"}, []string{"pvcRef", "namespace"})
	return out
}()

// Node object (NodeStats). runtime, runtime.containerFs and rlimit are each absent
// on some nodes: nil slots, not errors.
const (
	pNodeName         = 0
	pNodeFs           = 1
	pNodeImageFs      = pNodeFs + nFsFields
	pNodeContainerFs  = pNodeImageFs + nFsFields
	pNodeProcessCount = pNodeContainerFs + nFsFields
	pNodeProcessMax   = pNodeProcessCount + 1
	pNodeRlimitTime   = pNodeProcessMax + 1
	nNodePaths        = pNodeRlimitTime + 1
)

var nodePaths = func() [][]string {
	out := make([][]string, 0, nNodePaths)
	out = append(out, []string{"nodeName"})
	out = append(out, fsPathsUnder("fs")...)
	out = append(out, fsPathsUnder("runtime", "imageFs")...)
	out = append(out, fsPathsUnder("runtime", "containerFs")...)
	// RlimitStats spells them curproc/maxpid.
	out = append(out, []string{"rlimit", "curproc"}, []string{"rlimit", "maxpid"}, []string{"rlimit", "time"})
	return out
}()

// rawString decodes one raw JSON scalar slot as a string; an absent slot, a null
// and a non-scalar read as "". The result may alias the body.
func rawString(raw []byte) string {
	s, ok := logline.RawScalarString(raw)
	if !ok {
		return ""
	}
	return s
}

// parseCount reads one optional unsigned count. It returns false for every way of
// not having a number (absent, null, unparseable, negative, non-integral, inexact)
// and true for a real zero.
func parseCount(raw []byte) (uint64, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false
	}
	f, err := ljson.ParseFloat(raw)
	if err != nil {
		return 0, false
	}
	// >= not >: ParseFloat rounds 2^53+1 down to 2^53, so a strict > would
	// accept it as a different number.
	if f < 0 || f >= maxExactCount || f != math.Trunc(f) {
		return 0, false
	}
	return uint64(f), true
}

// statTime is the stat's own timestamp in milliseconds, or 0 (the scrape time)
// when it carries none. The kubelet caches volume stats for about a minute, so the
// scrape time would fabricate freshness; an unrefreshed stat re-sends an identical
// sample, which Prometheus and Mimir accept.
func statTime(raw []byte) int64 {
	s := rawString(raw)
	if s == "" {
		return 0
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0
	}
	ms := t.UnixMilli()
	if ms <= 0 {
		return 0 // pre-epoch or unrepresentable
	}
	return ms
}
