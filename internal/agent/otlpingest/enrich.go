// SPDX-License-Identifier: MIT

// Package otlpingest receives OTLP pushed by applications (logs and metrics on the
// node agent's -ingest listeners, traces on the trace tier's application ports),
// enriches each resource with Kubernetes metadata found by a container ID or pod
// UID on the data (or, opt-in, by the connection's peer address), and hands the
// result to the shared exporter.
//
// The sender is authoritative for the descriptive attributes it declares. Resolved
// identity (k8s.namespace.name and siblings) overwrites the sender's claim, and on
// the split path a resource describing another object takes that object's identity.
// Application-facing listeners also strip the sender's Kubernetes identity claim at
// receipt (ServerConfig.ReservedAttrs).
package otlpingest

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// MetadataSource is implemented by metaclient.Client.
type MetadataSource interface {
	Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error)
	PodByUID(ctx context.Context, uid string) (*kubemeta.Pod, error)
	PodByIP(ctx context.Context, ip string) (*kubemeta.Pod, error)
}

// MetricsMode selects how metric resources are enriched.
type MetricsMode string

const (
	// MetricsResource reads the ID from the incoming resource attributes and
	// enriches the resource in place (the OTLP norm: one resource per object).
	MetricsResource MetricsMode = "resource"
	// MetricsDatapoint reads the ID from each data point's attributes and
	// splits the points into one resource per distinct object.
	MetricsDatapoint MetricsMode = "datapoint"
	// MetricsAuto enriches from the resource attributes when they attribute every
	// point correctly, and otherwise splits per data point.
	MetricsAuto MetricsMode = "auto"
)

// Config configures the enricher.
type Config struct {
	// ContainerIDKeys are the attribute keys inspected for a container ID, checked
	// first because it names the exact incarnation.
	ContainerIDKeys []string
	// PodUIDKeys are the attribute keys inspected for a pod UID.
	PodUIDKeys []string
	// Wait is how long a metadata lookup may block for not-yet-known objects
	// (0 = never block; pushed telemetry normally lags pod creation).
	Wait time.Duration
	// MetricsMode selects resource-level vs data-point enrichment.
	MetricsMode MetricsMode
	// PeerIPFallback resolves the sending pod by the connection's peer IP when the
	// resource carries no container ID or pod UID. Opt-in: NAT can rewrite peer
	// IPs, and hostNetwork senders never resolve.
	//
	// It is only correct at first receipt. Any relay of the payload presents its
	// own address, and its pod would silently get the application's telemetry.
	PeerIPFallback bool
	// PeerReject vetoes a peer-IP attribution after the lookup resolves, for an
	// address rewritten in flight: a peer that is one of the receiver's own pods is
	// not an application. A rejection is counted as peer_ip_rejected and leaves the
	// resource unenriched. nil accepts every resolution.
	PeerReject func(pod *kubemeta.Pod) bool
	// Attrs builds the k8s resource attributes (nil = built-in defaults).
	Attrs *attrs.Builder
	// NodeInfo supplies the agent node's metadata for attribute templates.
	NodeInfo func() *attrs.NodeInfo

	Meta   MetadataSource
	Logger *slog.Logger
}

// DefaultContainerIDKeys and DefaultPodUIDKeys are used when Config leaves the keys
// unset, and are the agent's flag defaults. Treat as immutable.
var (
	DefaultContainerIDKeys = []string{"container.id", "k8s.container.id"}
	DefaultPodUIDKeys      = []string{"k8s.pod.uid"}
)

func (c Config) containerIDKeys() []string {
	if len(c.ContainerIDKeys) > 0 {
		return c.ContainerIDKeys
	}
	return DefaultContainerIDKeys
}

func (c Config) podUIDKeys() []string {
	if len(c.PodUIDKeys) > 0 {
		return c.PodUIDKeys
	}
	return DefaultPodUIDKeys
}

func (c Config) metricsMode() MetricsMode {
	if c.MetricsMode == "" {
		return MetricsAuto
	}
	return c.MetricsMode
}

type Enricher struct {
	cfg             Config
	containerIDKeys []string
	podUIDKeys      []string
	mode            MetricsMode
	log             *slog.Logger

	peerWarnGate   logdedupe.Throttle
	lookupWarnGate logdedupe.Throttle
	waitWarnGate   logdedupe.Throttle
	metaWarnGate   logdedupe.Throttle
	leftWarnGate   logdedupe.Throttle
	// splitCapWarnGate is keyed by which bound bound, so neither hides the other.
	splitCapWarnGate *logdedupe.Table
}

func NewEnricher(cfg Config) *Enricher {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Enricher{
		cfg:             cfg,
		containerIDKeys: cfg.containerIDKeys(),
		podUIDKeys:      cfg.podUIDKeys(),
		mode:            cfg.metricsMode(),
		log:             log,
		// Two keys: the group cap and the copied-bytes cap (noteSplitCapped).
		splitCapWarnGate: logdedupe.New(2, lookupBudgetWarnEvery),
	}
}

// EnrichLogs enriches every resource in ld in place. The per-record half of the log
// path is the server's applyLogChain.
func (e *Enricher) EnrichLogs(ctx context.Context, ld plog.Logs) {
	cache := newReqCache()
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		e.enrichAttrs(ctx, rls.At(i).Resource().Attributes(), cache)
	}
}

// usesPeerIP reports whether this enricher ever reads the connection's peer
// address, so the transports can skip stamping it. Safe on a nil receiver.
func (e *Enricher) usesPeerIP() bool { return e != nil && e.cfg.PeerIPFallback }

// EnrichTraces enriches every resource in td in place.
func (e *Enricher) EnrichTraces(ctx context.Context, td ptrace.Traces) {
	cache := newReqCache()
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		e.enrichAttrs(ctx, rss.At(i).Resource().Attributes(), cache)
	}
}

// EnrichMetrics enriches md according to the configured mode. Export the returned
// value: when the push is regrouped, md's data points are moved into it.
func (e *Enricher) EnrichMetrics(ctx context.Context, md pmetric.Metrics) pmetric.Metrics {
	switch e.mode {
	case MetricsDatapoint:
		return e.splitAndEnrich(ctx, newReqCache(), md)
	case MetricsResource:
		e.enrichMetricResources(ctx, newReqCache(), md)
		return md
	default: // auto
		// One cache for the decision and the enrichment, so probes are not paid for
		// twice and the lookup budget spans the whole push.
		cache := newReqCache()
		if e.resourceModeSuffices(ctx, cache, md) {
			e.enrichMetricResources(ctx, cache, md)
			return md
		}
		return e.splitAndEnrich(ctx, cache, md)
	}
}

// enrichMetricResources enriches each ResourceMetrics from its own resource
// attributes.
func (e *Enricher) enrichMetricResources(ctx context.Context, cache *reqCache, md pmetric.Metrics) {
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		e.enrichAttrs(ctx, rms.At(i).Resource().Attributes(), cache)
	}
}

// enrichAttrs resolves the id on a resource's attributes a and merges the k8s
// attributes it maps to; a resource without one falls back to the connection's
// peer. The outcome is counted exactly once per call, i.e. per resource.
func (e *Enricher) enrichAttrs(ctx context.Context, a pcommon.Map, cache *reqCache) {
	tok := e.resolvableToken(ctx, cache, a)
	if tok == "" {
		// No attribute was the lookup input, so none is exempt from the overwrite.
		if built, resolved := e.peerFallback(ctx, cache); resolved {
			e.mergeAttrs(built, a, nil)
		}
		return
	}
	r := e.attrsFor(ctx, cache, tok)
	if !r.resolved {
		obs.Ingested.WithLabelValues("unresolved").Inc()
		return
	}
	obs.Ingested.WithLabelValues("enriched").Inc()
	e.mergeAttrs(r.built, a, e.lookupKeysOf(tok))
}

// valueUnder returns the first non-empty string value under keys.
func valueUnder(a pcommon.Map, keys []string) (string, bool) {
	for _, k := range keys {
		if v, ok := a.Get(k); ok && v.Str() != "" {
			return v.Str(), true
		}
	}
	return "", false
}

func (e *Enricher) hasID(a pcommon.Map) bool {
	if _, ok := valueUnder(a, e.containerIDKeys); ok {
		return true
	}
	_, ok := valueUnder(a, e.podUIDKeys)
	return ok
}

// containerID returns the container id a carries, without its runtime prefix, or
// "" when it carries none.
func (e *Enricher) containerID(a pcommon.Map) string {
	v, _ := valueUnder(a, e.containerIDKeys)
	return kubemeta.NormalizeContainerID(v)
}

func (e *Enricher) hasBothIDs(a pcommon.Map) bool {
	_, cOK := valueUnder(a, e.containerIDKeys)
	if !cOK {
		return false
	}
	_, uOK := valueUnder(a, e.podUIDKeys)
	return uOK
}

// resolvableToken picks the id token to attribute a resource or data point by, in
// every mode. It prefers the container id, which names the exact incarnation, but
// falls back to the pod uid when that does not resolve: a stale container id must
// not veto it. A lookup runs only when both kinds are present.
//
// It asks attrsFor, not the wait-free probe, so the choice cannot differ from the
// attribution that follows.
func (e *Enricher) resolvableToken(ctx context.Context, cache *reqCache, a pcommon.Map) string {
	cVal, cOK := valueUnder(a, e.containerIDKeys)
	uVal, uOK := valueUnder(a, e.podUIDKeys)
	switch {
	case cOK && uOK:
		if cTok := cache.token(tokContainer, cVal); e.attrsFor(ctx, cache, cTok).resolved {
			return cTok
		}
		return cache.token(tokPodUID, uVal)
	case cOK:
		return cache.token(tokContainer, cVal)
	case uOK:
		return cache.token(tokPodUID, uVal)
	}
	return ""
}

// buildFor renders the configured k8s resource attributes for a resolved pod and,
// when the ID named one, its container. The returned map is read-only by contract
// (see emptyAttrs), which is why it is not a copy.
func (e *Enricher) buildFor(pod *kubemeta.Pod, container *kubemeta.Container) pcommon.Map {
	r := pcommon.NewResource()
	actx := attrs.Context{Pod: pod, Container: container}
	if e.cfg.NodeInfo != nil {
		actx.Node = e.cfg.NodeInfo()
	}
	e.cfg.Attrs.Build(r, actx)
	return r.Attributes()
}

// emptyAttrs is the shared "nothing was built" map. Consumers of a built map must
// only read it.
var emptyAttrs = pcommon.NewMap()

// mergeAttrs adds src's attributes to dst. The sender stays authoritative about
// itself, except that the resolved-identity keys (attrs.ReservedIdentity) overwrite
// its claim. That is a security boundary: internal/agent/route keys tenancy on
// k8s.namespace.name, so a kept claim would export a pod's records under another
// tenant's headers.
//
// Residual: this corrects only resources the lookup resolved, and only keys the
// builder emits. Filtering k8s.namespace.name out of resourceAttributes leaves the
// sender's copy, which is why application-facing listeners also strip these keys at
// receipt (SenderIdentityStrip).
//
// by is the key set of the token kind that resolved, or nil for a peer-IP
// attribution (see resolvedWins). Use attrs.Merge, not a Put per key, which is
// quadratic in two tenant-chosen widths.
func (e *Enricher) mergeAttrs(src, dst pcommon.Map, by []string) {
	attrs.Merge(src, dst, func(k string) bool { return e.resolvedWins(k, by) })
}

// lookupKeysOf is the configured attribute-key set a token's value is read from.
func (e *Enricher) lookupKeysOf(token string) []string {
	if strings.HasPrefix(token, tokPodUID) {
		return e.podUIDKeys
	}
	return e.containerIDKeys
}

// resolvedWins reports whether the receiver's resolution of a key outranks the
// sender's claim: yes for reserved-identity keys, with two exceptions.
// SenderIdentityStrip derives from this predicate, so the two cannot disagree.
//
//   - by, the lookup keys of the kind that resolved. The answer is a function of
//     that value, and rewriting it (`cafe01` to `containerd://cafe01`) would break
//     a join key the sender uses elsewhere. The other kind is not exempt: when
//     container.id resolved, a non-matching k8s.pod.uid would leave one resource
//     naming two pods.
//   - senderControlledIdentity. Taking those would rename a resolved sender's job
//     and pin its instance to the container ID, a new series on every restart.
//
// This is for a sender's own resource. One describing another object loses the
// whole of the sender's identity instead (split.go).
func (e *Enricher) resolvedWins(k string, by []string) bool {
	if !attrs.ReservedIdentity(k) {
		return false
	}
	if slices.Contains(senderControlledIdentity, k) {
		return false
	}
	return !slices.Contains(by, k)
}

// overwriteAttrs sets src's attributes on dst, replacing what the sender set. Only
// for a resource describing an object other than the sender.
func overwriteAttrs(src, dst pcommon.Map) { attrs.Merge(src, dst, replaceAll) }

// replaceAll is a package func so that passing it costs no closure.
func replaceAll(string) bool { return true }

const peerRejectWarnEvery = time.Minute

// peerAttrs returns the k8s attributes of the pod owning the connection's peer IP,
// and whether the lookup resolved or was rejected (Config.PeerReject). It is
// resolved at most once per request: every resource shares the peer, the endpoint
// is uncacheable, and two resources of one payload must not be attributed
// differently.
func (e *Enricher) peerAttrs(ctx context.Context, cache *reqCache) (built pcommon.Map, resolved, rejected bool) {
	if cache.peerDone {
		return cache.peer, cache.peerResolved, cache.peerRejected
	}
	var ip string
	if e.cfg.PeerIPFallback {
		ip = peerIP(ctx)
	}
	if ip == "" {
		cache.peer, cache.peerDone = emptyAttrs, true
		return emptyAttrs, false, false
	}
	built = emptyAttrs
	start := time.Now()
	pod, err := e.cfg.Meta.PodByIP(ctx, ip)
	if err != nil {
		// Reported like lookupByID's failures, or a metadata service that is not
		// answering would read only as unresolved.
		e.log.Debug("ingest: pod-ip lookup failed", "peer", ip, "error", err)
		e.noteLookupFailed(ctx, err, time.Since(start))
	} else if pod != nil {
		if e.cfg.PeerReject != nil && e.cfg.PeerReject(pod) {
			rejected = true
			// Not counted here: this runs once per request, and every outcome of the
			// counter is per resource (peerFallback).
			e.warnPeerRejected(ip, pod)
		} else {
			resolved = true
			built = e.buildFor(pod, nil)
		}
	}
	cache.peer, cache.peerResolved, cache.peerRejected, cache.peerDone = built, resolved, rejected, true
	return built, resolved, rejected
}

// peerFallback is peerAttrs plus the outcome accounting, counted per resource (per
// ""-group on the split path). Both paths must count through it.
func (e *Enricher) peerFallback(ctx context.Context, cache *reqCache) (pcommon.Map, bool) {
	built, resolved, rejected := e.peerAttrs(ctx, cache)
	switch {
	case resolved:
		obs.Ingested.WithLabelValues("peer_ip").Inc()
	case rejected:
		obs.Ingested.WithLabelValues("peer_ip_rejected").Inc()
	default:
		obs.Ingested.WithLabelValues("unresolved").Inc()
	}
	return built, resolved
}

func (e *Enricher) warnPeerRejected(ip string, pod *kubemeta.Pod) {
	if !e.peerWarnGate.Allow(peerRejectWarnEvery) {
		return
	}
	e.log.Warn("refusing to attribute pushed telemetry by peer IP: the connection's source address belongs to this receiver's own workload, so it was rewritten in flight (a proxy, a mesh sidecar, or an internal hop addressed to the application port). Those resources stay unenriched; give senders a resource-level container.id or k8s.pod.uid, or make the path preserve the client address",
		"peer", ip, "namespace", pod.Namespace, "pod", pod.Name)
}

// sameObject reports whether two ID tokens name the same Kubernetes object for
// attribution. The auto-mode decision (foreignID) and the split path's
// merge-vs-overwrite choice share it so the modes cannot disagree.
//
//   - Both tokens must resolve to the same pod UID. Compare the lookup result, not
//     the tokens (container.id and k8s.pod.uid can name one pod) and not the built
//     attributes, which the operator's filter can empty.
//   - Two different container names are two objects, or container B's series would
//     carry container A's identity.
//   - A pod-level token matches a container-level one of that pod: a sender with a
//     container.id resource and k8s.pod.uid points is describing itself.
func (e *Enricher) sameObject(ctx context.Context, cache *reqCache, a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	return sameResolved(e.attrsFor(ctx, cache, a), e.attrsFor(ctx, cache, b))
}

// sameResolved is sameObject's rule on two lookup outcomes.
func sameResolved(ra, rb idResult) bool {
	if !ra.resolved || !rb.resolved {
		return false
	}
	if ra.podUID == "" || rb.podUID == "" || ra.podUID != rb.podUID {
		return false
	}
	return ra.container == rb.container || ra.container == "" || rb.container == ""
}
