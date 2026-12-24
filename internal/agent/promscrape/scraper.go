// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// MetricExporter sends one OTLP metrics payload.
type MetricExporter interface {
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// TargetSource lists the scrape targets for a node; implemented by
// metaclient.Client.
type TargetSource interface {
	NodeTargets(ctx context.Context, node string) ([]kubemeta.ScrapeTarget, error)
}

// AuthSource resolves scrape-auth secret references ("ns/name/key").
type AuthSource interface {
	ScrapeAuth(ctx context.Context, ref string) (string, error)
}

// Config configures the scraper.
type Config struct {
	Node     string
	Interval time.Duration
	// Timeout is the per-target scrape budget (0 or negative = the default, not
	// "no timeout": the budget is the minimum of it and the intervals, so
	// every scrape would start already expired).
	Timeout     time.Duration
	Concurrency int // concurrent target scrapes
	BatchPoints int // flush to the exporter after this many data points
	// BatchBytes flushes a chunk once its estimated OTLP size reaches this
	// many bytes (0 = the default; negative disables the bound). BatchPoints
	// alone does not bound bytes, and a collector rejects a message over its
	// receive limit whole (default 4 MiB, decompressed).
	BatchBytes   int
	MaxLineBytes int // skip exposition lines longer than this
	MaxSamples   int // abort a single scrape beyond this many samples (0 = unlimited)
	// Exemplars negotiates the OpenMetrics format and attaches exemplars to
	// counter and histogram data points.
	Exemplars bool
	// TargetHook, when set, runs over each fetched target list before
	// scheduling (the transforms file's targets: hook).
	TargetHook func([]kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget
	// DisableTargets turns off scraping of annotation-discovered pod and
	// service targets (the kubelet scrapes are configured separately).
	DisableTargets bool
	// Kubelet configures scraping of the kubelet's cadvisor and node
	// metrics endpoints.
	Kubelet KubeletConfig
	// Attrs holds the per-pipeline resource attribute builders (nil =
	// defaults).
	Attrs *attrs.Builders
	// NodeInfo supplies the agent node's metadata for attribute templates
	// (nil = name only, from Node).
	NodeInfo func() *attrs.NodeInfo
	// Filters drops/keeps scraped series per pipeline (nil = keep all).
	Filters *MetricFilters
	// Splitters re-attribute series of matching targets (kube-state-metrics
	// style) into per-object resources; they resolve metadata through
	// Kubelet.Meta.
	Splitters []*Splitter
	// HealthMetrics exports synthetic up / scrape_duration_seconds /
	// scrape_samples_scraped gauges per target after every cycle.
	HealthMetrics bool
	Logger        *slog.Logger
	Targets       TargetSource
	// Auth resolves every secret ref a monitor endpoint carries (nil = a target
	// carrying one fails its scrape).
	Auth AuthSource
	// NativeHistograms offers the protobuf exposition, the only format
	// carrying native histograms, to discovered targets.
	NativeHistograms bool
	Exporter         MetricExporter
	StartTime        time.Time // cumulative-sum start timestamp (agent start)
}

// Scraper periodically scrapes all targets of one node and exports the samples as
// OTLP metrics. Bodies are stream-parsed and exported in bounded chunks, so a
// target never resides fully in memory.
type Scraper struct {
	cfg  Config
	http *http.Client
	log  *slog.Logger

	kubeletHTTP *http.Client
	kubeletURLs kubeletURLs
	// kubeletToken is the mounted ServiceAccount token presented to the kubelet
	// (nil when Kubelet.TokenFile is unset).
	kubeletToken *bearer.File
	// objects resolves what the enriched pipelines describe (metaresolve.go).
	objects *Resolver

	// status is the last completed cycle's outcomes, for GET /debug/targets.
	status atomic.Pointer[CycleStatus]

	// tlsClients caches per-target transports by their resolved TLS material
	// (see clientFor); targets sharing a CA share a connection pool.
	tlsMu      sync.Mutex
	tlsClients map[string]tlsClientEntry

	// due holds each target's next scrape time, and targetIntervals the period of
	// each target that set one explicitly: only those may speed up the tick. Both
	// are keyed by scheduleKey and rebuilt with every target list, so vanished
	// targets drop out.
	dueMu           sync.Mutex
	due             map[string]time.Time
	targetIntervals map[string]time.Duration
	// warned dedupes per-target configuration complaints (see warnOnce).
	warned *logdedupe.Table
	// metaBudgetWarn throttles the exhausted-allowance warning (metabudget.go).
	// One gate per pipeline (metaBudgetSlot): an outage exhausts several in one
	// cycle, and a shared gate would hide all but the first.
	metaBudgetWarn [len(metaBudgetPipelines) + 1]logdedupe.Throttle
	// failWarned throttles the "scrape failed" line (failures.go). Separate from
	// warned because a failing scrape re-warns, while a configuration complaint
	// is made once per process.
	failWarned *logdedupe.Table
	// emptyTargets latches the "no scrape targets" state, so the transition and
	// the recovery are each reported once. emptyByHook is its cause: TargetHook
	// dropped what was discovered.
	emptyTargets    bool
	emptyByHook     bool
	emptyTargetWarn logdedupe.Throttle
	// The previous cycle's target count. Cycle goroutine only.
	lastTargets    int
	lastTargetsSet bool
	// lastGoodTargets is the raw list (before TargetHook) of the last successful
	// fetch, reused for up to maxStaleTargetList. It is metaclient's cached
	// value, so it is immutable: the hook must return a fresh slice. Cycle
	// goroutine only.
	lastGoodTargets []kubemeta.ScrapeTarget
	lastGoodAt      time.Time
	// fetchFail narrates a failing target-list fetch. Cycle goroutine only.
	fetchFail targetFetchState
	// Eviction-notice throttles for the two bounded per-target caches; one gate
	// per cache, so neither condition silences the other.
	tlsEvictWarn     logdedupe.Throttle
	relabelEvictWarn logdedupe.Throttle
	// healthExportWarn throttles exportHealth's failure line, which would
	// otherwise repeat every cycle of a collector outage.
	healthExportWarn logdedupe.Throttle

	// insecureHTTP serves monitor endpoints with tlsConfig.insecureSkipVerify.
	insecureHTTP *http.Client
	// authCache holds every scrape-auth secret this node has resolved, by
	// "ns/name/key", client PRIVATE KEYS included. Swept on every lookup and
	// every cycle, so the material does not outlive its use (see authToken).
	authMu    sync.Mutex
	authCache map[string]authCacheEntry
	authNow   func() time.Time // fixed at construction; injectable for expiry tests
	// authStaleWarn throttles the "serving a retained credential" warning. One
	// gate: in an outage every ref on the node takes the path at once.
	authStaleWarn logdedupe.Throttle
	relabels      relabelCache
}

// defaultScrapeTimeout matches the agent's own -scrape-timeout default.
const defaultScrapeTimeout = 15 * time.Second

// New creates a Scraper.
func New(cfg Config) *Scraper {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultScrapeTimeout
	}
	if cfg.BatchPoints <= 0 {
		cfg.BatchPoints = 10_000
	}
	if cfg.BatchBytes == 0 {
		cfg.BatchBytes = defaultBatchBytes
	}
	if cfg.MaxLineBytes <= 0 {
		cfg.MaxLineBytes = 1 << 20
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	sc := &Scraper{
		cfg:  cfg,
		http: newScrapeClient(nil, scrapeMaxIdlePerHost),
		// Only for monitor endpoints with tlsConfig.insecureSkipVerify.
		insecureHTTP: newScrapeClient(&tls.Config{InsecureSkipVerify: true}, scrapeMaxIdlePerHost),
		tlsClients:   map[string]tlsClientEntry{},
		log:          log,
		kubeletHTTP:  newKubeletHTTPClient(cfg.Kubelet, cfg.Timeout),
		kubeletURLs:  newKubeletURLs(cfg.Kubelet.Endpoint),
		objects: NewResolver(ResolverConfig{
			// Splitters need Kubelet.Meta even with the kubelet scrapes off.
			Meta: cfg.Kubelet.Meta, Node: cfg.Node, NodeInfo: cfg.NodeInfo, Attrs: cfg.Attrs,
		}),
		authCache:  make(map[string]authCacheEntry),
		authNow:    time.Now,
		warned:     logdedupe.New(maxWarnKeys, 0),
		failWarned: logdedupe.New(maxScrapeFailKeys, scrapeFailWarnEvery),
	}
	if cfg.Kubelet.TokenFile != "" {
		// Not read here: a projection that is not yet mounted must not stop the
		// agent. kubeletGet reports the error.
		sc.kubeletToken = bearer.NewFile(cfg.Kubelet.TokenFile, log)
	}
	return sc
}

// maxStaleTargetList bounds how long a failed target-list fetch is answered with
// the last successful list. Reuse exists because the metadata service is a
// singleton, so a node drain or rollout would otherwise stop every discovered
// scrape. The bound exists because pod IPs are recycled, most likely on this very
// node: until it expires, a new pod can be scraped under a dead pod's identity.
const maxStaleTargetList = 5 * time.Minute

// targetFetchWarnEvery re-states a target fetch that keeps failing.
const targetFetchWarnEvery = time.Minute

// targetFetchState narrates a failing target-list fetch: an Error on the
// transition and when the stale list expires, throttled repeats between, and an
// Info on recovery. The tick can be 1s, so an unthrottled line would flood.
type targetFetchState struct {
	failing  bool
	failures int
	since    time.Time
	warn     logdedupe.Throttle
	// reusing: the previous failed cycle reused the stale list.
	reusing bool
}

// fetchTargets returns this cycle's discovered targets (after TargetHook) and
// whether to schedule them: false only when the fetch failed with no usable
// last-known list, and the caller must then keep the existing target schedule.
//
// A reused list must not go through reportTargetSet, which would read an outage
// as discovery.
func (s *Scraper) fetchTargets(ctx context.Context) ([]kubemeta.ScrapeTarget, bool) {
	targets, err := s.cfg.Targets.NodeTargets(ctx, s.cfg.Node)
	if err == nil {
		s.noteTargetFetchRecovered(len(targets))
		s.lastGoodTargets, s.lastGoodAt = targets, time.Now()
		discovered := len(targets)
		targets = s.applyTargetHook(targets)
		s.reportTargetSet(discovered, targets)
		return targets, true
	}
	if ctx.Err() != nil {
		// Shutdown cut the fetch short: not an outage.
		return nil, false
	}
	now := time.Now()
	reuse := !s.lastGoodAt.IsZero() && now.Sub(s.lastGoodAt) < maxStaleTargetList
	s.noteTargetFetchFailed(err, reuse, now)
	if !reuse {
		return nil, false
	}
	// Run the hook again: the transforms file may have been reloaded since.
	return s.applyTargetHook(s.lastGoodTargets), true
}

func (s *Scraper) applyTargetHook(targets []kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget {
	if s.cfg.TargetHook == nil {
		return targets
	}
	// Report what the hook dropped, so a transforms-file mistake is not
	// diagnosed as a discovery problem.
	before := len(targets)
	targets = s.cfg.TargetHook(targets)
	if n := before - len(targets); n != 0 {
		s.log.Debug("the transforms file's targets: hook changed the target list",
			"node", s.cfg.Node, "targets", len(targets), "dropped", n)
	}
	return targets
}

// noteTargetFetchFailed narrates one failed fetch; see targetFetchState.
func (s *Scraper) noteTargetFetchFailed(err error, reusing bool, now time.Time) {
	f := &s.fetchFail
	f.failures++
	wasReusing := f.reusing
	f.reusing = reusing
	reuseArgs := func(args []any) []any {
		if reusing {
			return append(args, "targets", len(s.lastGoodTargets), "grace", maxStaleTargetList,
				"note", "scraping the last known target list meanwhile")
		}
		return append(args, "note", "no discovered target is scraped until the metadata service answers; the kubelet scrapes continue")
	}
	if !f.failing {
		f.failing, f.since = true, now
		// The transition claims the throttle's window, so the next cycle does not
		// repeat it.
		f.warn = logdedupe.Throttle{}
		f.warn.Allow(targetFetchWarnEvery)
		s.log.Error("fetching scrape targets failed", reuseArgs([]any{"node", s.cfg.Node, "error", err})...)
		return
	}
	outage := now.Sub(f.since).Round(time.Second)
	if wasReusing && !reusing {
		// Not throttled: from here the outage costs discovered targets data.
		s.log.Error("the last known scrape target list is too old to reuse; discovered targets are no longer scraped",
			"node", s.cfg.Node, "error", err, "failures", f.failures, "outage", outage, "grace", maxStaleTargetList)
		return
	}
	if f.warn.Allow(targetFetchWarnEvery) {
		s.log.Error("fetching scrape targets is still failing",
			reuseArgs([]any{"node", s.cfg.Node, "error", err, "failures", f.failures, "outage", outage})...)
	}
}

func (s *Scraper) noteTargetFetchRecovered(targets int) {
	f := &s.fetchFail
	if !f.failing {
		return
	}
	s.log.Info("fetching scrape targets recovered", "node", s.cfg.Node, "targets", targets,
		"failures", f.failures, "outage", time.Since(f.since).Round(time.Second))
	f.failing, f.failures, f.since, f.reusing = false, 0, time.Time{}, false
}

func (s *Scraper) cycle(ctx context.Context) {
	start := time.Now()
	// On a cadence of their own, so secrets and superseded clients are released
	// even when no target asks for them again.
	s.sweepAuthCache()
	s.sweepTLSClients()

	sem := make(chan struct{}, s.cfg.Concurrency)
	var (
		wg       sync.WaitGroup
		healthMu sync.Mutex
		outcomes []scrapeOutcome
	)
	record := func(o scrapeOutcome) {
		result := "ok"
		if !o.ok {
			result = "error"
		}
		obs.Scrapes.WithLabelValues(o.pipeline, result).Inc()
		obs.ScrapeDuration.WithLabelValues(o.pipeline).Observe(o.duration.Seconds())
		obs.ScrapeSamples.WithLabelValues(o.pipeline).Add(float64(o.samples))
		// Collected even with health metrics off, for /debug/targets.
		healthMu.Lock()
		outcomes = append(outcomes, o)
		healthMu.Unlock()
	}
	spawn := func(pipeline, url string, target *kubemeta.ScrapeTarget, scrape func(context.Context) (int, error)) bool {
		select {
		case <-ctx.Done():
			return false
		case sem <- struct{}{}:
		}
		wg.Go(func() {
			defer func() { <-sem }()
			start := time.Now()
			samples, err := scrape(ctx)
			errStr := ""
			if err != nil {
				errStr = err.Error()
			}
			record(scrapeOutcome{
				pipeline: pipeline, url: url, target: target,
				ok: err == nil, err: errStr, duration: time.Since(start), samples: samples,
			})
			if err != nil {
				key := url
				if target != nil {
					key = warnTarget(*target)
				}
				s.reportScrapeFailure(pipeline, url, key, err, ctx.Err() != nil)
			}
		})
		return true
	}
	due := make(map[string]time.Time, len(kubeletDueKeys))
	// The kubelet scrapes are scheduled too: they are the most expensive on the
	// node, and one 10s monitor would otherwise re-clock them.
	//
	// They are spawned before the target list is fetched, so a hung metadata
	// service does not delay them.
	if s.cfg.Kubelet.Endpoint != "" {
		now := time.Now()
		if s.cfg.Kubelet.Cadvisor && s.dueNow(due, start, now, dueKeyCadvisor, s.cfg.Interval) {
			spawn(pipelineCadvisor, s.kubeletURLs.cadvisor, nil, s.scrapeCadvisor)
		}
		if s.cfg.Kubelet.NodeMetrics && s.dueNow(due, start, now, dueKeyNode, s.cfg.Interval) {
			spawn(pipelineNode, s.kubeletURLs.node, nil, s.scrapeNodeMetrics)
		}
		if s.cfg.Kubelet.Summary && s.dueNow(due, start, now, dueKeySummary, s.cfg.Interval) {
			spawn(pipelineSummary, s.kubeletURLs.summary, nil, s.scrapeSummary)
		}
	}

	var targets []kubemeta.ScrapeTarget
	targetsOK := s.cfg.DisableTargets
	if !s.cfg.DisableTargets {
		targets, targetsOK = s.fetchTargets(ctx)
	}
	intervals := make(map[string]time.Duration, len(targets))
	// Read after the fetch: by how long that took, an earlier clock would judge
	// targets not due.
	now := time.Now()

	for i := range targets {
		t := targets[i]
		// Every target is scheduled, not only those with an explicit interval: the
		// loop ticks at the finest cadence any target asks for.
		iv := s.targetInterval(t)
		key := scheduleKey(t)
		if t.Interval != "" {
			// Only an explicit interval may speed the loop's tick up.
			intervals[key] = iv
		}
		if !s.dueNow(due, start, now, key, iv) {
			continue
		}
		timeout := s.targetTimeout(t, iv)
		if !spawn(pipelineTargets, t.URL, &t, func(ctx context.Context) (int, error) {
			return s.scrapeTarget(ctx, t, timeout)
		}) {
			break // ctx done; join what already started
		}
	}
	if targetsOK {
		s.setSchedule(due, intervals)
	} else {
		// Keep the target schedule: committing an empty one would re-scrape
		// everything next cycle. The kubelet due times must still be committed, or
		// an outage re-clocks the kubelet scrapes to the finest target cadence.
		s.setKubeletSchedule(due)
	}
	wg.Wait()

	s.publishStatus(outcomes, targets, targetsOK, time.Now())
	if s.cfg.HealthMetrics && len(outcomes) > 0 && ctx.Err() == nil {
		s.exportHealth(ctx, outcomes)
	}
}

// scrapeOutcome is the health record of one scrape.
type scrapeOutcome struct {
	pipeline string
	url      string
	target   *kubemeta.ScrapeTarget // nil for the kubelet scrapes
	ok       bool
	err      string
	duration time.Duration
	samples  int
}

// exportHealth emits up, scrape_duration_seconds and scrape_samples_scraped for
// every scrape of the cycle, on the target's resource.
func (s *Scraper) exportHealth(ctx context.Context, outcomes []scrapeOutcome) {
	md := pmetric.NewMetrics()
	ts := pcommon.NewTimestampFromTime(time.Now())
	for _, o := range outcomes {
		rm := md.ResourceMetrics().AppendEmpty()
		res := rm.Resource()
		if o.target != nil {
			s.fillTargetResource(res, o.url, &o.target.Pod, o.target.Service)
		} else {
			s.fillKubeletResource(res, o.pipeline, o.url)
		}
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(scopeName)
		sm.Scope().SetVersion(obs.ScopeVersion)
		gauge := func(name string, v float64) {
			m := sm.Metrics().AppendEmpty()
			m.SetName(name)
			dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
			dp.SetDoubleValue(v)
			dp.SetTimestamp(ts)
		}
		up := 0.0
		if o.ok {
			up = 1
		}
		gauge("up", up)
		gauge("scrape_duration_seconds", o.duration.Seconds())
		gauge("scrape_samples_scraped", float64(o.samples))
	}
	// Bounded because this runs on Run's un-deadlined context after the cycle's
	// scrapes: a hanging collector would hold the node's whole scrape loop.
	// Cutting retries short loses nothing, since the payload is never re-sent.
	hctx, cancel := context.WithTimeout(ctx, s.kubeletTimeout())
	defer cancel()
	// Consumed: md is fresh per cycle and never re-sent, so the transform seam
	// may run in place. The warn reads the PARENT context: shutdown stays
	// silent, but this export's own deadline expiring is worth a line.
	if err := s.cfg.Exporter.ExportMetrics(transform.Consumed(hctx), md); err != nil && ctx.Err() == nil &&
		s.healthExportWarn.Allow(scrapeFailWarnEvery) {
		s.log.Warn("exporting scrape health metrics", "error", err,
			"note", "throttled while it persists; kubescrape_export_requests_total is the ongoing signal")
	}
}

// fillTargetResource stamps url.full and builds a target's own resource
// attributes, for the scrape, health and split-self resources alike.
func (s *Scraper) fillTargetResource(res pcommon.Resource, url string, pod *kubemeta.Pod, svc *kubemeta.Service) {
	res.Attributes().PutStr("url.full", url)
	// The target's address is its instance, as in Prometheus. attrs.Identity
	// would derive it from the pod UID, and two targets on one pod would then
	// export duplicate `up` series. Identity does not overwrite it.
	if inst := targetInstance(url); inst != "" {
		res.Attributes().PutStr("service.instance.id", inst)
	}
	s.attrsFor(pipelineTargets).Build(res, attrs.Context{Pod: pod, Service: svc, Node: s.nodeInfo()})
}

// targetInstance is the host:port of a scrape URL, Prometheus' `instance`; empty
// when the URL does not parse.
func targetInstance(rawURL string) string {
	u, err := neturl.Parse(rawURL)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Host
}

func (s *Scraper) scrapeTarget(ctx context.Context, t kubemeta.ScrapeTarget, timeout time.Duration) (int, error) {
	// The metadata allowance covers a splitter's per-object enrichment.
	ctx, cancel := s.scrapeContext(ctx, timeout, pipelineTargets)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
	if err != nil {
		return 0, err
	}
	useProto := s.cfg.NativeHistograms
	switch {
	case useProto:
		req.Header.Set("Accept", acceptProto)
	case s.cfg.Exemplars:
		req.Header.Set("Accept", acceptOpenMetrics)
	default:
		req.Header.Set("Accept", acceptExposition)
	}
	if err := s.applyAuth(ctx, req, t); err != nil {
		// `auth` is a credential this agent could not resolve, unlike one the
		// target refused.
		return 0, classify(reasonAuth, err)
	}
	client, err := s.clientFor(ctx, t)
	if err != nil {
		return 0, classify(reasonTLS, err)
	}
	// Compiled before the request, so a broken monitor does not cost a full
	// scrape of every matched target each cycle.
	relabel, relabelEvicted, err := s.relabels.session(t.MetricRelabelings)
	if relabelEvicted {
		// Reported here because session evicts under the cache's mutex.
		s.warnCacheEviction(&s.relabelEvictWarn, "compiled metricRelabelings chains", maxRelabelChains,
			"more distinct rule chains are in use than the cache holds: a controller is probably minting a templated or hashed regex per monitor, so every scrape recompiles its chain")
	}
	if err != nil {
		// Name the monitor whose regex is broken: the failing target does not.
		s.warnOnce("relabel:"+warnTarget(t), "a monitor's metricRelabelings would not compile; the scrape fails rather than export series the rule asked to drop",
			"url", t.URL, "monitor", t.Monitor, "error", err)
		return 0, classify(reasonRelabel, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer drainClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return 0, &statusError{code: resp.StatusCode}
	}

	// Some exporters serve OpenMetrics regardless of Accept, so go by the
	// response.
	contentType := resp.Header.Get("Content-Type")
	openMetrics := strings.Contains(contentType, "openmetrics")
	s.reportNegotiation(t, useProto, contentType, openMetrics)

	// warnTarget, never the URL: a pod restart must not re-fire the complaints
	// or grow the dedupe table.
	warnKey := warnTarget(t)

	var cb chunker
	if sp := s.splitterFor(t.Pod); sp != nil {
		cb = newSplitBatcher(ctx, s, t, sp, time.Now())
	} else {
		cb = newBatcher(func(res pcommon.Resource) {
			s.fillTargetResource(res, t.URL, &t.Pod, t.Service)
		}, s.cfg.StartTime, time.Now())
	}
	if strings.Contains(contentType, protoContentType) {
		// Decoded only when the operator opted in: the target chooses the response
		// Content-Type, and this path materialises whole messages rather than
		// streaming them. Otherwise it is a misbehaving target; fail visibly.
		if !s.cfg.NativeHistograms {
			// Content-Type is the target's bytes, so it is clipped.
			s.warnOnce("protorefused:"+warnKey,
				"target served the protobuf exposition although this agent asked for text; refusing to decode it",
				"url", t.URL, "monitor", t.Monitor, "contentType", clipForLog(contentType), "flag", "-scrape-native-histograms")
			return 0, classify(reasonProtoRefused,
				errors.New("target served protobuf but native histograms are not enabled"))
		}
		return s.scrapeProto(ctx, resp.Body, cb, relabel, t.URL, warnKey)
	}
	return s.parseAndExportFiltered(ctx, resp.Body, openMetrics, s.cfg.Exemplars, cb, pipelineTargets, t.URL, warnKey, relabel)
}

// Pipeline identifiers.
const (
	pipelineTargets  = "targets"
	pipelineCadvisor = "cadvisor"
	pipelineNode     = "node"
	pipelineSummary  = "summary"
)

// attrsFor picks the attribute builder for a pipeline; nil means the defaults.
func (s *Scraper) attrsFor(pipeline string) *attrs.Builder {
	if s.cfg.Attrs == nil {
		return nil
	}
	switch pipeline {
	case pipelineCadvisor:
		return s.cfg.Attrs.Cadvisor
	case pipelineNode:
		return s.cfg.Attrs.Node
	case pipelineSummary:
		// Only the /stats/summary node resource and this pipeline's health gauges:
		// its pod, container and volume resources use the cadvisor builder, whose
		// series they join. Falling through to Targets would emit a second
		// up{job="kubelet"} for the node with a different value.
		return s.cfg.Attrs.Summary
	default:
		return s.cfg.Attrs.Targets
	}
}

func (s *Scraper) nodeInfo() *attrs.NodeInfo { return s.objects.node.info() }

// Resolver returns the identity resolver this Scraper's pipelines share, for
// another pipeline whose series must join theirs (internal/agent/cgroupstats).
func (s *Scraper) Resolver() *Resolver { return s.objects }
