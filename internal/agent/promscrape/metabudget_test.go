// SPDX-License-Identifier: MIT

package promscrape

// Tests for the per-scrape metadata allowance (metabudget.go). Without it, lookups against
// a blackholed metadata service consume the context the export runs in, and every parsed
// statistic is lost. A refused connection returns instantly and does not show this, so
// hangingMetaSource returns only when its CONTEXT gives out.

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// hangingMetaSource accepts the connection and never answers. Every lookup parks until its
// context gives out; the total parked time is what the allowance bounds.
type hangingMetaSource struct {
	calls   atomic.Int64
	blocked atomic.Int64
}

func (h *hangingMetaSource) hang(ctx context.Context) error {
	h.calls.Add(1)
	start := time.Now()
	<-ctx.Done()
	h.blocked.Add(int64(time.Since(start)))
	return ctx.Err()
}

func (h *hangingMetaSource) PodByName(ctx context.Context, _, _ string) (*kubemeta.Pod, error) {
	return nil, h.hang(ctx)
}

func (h *hangingMetaSource) Container(ctx context.Context, _ string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	return nil, h.hang(ctx)
}

func (h *hangingMetaSource) parked() time.Duration { return time.Duration(h.blocked.Load()) }

// deadlineExporter is captureExporter that REFUSES an expired context, as both real
// transports do; ignoring it would record a payload production never sent.
type deadlineExporter struct {
	mu      sync.Mutex
	batches []pmetric.Metrics
}

func (d *deadlineExporter) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.batches = append(d.batches, md)
	return nil
}

func (d *deadlineExporter) points() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, b := range d.batches {
		n += b.DataPointCount()
	}
	return n
}

func (d *deadlineExporter) snapshot() []pmetric.Metrics {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]pmetric.Metrics(nil), d.batches...)
}

// hungScrapeBudget is short enough to keep these tests quick and long enough
// that the allowance (half of it) cannot be mistaken for scheduling noise.
const hungScrapeBudget = 600 * time.Millisecond

// A hung metadata service must cost the summary scrape its ATTRIBUTION and nothing else.
func TestSummaryScrapeSurvivesAHungMetadataService(t *testing.T) {
	body := loadSummary(t, "summary-1.30.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	meta := &hangingMetaSource{}
	exp := &deadlineExporter{}
	s := newSummaryScraper(t, srv.URL, meta, exp)
	s.cfg.Timeout, s.cfg.Interval = hungScrapeBudget, time.Hour

	start := time.Now()
	n, err := s.scrapeSummary(context.Background())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("the scrape failed against a hung metadata service: %v", err)
	}
	if n == 0 || exp.points() == 0 {
		t.Fatalf("the scrape parsed %d statistics and exported %d data points; a metadata outage must cost the join, not the data", n, exp.points())
	}
	// Lookups may park for at most half the scrape's budget, leaving the rest for the
	// conversion and the export.
	if allowed := hungScrapeBudget / metaBudgetDivisor; meta.parked() > allowed+allowed/2 {
		t.Errorf("the lookups parked for %v, past the %v allowance carved out of a %v scrape budget", meta.parked(), allowed, hungScrapeBudget)
	}
	if elapsed >= hungScrapeBudget {
		t.Errorf("the scrape took %v, i.e. its whole %v budget", elapsed, hungScrapeBudget)
	}

	// The objects carry the identity the payload itself gave them.
	pts := flattenSummary(exp.snapshot())
	var found bool
	for _, p := range pts {
		if p.res["k8s.pod.name"] == "pod1" && p.res["k8s.namespace.name"] == "ns1" {
			found = true
			// service.name keeps the series carrying a Prometheus job at all.
			if p.res["service.name"] != "pod1" {
				t.Errorf("an unresolved pod's service.name is %v, want the pod name", p.res["service.name"])
			}
		}
	}
	if !found {
		t.Error("no exported point carries the pod identity the summary payload itself named")
	}
}

// The same for the cadvisor scrape, which resolves through the same seam.
func TestCadvisorScrapeSurvivesAHungMetadataService(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(cadvisorBody))
	}))
	defer srv.Close()

	meta := &hangingMetaSource{}
	exp := &deadlineExporter{}
	s := newKubeletScraper(t, srv.URL, meta, exp, false)
	s.cfg.Timeout, s.cfg.Interval = hungScrapeBudget, time.Hour

	n, err := s.scrapeCadvisor(context.Background())
	if err != nil {
		t.Fatalf("the scrape failed against a hung metadata service: %v", err)
	}
	if n == 0 || exp.points() == 0 {
		t.Fatalf("the scrape parsed %d samples and exported %d data points; a metadata outage must cost the join, not the data", n, exp.points())
	}
	if allowed := hungScrapeBudget / metaBudgetDivisor; meta.parked() > allowed+allowed/2 {
		t.Errorf("the lookups parked for %v, past the %v allowance carved out of a %v scrape budget", meta.parked(), allowed, hungScrapeBudget)
	}
	// The rows keep their label identity, the cadvisor path's documented fallback.
	byIdent := resourcesByIdentity(mergedMetrics(exp.snapshot()))
	if _, ok := byIdent[uid1+"/"+appCID+"/app"]; !ok {
		t.Errorf("no resource carries the row's own cgroup identity; got %v", identityKeys(byIdent))
	}
}

// mergedMetrics folds every exported chunk into one pmetric.Metrics so the
// resource helpers written for a single batch apply.
func mergedMetrics(batches []pmetric.Metrics) pmetric.Metrics {
	out := pmetric.NewMetrics()
	for _, md := range batches {
		md.ResourceMetrics().MoveAndAppendTo(out.ResourceMetrics())
	}
	return out
}

func identityKeys(m map[string]pmetric.ResourceMetrics) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// The allowance bounds a hang; it does not ration ordinary lookups.
func TestScrapeStillResolvesWithTheAllowanceInPlace(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(cadvisorBody))
	}))
	defer srv.Close()

	meta := &fakeMetaSource{}
	exp := &deadlineExporter{}
	s := newKubeletScraper(t, srv.URL, meta, exp, false)
	s.cfg.Timeout, s.cfg.Interval = hungScrapeBudget, time.Hour

	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	if meta.containerCalls.Load() == 0 && meta.podCalls.Load() == 0 {
		t.Fatal("no metadata lookup was issued at all")
	}
	rm, ok := resourcesByIdentity(mergedMetrics(exp.snapshot()))[uid1+"/"+appCID+"/app"]
	if !ok {
		t.Fatal("the app container's resource is missing")
	}
	// The label fallback cannot produce an owner-derived service.name.
	if got := attrStr(rm.Resource(), "service.name"); got != "dep1" {
		t.Errorf("service.name = %q, want the owner-derived dep1 — the lookup did not resolve", got)
	}
}

// The allowance is spent by MEASURED ELAPSED TIME, and once it is gone no further lookup is
// issued: it could only take time from the export.
//
// Nothing here races the wall clock: the charge is asserted as a LOWER bound, and the
// allowance is then spent by adding to the charge directly, under a scrape budget no stall
// can exhaust.
func TestMetaLookupStopsIssuingOnceTheAllowanceIsSpent(t *testing.T) {
	s := New(Config{Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{}})
	ctx, cancel := s.scrapeContext(context.Background(), 10*time.Second, pipelineSummary)
	defer cancel()
	b := metaBudgetFrom(ctx)

	lctx, spent, may := metaLookup(ctx, nil)
	if !may {
		t.Fatal("the first lookup of a scrape was refused")
	}
	dl, ok := lctx.Deadline()
	if !ok {
		t.Fatal("a bounded lookup has no deadline")
	}
	if left := time.Until(dl); left > b.limit {
		t.Errorf("the first lookup may run for %v, past the %v allowance of a 10s scrape", left, b.limit)
	}
	const held = 20 * time.Millisecond
	time.Sleep(held)
	spent()
	if got := time.Duration(b.spent.Load()); got < held {
		t.Errorf("a lookup held for %v was charged %v: the allowance must be spent by measured elapsed time", held, got)
	}

	// Spend the rest as a blackholed lookup would, without waiting for it.
	b.spent.Add(int64(b.limit))
	if _, _, may := metaLookup(ctx, nil); may {
		t.Error("a lookup was issued after the allowance was spent")
	}
	// What is left of the scrape's context belongs to the conversion and the export.
	if err := ctx.Err(); err != nil {
		t.Errorf("the scrape context is %v after the allowance was spent", err)
	}
}

// No single lookup may take more than what is LEFT: the allowance is per scrape, not a
// timeout each lookup can claim.
//
// The earlier spending is charged directly, and the assertion is an UPPER bound on the
// second lookup's deadline, which a stall cannot break.
func TestMetaLookupClampsToTheRemainingAllowance(t *testing.T) {
	s := New(Config{Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{}})
	ctx, cancel := s.scrapeContext(context.Background(), 10*time.Second, pipelineSummary)
	defer cancel()
	b := metaBudgetFrom(ctx)

	const left = 200 * time.Millisecond
	b.spent.Add(int64(b.limit - left)) // earlier lookups took all but 200ms

	second, spent, may := metaLookup(ctx, nil)
	if !may {
		t.Fatal("a lookup was refused while the allowance still had time in it")
	}
	defer spent()
	dl, _ := second.Deadline()
	if got := time.Until(dl); got > left {
		t.Errorf("the lookup may run for %v; only %v of the %v allowance was left", got, left, b.limit)
	}
}

// A caller outside a scrape carries no allowance and is bounded only by its own context:
// internal/agent/cgroupstats reaches podMeta/containerMeta through FillContainerResource
// with its own deadline and retry policy.
func TestMetaLookupIsUnboundedWithoutAnAllowance(t *testing.T) {
	ctx := context.Background()
	lctx, spent, may := metaLookup(ctx, nil)
	defer spent()
	if !may {
		t.Fatal("a lookup outside a scrape was refused")
	}
	if lctx != ctx {
		t.Error("a lookup outside a scrape was given a derived context")
	}
	if _, ok := lctx.Deadline(); ok {
		t.Error("a lookup outside a scrape acquired a deadline")
	}
}

// A blackholed service must not be negative-cached: nothing was answered, and a cached
// "unknown" would outlive the partition.
func TestASpentAllowanceIsNotNegativeCached(t *testing.T) {
	meta := &hangingMetaSource{}
	s := New(Config{
		Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{},
		Kubelet: KubeletConfig{Meta: meta},
	})
	ctx, cancel := s.scrapeContext(context.Background(), 200*time.Millisecond, pipelineSummary)
	defer cancel()

	if p, answered := s.objects.podMeta(ctx, "ns1", "pod1", "", nil); p != nil || answered {
		t.Fatalf("a hung lookup reported (%v, answered=%v), want (nil, false)", p, answered)
	}
	if _, ok := s.objects.cacheGet(podCacheKey("ns1", "pod1", "")); ok {
		t.Error("a hung lookup was cached")
	}
	// The allowance is now spent, so the next call must not even ask.
	before := meta.calls.Load()
	if p, answered := s.objects.podMeta(ctx, "ns2", "pod2", "", nil); p != nil || answered {
		t.Errorf("a lookup past the allowance reported (%v, answered=%v), want (nil, false)", p, answered)
	}
	if got := meta.calls.Load(); got != before {
		t.Errorf("%d lookups were issued past the allowance, want none", got-before)
	}
	if _, ok := s.objects.cacheGet(podCacheKey("ns2", "pod2", "")); ok {
		t.Error("an unissued lookup was cached")
	}
}

// The unresolved and request counters say that objects went unplaced; only this line says
// why.
func TestASpentAllowanceIsWarnedAbout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf strings.Builder
		s := New(Config{
			Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{},
			Logger: slog.New(slog.NewTextHandler(&buf, nil)),
		})
		ctx, cancel := s.scrapeContext(context.Background(), 20*time.Millisecond, pipelineSummary)

		_, spent, may := metaLookup(ctx, nil)
		if !may {
			t.Fatal("the first lookup of a scrape was refused")
		}
		time.Sleep(15 * time.Millisecond)
		spent()
		for range 3 {
			if _, _, may := metaLookup(ctx, nil); may {
				t.Fatal("a lookup was issued after the allowance was spent")
			}
		}
		// The line lands when the SCRAPE ends, the only moment the shed count is final.
		if strings.Contains(buf.String(), "metadata allowance") {
			t.Errorf("the allowance was warned about mid-scrape, where the shed count is not yet final; log was %q", buf.String())
		}
		cancel()
		got := buf.String()
		for _, want := range []string{"metadata allowance", "pipeline=summary", "unattributed=3"} {
			if !strings.Contains(got, want) {
				t.Errorf("the end-of-scrape warning is missing %q; log was %q", want, got)
			}
		}
	})
}

// A scrape that never exhausted its allowance says nothing.
func TestAnUnspentAllowanceIsSilent(t *testing.T) {
	var buf strings.Builder
	s := New(Config{
		Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{},
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	})
	ctx, cancel := s.scrapeContext(context.Background(), time.Second, pipelineCadvisor)
	_, spent, may := metaLookup(ctx, nil)
	if !may {
		t.Fatal("the first lookup of a scrape was refused")
	}
	spent()
	cancel()
	if buf.Len() != 0 {
		t.Errorf("a scrape within its allowance logged %q", buf.String())
	}
}

// A scrape at the end of its budget bounds the lookup; the allowance never extends it.
func TestMetaLookupNeverOutlivesTheScrape(t *testing.T) {
	s := New(Config{Node: "node1", Targets: staticTargets{}, Exporter: &captureExporter{}})
	ctx, cancel := s.scrapeContext(context.Background(), time.Second, pipelineSummary)
	defer cancel()
	scrapeDeadline, _ := ctx.Deadline()

	lctx, spent, may := metaLookup(ctx, nil)
	defer spent()
	if !may {
		t.Fatal("the first lookup of a scrape was refused")
	}
	dl, _ := lctx.Deadline()
	if dl.After(scrapeDeadline) {
		t.Errorf("a lookup may run past the scrape's own deadline (%v > %v)", dl, scrapeDeadline)
	}
	// Cancelling the SCRAPE must cancel the lookup, or a hung one outlives its cycle.
	cancel()
	if !errors.Is(lctx.Err(), context.Canceled) {
		t.Errorf("cancelling the scrape left the lookup context at %v, want context.Canceled", lctx.Err())
	}
}
