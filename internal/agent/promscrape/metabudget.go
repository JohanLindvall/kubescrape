// SPDX-License-Identifier: MIT

package promscrape

// The per-scrape metadata budget. Enriched pipelines resolve objects through the
// metadata service while converting, on the scrape's own context, so a service
// that blackholes connections would eat the time the export needs and lose data
// already parsed. Past the allowance lookups are no longer issued: objects keep
// their label identity and the scrape still exports.
//
// The allowance is carved out of the scrape budget rather than the export getting
// a context of its own: cycle() waits for every scrape, so an export outliving
// the scrape budget would stretch the whole node's cadence.

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// metaBudgetDivisor makes the allowance half of the scrape's budget. It must
// cover the first cycle after a restart, when nothing is cached and a 110-pod
// node issues a few hundred live lookups.
const metaBudgetDivisor = 2

// metaBudgetWarnEvery throttles the exhausted-allowance warning, per pipeline.
const metaBudgetWarnEvery = time.Minute

// metaBudgetPipelines are the pipelines with a metadata allowance (every caller
// of scrapeContext). Each owns one Scraper.metaBudgetWarn gate; the extra last
// slot is the shared fallback for a pipeline missing here, so it cannot panic.
var metaBudgetPipelines = [...]string{pipelineTargets, pipelineCadvisor, pipelineSummary}

func metaBudgetSlot(pipeline string) int {
	for i, p := range metaBudgetPipelines {
		if p == pipeline {
			return i
		}
	}
	return len(metaBudgetPipelines)
}

// metaBudget is one scrape's metadata allowance. It rides the context, not the
// Scraper, which concurrent scrapes share.
type metaBudget struct {
	limit    time.Duration
	pipeline string
	// budget is the clamped scrape budget the allowance was carved from, not
	// the configured flag (see reportMetaBudget).
	budget time.Duration
	// exhausted latches so the counter moves once per scrape, not per object.
	exhausted atomic.Bool
	// spent is measured elapsed nanoseconds. One scrape resolves on one
	// goroutine today; the atomics and shedMu keep a parallel one safe.
	spent atomic.Int64
	// shed counts the objects never asked about once the allowance ran out.
	// Nothing else reports it: a lookup not issued moves no request counter.
	shed atomic.Int64
	// shedKeys dedupes shed across the whole scrape: an object present in
	// several chunks reaches the shed path once per chunk. Allocated lazily.
	shedMu   sync.Mutex
	shedKeys map[string]struct{}
}

// firstShed records key, reporting whether this scrape had not shed it yet.
func (b *metaBudget) firstShed(key string) bool {
	b.shedMu.Lock()
	defer b.shedMu.Unlock()
	if _, seen := b.shedKeys[key]; seen {
		return false
	}
	if b.shedKeys == nil {
		b.shedKeys = make(map[string]struct{})
	}
	b.shedKeys[key] = struct{}{}
	return true
}

type metaBudgetKey struct{}

// withMetaBudget carves a scrape's metadata allowance out of its budget. Without
// one (a non-positive budget, or a caller outside a scrape) lookups are bounded
// by the caller's context alone.
func withMetaBudget(ctx context.Context, scrapeBudget time.Duration, pipeline string) context.Context {
	if scrapeBudget <= 0 {
		return ctx
	}
	return context.WithValue(ctx, metaBudgetKey{}, &metaBudget{
		budget: scrapeBudget, limit: scrapeBudget / metaBudgetDivisor, pipeline: pipeline,
	})
}

func metaBudgetFrom(ctx context.Context) *metaBudget {
	b, _ := ctx.Value(metaBudgetKey{}).(*metaBudget)
	return b
}

// remaining is what is left of the allowance, negative when overspent.
func (b *metaBudget) remaining() time.Duration {
	return b.limit - time.Duration(b.spent.Load())
}

// scrapeContext is the context an enriched scrape runs in: its timeout plus the
// metadata allowance carved out of it. The returned cancel also reports a spent
// allowance, so no entry point can forget to.
func (s *Scraper) scrapeContext(ctx context.Context, budget time.Duration, pipeline string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, budget)
	ctx = withMetaBudget(ctx, budget, pipeline)
	return ctx, func() {
		s.reportMetaBudget(ctx)
		cancel()
	}
}

// metaLookup bounds one live metadata lookup by what remains of the allowance.
// The third value is false when the allowance is spent: the caller must return
// unresolved without asking.
//
// The release charges the time taken and cancels the derived context; call it
// exactly once. Decide whether an error is worth caching from the RETURNED
// context's Err: it covers a spent allowance and a cancelled scrape, and in both
// the service said nothing.
func metaLookup(ctx context.Context, obj *objectShed) (context.Context, func(), bool) {
	b := metaBudgetFrom(ctx)
	if b == nil {
		return ctx, func() {}, true
	}
	left := b.remaining()
	if left <= 0 {
		if !b.exhausted.Swap(true) {
			obs.ScrapeMetaBudgetExhausted.WithLabelValues(b.pipeline).Inc()
		}
		// Counted per object, not per lookup: obj.charged covers the two
		// lookups of one resolution, firstShed the same object in a later chunk.
		switch {
		case obj == nil:
			b.shed.Add(1)
		case !obj.charged:
			obj.charged = true
			if b.firstShed(obj.key()) {
				b.shed.Add(1)
			}
		}
		return ctx, func() {}, false
	}
	// The clock starts before the deadline is set, so a lookup that runs into
	// its deadline is charged at least all of left.
	start := time.Now()
	lctx, cancel := context.WithTimeout(ctx, left)
	return lctx, func() {
		b.spent.Add(int64(time.Since(start)))
		cancel()
	}, true
}

// reportMetaBudget names a spent allowance, throttled, at the end of the scrape,
// when the shed count is final. It logs scrapeBudget beside the configured
// timeout because intervals clamp the budget: raising a clamped -scrape-timeout
// does not raise the allowance.
func (s *Scraper) reportMetaBudget(ctx context.Context) {
	b := metaBudgetFrom(ctx)
	if b == nil || !b.exhausted.Load() || !s.metaBudgetWarn[metaBudgetSlot(b.pipeline)].Allow(metaBudgetWarnEvery) {
		return
	}
	s.log.Warn("a scrape spent its whole metadata allowance; the objects it had left are exported with their label identity, and the scrape itself still ships",
		"pipeline", b.pipeline, "unattributed", b.shed.Load(),
		"allowance", b.limit, "scrapeBudget", b.budget,
		"scrapeTimeout", s.cfg.Timeout, "scrapeInterval", s.cfg.Interval)
}

// objectShed makes the shed count per object, since one resolution may issue two
// lookups. It holds the object's identity, not a lookup's cache key: a pod-level
// row is a different resource from a container row that shed the same pod lookup.
// It lives on the caller's stack; key() is built only on the shed path.
type objectShed struct {
	containerID, namespace, pod, uid, container string
	charged                                     bool
}

func (o *objectShed) key() string {
	var b []byte
	for _, part := range [...]string{o.containerID, o.namespace, o.pod, o.uid, o.container} {
		b = appendLP(b, part)
	}
	return string(b)
}
