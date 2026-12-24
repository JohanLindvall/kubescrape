// SPDX-License-Identifier: MIT

package otlpingest

// The per-request metadata lookup layer: id tokens, the request cache with its
// budgets, and the lookups themselves.

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// tokContainer and tokPodUID prefix an ID value with its kind, so a later lookup
// knows which endpoint to use.
const (
	tokContainer = "c\x00"
	tokPodUID    = "u\x00"
)

// splitToken splits a kind-tagged token into its prefix and the raw id. Read tokens
// through it rather than slicing at a fixed offset.
func splitToken(token string) (kind, id string, ok bool) {
	if id, ok := strings.CutPrefix(token, tokContainer); ok {
		return tokContainer, id, true
	}
	if id, ok := strings.CutPrefix(token, tokPodUID); ok {
		return tokPodUID, id, true
	}
	return "", "", false
}

// reqCache is the state one push's enrichment shares across its decisions: memoised
// lookups and the budgets bounding what one request may cost. One per request: the
// Enricher is shared by concurrent handlers.
type reqCache struct {
	// started is when the push's enrichment began.
	started time.Time
	// ids memoises attribution lookups per token.
	ids map[string]idResult
	// probes memoises wait-free resolvability answers, negatives included:
	// metaclient never caches a 404, so a dead id would cost one GET per data
	// point.
	probes map[string]bool
	// counted marks tokens whose outcome has been tallied. It is separate from
	// ids, which sameObject fills without counting.
	counted map[string]struct{}
	// lookups counts all live metadata lookups (maxLookupsPerRequest);
	// probeLookups the probe half alone (maxProbeLookupsPerRequest).
	lookups      int
	probeLookups int
	// waitSpent is the time this request's attribution lookups have blocked,
	// bounded by lookupWaitBudgetFactor x Config.Wait. It is elapsed time, not
	// requested waits.
	waitSpent time.Duration
	// sendersResolved marks that every resource's own id has been attributed
	// (resolveSenders).
	sendersResolved bool

	// tokBuf is token's scratch, so a repeat id is looked up without allocating.
	tokBuf []byte
	// tokens interns the tokens resolved per data point, bounded by
	// maxInternedTokens.
	tokens map[string]string

	// peer memoises the peer-IP attribution, which is a property of the
	// connection; /v1/pod-ips itself is deliberately uncacheable (recycled IPs).
	peer         pcommon.Map
	peerResolved bool
	peerRejected bool
	peerDone     bool

	// splitGroups/splitCopied are the splitter's budgets (split.go). They live here
	// because both must span every input ResourceMetrics of one push.
	splitGroups int
	splitCopied int
}

// newReqCache allocates only what every push writes; the other maps are made by
// their writers.
func newReqCache() *reqCache {
	return &reqCache{started: time.Now(), ids: map[string]idResult{}}
}

// maxInternedTokens bounds reqCache.tokens: past the lookup budget nothing new
// resolves anyway, and interning only saves allocations.
const maxInternedTokens = maxLookupsPerRequest

// token returns the kind-tagged token prefix+val, interned for the request.
func (c *reqCache) token(prefix, val string) string {
	buf := append(c.tokBuf[:0], prefix...)
	buf = append(buf, val...)
	c.tokBuf = buf
	if t, ok := c.tokens[string(buf)]; ok {
		return t
	}
	t := string(buf)
	if len(c.tokens) < maxInternedTokens {
		if c.tokens == nil {
			c.tokens = map[string]string{}
		}
		c.tokens[t] = t
	}
	return t
}

// idResult is one token's lookup outcome. Read resolved, never whether built is
// empty: the operator's attribute filter can empty built for a resolved object, and
// must not change attribution or the outcome counts.
type idResult struct {
	built     pcommon.Map // rendered k8s attributes; may be empty for a resolved object
	resolved  bool
	podUID    string
	container string // container name; "" when the token names a whole pod
}

// maxLookupsPerRequest bounds the live metadata lookups one push may trigger. They
// run serially inside the handler, so a push naming many bogus ids would otherwise
// hold its slot and load the metadata service. Twice maxSplitGroups because one
// object may cost a probe and an attribution. Past it an id is unresolvable.
const maxLookupsPerRequest = 2 * maxSplitGroups

// maxProbeLookupsPerRequest is the share of maxLookupsPerRequest that probes may
// spend. The rest is reserved for attribution, so a push of invented point ids
// cannot leave its senders unattributed. Points carrying both id kinds spend the
// attribution share, which is why resolveSenders runs first.
const maxProbeLookupsPerRequest = maxLookupsPerRequest - maxSplitGroups

// lookupWaitBudgetFactor sizes the per-request wait-time budget for attribution
// lookups, as a multiple of Config.Wait. The count budget does not bound how long
// each lookup parks, so fabricated ids could hold a slot for count x wait. Past the
// budget a lookup runs with wait 0, which still resolves already-posted ids.
const lookupWaitBudgetFactor = 4

const lookupBudgetWarnEvery = time.Minute

// warnLookupBudget names which allowance bound: the probe share only affects the
// split/auto decision, while the request total also costs attribution.
func (e *Enricher) warnLookupBudget(exhausted string, bound int) {
	if !e.lookupWarnGate.Allow(lookupBudgetWarnEvery) {
		return
	}
	e.log.Warn("ingest: a push named more distinct ids than one request may look up; the remainder is treated as unresolvable",
		"exhausted", exhausted, "budget", bound)
}

func (e *Enricher) warnWaitBudget() {
	if !e.waitWarnGate.Allow(lookupBudgetWarnEvery) {
		return
	}
	e.log.Warn("ingest: a push's distinct ids exhausted the per-request metadata wait budget; further lookups run without waiting (already-posted ids still resolve)",
		"exhausted", "wait", "budget", lookupWaitBudgetFactor*e.cfg.Wait)
}

// noteLookupFailed warns about a lookup that failed for a reason other than the
// object being unknown. A 404 is ordinary; anything else means the metadata service
// is not answering, which the counter would show only as "unresolved".
//
// ctx is the push's own. A lookup that ended with it is reported apart: the sender
// may simply have left, or have given up on a slow service. The time since started tells,
// not that of this lookup: a push can spend its sender's patience on many lookups.
func (e *Enricher) noteLookupFailed(ctx context.Context, err error, started time.Time) {
	if metaclient.IsNotFound(err) {
		return
	}
	if gone := ctx.Err(); gone != nil && errors.Is(err, gone) {
		if e.leftWarnGate.Allow(lookupBudgetWarnEvery) {
			e.log.Warn("ingest: the sender gave up on its push while a metadata lookup was running. A short elapsed "+
				"time points at the sender; one near the sender's own timeout points at a slow or hung metadata service, "+
				"or at an -ingest-metadata-wait longer than the sender allows",
				"elapsed", time.Since(started).Round(time.Millisecond), "error", err)
		}
		return
	}
	if !e.metaWarnGate.Allow(lookupBudgetWarnEvery) {
		return
	}
	e.log.Warn("ingest: the metadata service is not answering lookups, so pushed telemetry is being forwarded "+
		"without Kubernetes attribution (it is not dropped). Check the metadata service and -metadata-endpoint",
		"error", err)
}

// resolves reports whether token names an object the metadata service knows. It is
// a probe, so it never passes Config.Wait: each waited request parks in the
// metadata service, and an unauthenticated sender could cause one per invented id.
func (e *Enricher) resolves(ctx context.Context, cache *reqCache, token string) bool {
	if r, ok := cache.ids[token]; ok {
		return r.resolved
	}
	if v, ok := cache.probes[token]; ok {
		return v
	}
	pod, _ := e.lookupByID(ctx, cache, token, 0, true)
	if cache.probes == nil {
		cache.probes = map[string]bool{}
	}
	cache.probes[token] = pod != nil
	return pod != nil
}

// attrsFor resolves and caches a token's lookup outcome without counting it, for
// callers that try more than one token per resource. It carries the configured
// wait, since a not-yet-posted id may appear within it.
func (e *Enricher) attrsFor(ctx context.Context, cache *reqCache, token string) idResult {
	if r, ok := cache.ids[token]; ok {
		return r
	}
	r := idResult{built: emptyAttrs}
	if pod, container := e.lookupByID(ctx, cache, token, e.cfg.Wait, false); pod != nil {
		r.resolved = true
		r.podUID = pod.UID
		if container != nil {
			r.container = container.Name
		}
		r.built = e.buildFor(pod, container)
	}
	cache.ids[token] = r
	return r
}

// builtAttrs is attrsFor plus the enriched/unresolved tally, once per distinct
// token per request. The tally is gated on counted, not on whether the token was
// cached: sameObject may have cached it without counting.
func (e *Enricher) builtAttrs(ctx context.Context, cache *reqCache, token string) idResult {
	r := e.attrsFor(ctx, cache, token)
	if _, counted := cache.counted[token]; !counted {
		if cache.counted == nil {
			cache.counted = map[string]struct{}{}
		}
		cache.counted[token] = struct{}{}
		if r.resolved {
			obs.Ingested.WithLabelValues("enriched").Inc()
		} else {
			obs.Ingested.WithLabelValues("unresolved").Inc()
		}
	}
	return r
}

// maxLookupIDBytes bounds the sender-supplied id a lookup is issued for; real ids
// are under 100 bytes. The id becomes a URL segment and is logged on failure, so an
// unbounded one costs a refused round trip and huge log lines. A longer id is
// unresolvable.
const maxLookupIDBytes = 256

// lookupByID resolves a token to metadata (nil pod on miss), charging the request's
// lookup budget. probe says which half of the budget the call spends.
func (e *Enricher) lookupByID(ctx context.Context, cache *reqCache, token string, wait time.Duration, probe bool) (*kubemeta.Pod, *kubemeta.Container) {
	kind, id, ok := splitToken(token)
	if !ok || len(id) > maxLookupIDBytes {
		return nil, nil
	}
	if cache.lookups >= maxLookupsPerRequest {
		e.warnLookupBudget("request", maxLookupsPerRequest)
		return nil, nil
	}
	if probe && cache.probeLookups >= maxProbeLookupsPerRequest {
		e.warnLookupBudget("probes", maxProbeLookupsPerRequest)
		return nil, nil
	}
	cache.lookups++
	if probe {
		cache.probeLookups++
	}
	if kind == tokContainer {
		md, err := e.containerLookup(ctx, cache, id, wait)
		if err != nil {
			e.log.Debug("ingest: container lookup failed", "id", clipForLog(id), "error", err)
			e.noteLookupFailed(ctx, err, cache.started)
			return nil, nil
		}
		return &md.Pod, &md.Container
	}
	pod, err := e.cfg.Meta.PodByUID(ctx, id)
	if err != nil {
		e.log.Debug("ingest: pod-uid lookup failed", "uid", clipForLog(id), "error", err)
		e.noteLookupFailed(ctx, err, cache.started)
		return nil, nil
	}
	return pod, nil
}

// containerLookup issues the container lookup, charging the request's wait-time
// budget for the time actually spent (see lookupWaitBudgetFactor).
func (e *Enricher) containerLookup(ctx context.Context, cache *reqCache, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	if wait <= 0 {
		return e.cfg.Meta.Container(ctx, id, 0)
	}
	remaining := lookupWaitBudgetFactor*e.cfg.Wait - cache.waitSpent
	if remaining <= 0 {
		e.warnWaitBudget()
		return e.cfg.Meta.Container(ctx, id, 0)
	}
	if wait > remaining {
		wait = remaining
	}
	start := time.Now()
	md, err := e.cfg.Meta.Container(ctx, id, wait)
	cache.waitSpent += time.Since(start)
	return md, err
}
