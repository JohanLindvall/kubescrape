// SPDX-License-Identifier: MIT

package otlpingest

// The logs.rules / logMetrics / line-enrichment half of the ingest log path. It
// runs the producers' chain (internal/agent/logchain) in the same order (scrub,
// lift, enrich, log-metrics, rules) so one config selects identically however the
// line arrived. Metrics observe every record, before the rules; rules run after
// enrichment, because __severity__ selects on the enriched severity.
//
// It is not logchain.Chain, which builds records into a producer's group:
// ingested records already exist in the sender's grouping and are filtered in
// place.
//
// Senders are unauthenticated, so each bound below limits what they can cost.
// Every bind is counted in obs.IngestChainSkipped, and the records still go
// through the rules.
import (
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logenrich"
	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

const (
	// Rendering a structured body costs 14-18x its wire bytes in transient heap,
	// and rule regexes 40-70 ms per MiB of text.
	maxChainBodyBytes = 1 << 20
	// The metric store retains the whole resource per admitted series, so width is
	// sender-chosen heap. Real SDK resources carry a few dozen attributes at most.
	maxObservedResourceAttrs = 64
	// Resources of one push observed into the metric set. This slows, but cannot
	// stop, a sender minting distinct resources to fill maxCardinality.
	maxObservedResources = 256
	// Text of one map/array/bytes resource value (resourceTextView).
	maxResourceValueTextBytes = 64 << 10
)

// chainCommit holds the side effects of one push's chain that may only be applied
// once the payload is delivered (or acked because everything was dropped): a
// transient forward failure makes the sender resend, which re-runs the chain and
// would count each drop once per attempt.
//
// The log-metric observation is not staged, so ingest log metrics are observed
// once per receive attempt. Staging it would allocate a label set per record per
// rule, and the record cannot be re-read after the forward, which may mutate it.
type chainCommit struct{ dropped int64 }

func (c chainCommit) commit() {
	if c.dropped > 0 {
		obs.LogRulesDropped.Add(float64(c.dropped))
	}
}

// applyLogChain scrubs, enriches, observes and filters an ingested payload in
// place. It returns the side effects to commit after delivery, and whether
// anything is left to forward; if not, the push is acked without a send.
func (s *Server) applyLogChain(ld plog.Logs) (chainCommit, bool) {
	var cc chainCommit
	enrich := s.cfg.EnrichLines
	// chain: whether anything past the scrub reads the body. A scrub-only
	// configuration walks every record but never renders a body.
	chain := enrich || s.cfg.Rules != nil || s.cfg.LogMetrics != nil || s.cfg.LogAttrs != nil
	if s.cfg.Scrub == nil && !chain {
		return cc, ld.ResourceLogs().Len() > 0
	}
	var resolver *logchain.Resolver
	if s.cfg.Rules != nil || s.cfg.LogMetrics != nil {
		resolver = logchain.New()
	}
	// Reported once per push: a line per resource or record would be a flood whose
	// volume the sender chooses.
	var skipped chainSkips
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		rattrs := rl.Resource().Attributes()
		observe := s.cfg.LogMetrics != nil
		if observe && i >= maxObservedResources {
			obs.IngestChainSkipped.WithLabelValues(chainSkipResources).Inc()
			skipped.resources++
			observe = false
		}
		if observe && rattrs.Len() > maxObservedResourceAttrs {
			obs.IngestChainSkipped.WithLabelValues(chainSkipTooWide).Inc()
			skipped.tooWide++
			observe = false
		}
		// The resource as the rules, the metric labels and Bind read it. Its keys
		// are already unique (dedupeLogResources).
		rview := rattrs
		if resolver != nil {
			var tooLarge int
			rview, tooLarge = resourceTextView(rattrs)
			if tooLarge > 0 {
				obs.IngestChainSkipped.WithLabelValues(chainSkipValueTooLarge).Inc()
				skipped.valueTooLarge++
			}
		}
		var ruleRes pcommon.Map
		var ruleFn func(string) string
		if s.cfg.Rules != nil {
			ruleRes, ruleFn = ruleResource(rview, resolver)
		}
		// Bound once per resource, because Bind hashes the attribute set.
		var bm metrics.BoundResource
		bound := false
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			sls.At(j).LogRecords().RemoveIf(func(lr plog.LogRecord) bool {
				// Scrub the whole body first: the size bound below limits what the
				// chain reads, never what is redacted before forwarding.
				if s.cfg.Scrub != nil {
					s.scrubBody(lr.Body(), 0)
				}
				if !chain {
					return false
				}
				body, ok := chainBody(lr)
				// An over-cap string body still has a bounded prefix to read; an
				// over-cap structured one has no text.
				hasText := ok
				if !ok {
					obs.IngestChainSkipped.WithLabelValues(chainSkipBody).Inc()
					skipped.bodies++
					hasText = lr.Body().Type() == pcommon.ValueTypeStr
				}
				// Lift before anything selects on the record, as the producers do,
				// or a renamed key selects differently for pushed and tailed lines.
				var lifted logattrs.Result
				if s.cfg.LogAttrs != nil && hasText {
					lifted = s.cfg.LogAttrs.Extract(body)
					logattrs.Put(lr.Attributes(), lifted.Log)
				}
				if enrich && hasText {
					logenrich.ApplyBodyText(lr, body)
				}
				if observe {
					if !bound {
						// Bind the view, not the resource, or the store re-renders
						// the sender's structure for every series it admits.
						bm = s.cfg.LogMetrics.Bind(rview)
						bound = true
					}
					// Severity empty, as in logchain.Chain.Emit: __severity__ is a
					// rule key, not a label.
					resolver.Set(lr.Attributes(), rview, "")
					// Set clears the lifted set, so this follows every Set.
					resolver.SetLifted(lifted.Resource)
					bm.Add(resolver.ValueFn(), resolver.LabelFn(), body)
				}
				if s.cfg.Rules == nil {
					return false
				}
				resolver.Set(lr.Attributes(), ruleRes, logchain.RecordSeverity(lr))
				resolver.SetLifted(lifted.Resource)
				if s.cfg.Rules.Keep(ruleFn, body) {
					return false
				}
				cc.dropped++
				return true
			})
		}
	}
	logchain.Prune(ld)
	s.noteChainSkipped(skipped)
	return cc, ld.ResourceLogs().Len() > 0
}

// ruleResource returns the resource map the rules should resolve against for one
// pushed resource, and the rule lookup to hand logline.LineFilter.Keep.
//
// The resolver reads a resource key with a linear Get per record, so on a wide
// resource rule evaluation costs records x width, both the sender's choice. A
// resource wider than maxObservedResourceAttrs therefore gets a lazily filled
// projection holding only the keys the rules asked about, which costs one Get per
// distinct key. The resolver still does the ranking.
func ruleResource(view pcommon.Map, resolver *logchain.Resolver) (pcommon.Map, func(string) string) {
	if view.Len() <= maxObservedResourceAttrs {
		return view, resolver.RuleFn()
	}
	p := &ruleProjection{src: view, proj: pcommon.NewMap(), asked: map[string]struct{}{}, next: resolver.RuleFn()}
	return p.proj, p.lookup
}

type ruleProjection struct {
	src   pcommon.Map
	proj  pcommon.Map
	asked map[string]struct{}
	next  func(string) string
}

func (p *ruleProjection) lookup(k string) string {
	if _, ok := p.asked[k]; !ok && k != logchain.SeverityKey {
		p.asked[k] = struct{}{}
		if v, ok := p.src.Get(k); ok {
			v.CopyTo(p.proj.PutEmpty(k))
		}
	}
	return p.next(k)
}

// The reason label of obs.IngestChainSkipped, and the keys the skip warning
// throttles on.
const (
	chainSkipResources     = "resources_capped"
	chainSkipTooWide       = "resource_too_wide"
	chainSkipBody          = "body_too_large"
	chainSkipValueTooLarge = "resource_value_too_large"
)

// chainSkipReasons sizes the warning table (Server.chainSkipWarns). A table
// smaller than its key set would never warn for the reason that does not fit.
var chainSkipReasons = []string{chainSkipResources, chainSkipTooWide, chainSkipBody, chainSkipValueTooLarge}

// chainSkips tallies one push's line-derived-processing skips.
type chainSkips struct {
	resources     int
	tooWide       int
	bodies        int
	valueTooLarge int
}

const chainSkipWarnEvery = time.Minute

// noteChainSkipped warns about the bounds that degrade what a pushed record is
// observed or matched as. The data is still forwarded and the sender sees
// success, so nothing else reports it.
func (s *Server) noteChainSkipped(sk chainSkips) {
	if sk.resources == 0 && sk.tooWide == 0 && sk.bodies == 0 && sk.valueTooLarge == 0 {
		return
	}
	warn := func(reason, msg string, args ...any) {
		if allow, _ := s.chainSkipWarns.Allow(reason); !allow {
			return
		}
		s.log.Warn(msg, append([]any{"reason", reason}, args...)...)
	}
	if sk.resources > 0 {
		warn(chainSkipResources,
			"ingest: a push carried more resources than log-derived metrics observe, so the remainder's records "+
				"were NOT observed into log-derived metrics (the rules still ran on them); have the sender batch "+
				"fewer resources",
			"resources", sk.resources, "maxResources", maxObservedResources)
	}
	if sk.tooWide > 0 {
		warn(chainSkipTooWide,
			"ingest: a pushed resource declares more attributes than log-derived metrics will retain, so its "+
				"records were NOT observed into log-derived metrics (the rules still ran on them; the store "+
				"retains a serialization of the whole resource per series, so its width is retained heap)",
			"resources", sk.tooWide, "maxAttributes", maxObservedResourceAttrs)
	}
	if sk.bodies > 0 {
		warn(chainSkipBody,
			"ingest: pushed log bodies exceeded the size line-derived processing reads: a string body was "+
				"enriched, observed and rule-matched on its first maxBytes only, a structured one on an EMPTY "+
				"line — so a line-keyed rule decided on text that is not the whole record, and can have dropped it",
			"records", sk.bodies, "maxBytes", maxChainBodyBytes)
	}
	if sk.valueTooLarge > 0 {
		warn(chainSkipValueTooLarge,
			"ingest: a pushed resource carries a map/array/bytes attribute whose text exceeds what the log "+
				"chain renders, so that attribute resolved EMPTY for logs.rules and log-metric labels and is left "+
				"off the log-derived series' resource (the payload itself is forwarded unchanged)",
			"resources", sk.valueTooLarge, "maxBytes", maxResourceValueTextBytes)
	}
}

// chainBody renders the one text view of a body that enrichment, log-metrics and
// the rules share. false means the body exceeds maxChainBodyBytes: a string body
// is then cut to its bounded prefix, as the tailer does, so content rules still
// match on it. A structured one gets "", because rendering it is the
// amplification the bound prevents; its size is estimated without rendering.
func chainBody(lr plog.LogRecord) (string, bool) {
	b := lr.Body()
	if b.Type() == pcommon.ValueTypeStr {
		s := b.Str()
		if len(s) > maxChainBodyBytes {
			return clip.Runes(s, maxChainBodyBytes), false
		}
		return s, true
	}
	rem := maxChainBodyBytes
	if renderedSizeOver(b, &rem, 0) {
		return "", false
	}
	return b.AsString(), true
}

// escapedLen is what a string costs once AsString renders it as JSON, up to 6x
// its raw length. It must never under-charge, or a body estimated under the
// budget renders far past it; over-charging only skips line-derived processing
// early, which is counted.
//
// It models encoding/json without HTML escaping, because measuring means
// rendering. TestEscapedLenNeverUnderchargesTheRenderer pins it to the renderer.
func escapedLen(s string) int {
	n := len(s)
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			switch {
			case c == '"' || c == '\\', c == '\n', c == '\r', c == '\t':
				n++ // two-byte escape
			case c < 0x20:
				n += 5 // -> \u00XX
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			n += 5 // one invalid byte -> the six-byte \ufffd escape
		case r == '\u2028' || r == '\u2029':
			n += 3 // three bytes in, the six-byte \u2028 escape out
		}
		i += size
	}
	return n
}

// renderedSizeOver estimates the AsString rendering size of a value tree without
// materialising it, aborting once the budget is spent. Like escapedLen, it must
// never under-charge.
func renderedSizeOver(v pcommon.Value, rem *int, depth int) bool {
	if depth > maxBodyScrubDepth {
		// Unmeasurable is over budget: a flat cost here would let a deeply nested
		// body render in full. It is also unscrubbed below this depth, so it must
		// not reach the text view.
		*rem = -1
		return true
	}
	switch v.Type() {
	case pcommon.ValueTypeStr:
		*rem -= escapedLen(v.Str()) + 2
	case pcommon.ValueTypeBytes:
		// Padded base64, plus 4 rather than 2 for the quotes because an empty
		// value renders as null.
		*rem -= (v.Bytes().Len()+2)/3*4 + 4
	case pcommon.ValueTypeMap:
		*rem -= 2 // the braces themselves: an EMPTY map still renders {}
		over := false
		v.Map().Range(func(k string, mv pcommon.Value) bool {
			// Keys are JSON strings too; +4 is the quotes, colon and separator.
			*rem -= escapedLen(k) + 4
			over = renderedSizeOver(mv, rem, depth+1)
			return !over
		})
		if over {
			return true
		}
	case pcommon.ValueTypeSlice:
		*rem -= 2 // the brackets, as above
		sl := v.Slice()
		for i := 0; i < sl.Len(); i++ {
			*rem -= 2
			if renderedSizeOver(sl.At(i), rem, depth+1) {
				return true
			}
		}
	default:
		// Numbers, bools, empty. The longest is a negative float64 in
		// [1e-6, 1e-5), which encoding/json renders in 25 characters.
		*rem -= 26
	}
	return *rem < 0
}

// dedupeLogResources drops repeated attribute keys whenever the chain will read
// the resource through a resolver. It must run before enrichment, whose lookup is
// first-wins: deduping afterwards could forward one container.id beside the k8s.*
// attributes of another.
func (s *Server) dedupeLogResources(ld plog.Logs) {
	if s.cfg.Rules == nil && s.cfg.LogMetrics == nil {
		return
	}
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		dedupeResourceKeys(rls.At(i).Resource().Attributes())
	}
}

// dedupeResourceKeys keeps only the last entry of each repeated key. OTLP lists
// may repeat a key and pdata does not dedupe on decode; Get reads the first entry
// while the metric store renders the last, so a label lifted from the resource
// could disagree with the resource its series carries.
//
// The forwarded payload is deduped only as a side effect: metrics, traces and
// logs pushes without rules or logMetrics forward repeated keys as sent.
// Agent-built resources cannot repeat a key.
func dedupeResourceKeys(m pcommon.Map) {
	if m.Len() < 2 {
		return
	}
	dup := false
	if m.Len() <= maxObservedResourceAttrs {
		// Allocation-free path for the common case.
		var seen [maxObservedResourceAttrs]string
		n := 0
		m.Range(func(k string, _ pcommon.Value) bool {
			for i := 0; i < n; i++ {
				if seen[i] == k {
					dup = true
					return false
				}
			}
			seen[n] = k
			n++
			return true
		})
	} else {
		seen := make(map[string]struct{}, m.Len())
		m.Range(func(k string, _ pcommon.Value) bool {
			if _, ok := seen[k]; ok {
				dup = true
				return false
			}
			seen[k] = struct{}{}
			return true
		})
	}
	if !dup {
		return
	}
	// Range and RemoveIf both visit the entries in order, so the counter names
	// the same entry in both walks.
	last := make(map[string]int, m.Len())
	i := 0
	m.Range(func(k string, _ pcommon.Value) bool {
		last[k] = i
		i++
		return true
	})
	i = 0
	m.RemoveIf(func(k string, _ pcommon.Value) bool {
		drop := last[k] != i
		i++
		return drop
	})
}

// resourceTextView is the resource as the rules, the log-metric labels and Bind
// read it, and how many of its values were too large to render.
//
// A resolver reads a resource key once per record, and AsString renders a map,
// array or bytes value on every read, so the cost is value size x record count,
// both the sender's choice. Each such value is rendered once here, into a copy.
// One whose text would exceed maxResourceValueTextBytes resolves empty and is
// left off the log-derived series' resource. The forwarded payload is unchanged.
// A resource with only scalar values is returned as is.
func resourceTextView(res pcommon.Map) (pcommon.Map, int) {
	n := 0
	res.Range(func(_ string, v pcommon.Value) bool {
		if isStructuredValue(v) {
			n++
		}
		return true
	})
	if n == 0 {
		return res, 0
	}
	// Copy with CopyTo: a Put per key scans for an existing one, quadratic in the
	// sender's width. The structured values are parked first (MoveTo is O(1)) so
	// they are not deep-copied only to be replaced, then moved back.
	parked := pcommon.NewSlice()
	parked.EnsureCapacity(n)
	at := make([]int, 0, n)
	i := 0
	res.Range(func(_ string, v pcommon.Value) bool {
		if isStructuredValue(v) {
			at = append(at, i)
			v.MoveTo(parked.AppendEmpty())
		}
		i++
		return true
	})
	view := pcommon.NewMap()
	res.CopyTo(view)
	tooLarge := 0
	i, j := 0, 0
	view.Range(func(_ string, v pcommon.Value) bool {
		if j < len(at) && at[j] == i {
			pv := parked.At(j)
			rem := maxResourceValueTextBytes
			if renderedSizeOver(pv, &rem, 0) {
				tooLarge++
				v.SetStr("")
			} else {
				v.SetStr(pv.AsString())
			}
			j++
		}
		i++
		return true
	})
	i, j = 0, 0
	res.Range(func(_ string, v pcommon.Value) bool {
		if j < len(at) && at[j] == i {
			parked.At(j).MoveTo(v)
			j++
		}
		i++
		return true
	})
	return view, tooLarge
}

// isStructuredValue reports whether AsString has to RENDER v rather than
// return or format it.
func isStructuredValue(v pcommon.Value) bool {
	switch v.Type() {
	case pcommon.ValueTypeMap, pcommon.ValueTypeSlice, pcommon.ValueTypeBytes:
		return true
	}
	return false
}
