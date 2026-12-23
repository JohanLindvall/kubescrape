// SPDX-License-Identifier: MIT

// Package tailbuffer is the BUFFERING/DECISION half of tail sampling: it holds a
// trace's spans, calls the policy engine (agent/tailsample) once the trace has had time
// to arrive, and exports the whole trace or discards it. It runs on the trace tier's
// OWNING shard, the one place where every span of a trace is in one process.
//
// # The delivery contract: a buffered span is ACKED, not durable
//
// Unlike the rest of this repo the ack comes FIRST: holding the sender's RPC open for
// the decision window would pin one of the receiver's in-flight slots per push and
// stall every sender. So SPANS BUFFERED BUT NOT YET DECIDED ARE LOST IF THE SHARD DIES.
// The exposure is bounded:
//
//   - by TIME: a trace is decided about decisionWait after its first span, plus up to one
//     tick (tickFor), plus however long the decision loop's own EXPORT takes, because the
//     loop decides nothing while its send is in flight;
//   - by SIZE: at most maxSpans, which is sized against the container's memory limit
//     because the likeliest hard kill is an OOM (applyMemoryBudget);
//   - by SHUTDOWN: a graceful stop calls Flush, which decides every buffered trace,
//     exports the keeps, and LATCHES the buffer, so a push that outlives the receivers'
//     stop is decided inside its own take rather than buffered where nothing will flush
//     it.
//
// kubescrape_tail_sampling_buffered_spans is what a hard kill would lose.
//
// A decided keep is marked otlpexport.Own. With -buffer-dir it is then SPOOLED and
// survives a collector outage; without, it is retried a few times, then dropped and
// counted (kubescrape_tail_sampling_spans_total{outcome="lost"}). Spans of an
// already-decided trace ride out on the receiving goroutine, where a failed send fails
// the push and the sender retries.
//
// Spooling at buffer time was rejected: it puts an fsync in the ack path, writes every
// span to protect the few a sampler keeps, and a FIFO queue cannot retire a payload
// until every trace in it is decided.
//
// # Composition: tail sampling sits at the BOTTOM
//
//	pair the edge -> RED metrics -> head sample -> TAIL SAMPLE -> export
//
// The service-graph and span-metrics taps count REQUESTS, so they must see 100% of
// spans, not the sampled subset. The head sampler (agent/tracesample) hashes the trace
// id the same way as tailsample's probabilistic policy, so the two NEST rather than
// compound (tailsample.TestProbabilisticNestsWithTheHeadSampler). Its keepErrors and
// keepSlowerThan are per SPAN, so with them on a trace can arrive here as a fragment.
//
// # Bounds
//
// Three, all hard. At a bound the OLDEST trace is DECIDED EARLY on the spans present
// rather than evicted unjudged: tailsample treats a partial trace as a lower bound, so
// a slow trace can be missed but none is lost blind. Early decisions are counted by the
// bound that caused them.
package tailbuffer

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// sendAttempts bounds the retry of one export of spans that came out of the BUFFER
// (sendOwned). They are already acked, so there is no sender to retry; but the decision
// loop owes every other trace its decision, and a push holds its sender's in-flight
// slot.
const sendAttempts = 3

const sendBackoff = 250 * time.Millisecond

// warnEvery throttles the failed-export warnings.
const warnEvery = 30 * time.Second

// TracesExporter is the downstream exporter.
type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// Buffer assembles traces, decides them and forwards the keeps.
//
// One mutex guards everything. No export may happen while it is held: a slow collector
// would serialise every sender behind one send.
type Buffer struct {
	ev   *tailsample.Evaluator
	next TracesExporter
	set  settings
	tick time.Duration
	log  *slog.Logger
	now  func() time.Time // injectable for tests

	mu sync.Mutex
	// flushed latches when Flush's drain runs and is never cleared: nothing flushes the
	// buffer again, so a span buffered afterwards would be lost behind an ack. take
	// consults it to decide a post-Flush push's traces on the spot. Under mu, so a push
	// lands either before the drain or after the latch.
	flushed bool
	trace   map[pcommon.TraceID]*bufTrace
	// order is the arrival FIFO. Every trace waits the same decisionWait, so first-seen
	// order IS deadline order. Entries are removed lazily: a decided trace's slot stays
	// until it reaches the front, where `gone` skips it.
	order []*bufTrace
	head  int
	spans int
	cache *decisionCache
	// res and cur group the payload being received: source ResourceSpans and ScopeSpans
	// to their per-trace destinations. Reused across calls, under mu, so a receive
	// allocates no maps.
	res map[pcommon.TraceID]ptrace.ResourceSpans
	cur map[pcommon.TraceID]ptrace.ScopeSpans
	// scratch is the span view handed to Decide, refilled per decision. The evaluator
	// neither retains nor mutates it.
	scratch []tailsample.Span

	// Counters resolved once at New, so the hot paths pay no label lookup. byPolicy is
	// pre-populated from Evaluator.Names(), so a policy that keeps nothing still has a
	// series.
	byPolicy   map[string]policyCounters
	spansKept  *metrics.RegCounter
	spansDrop  *metrics.RegCounter
	spansLost  *metrics.RegCounter
	lateKept   *metrics.RegCounter
	lateDrop   *metrics.RegCounter
	earlyCount [numEarlyReasons]*metrics.RegCounter // nil at reasonNone
	// earlyPending accumulates early decisions per reason since the last drain that
	// REPORTED them; earlyWarn throttles that report on earlyEvery, a field so tests
	// can drive it. The decision path runs per trace under the mutex, so it only
	// counts; the sweep logs.
	earlyPending [numEarlyReasons]int
	earlyWarn    logdedupe.Throttle
	earlyEvery   time.Duration
	// slowestExport is the longest decision-loop export, in nanoseconds, in the window
	// takeEarlyLocked describes. A slow collector fills the buffer, so an early
	// decision may be caused by EXPORT LATENCY rather than a small bound. Atomic: it is
	// written after the send, with mu released, and Flush can race a Run sweep.
	slowestExport atomic.Int64

	// TWO gates for the failed-export lines, never one: nackWarn reports a NACK, where
	// nothing is lost because the sender retransmits, and lossWarn reports spans
	// DESTROYED. Sharing a gate would let the frequent harmless line suppress the loss
	// report.
	nackWarn logdedupe.Throttle
	lossWarn logdedupe.Throttle
}

// policyCounters is one policy's two decision counters.
type policyCounters struct{ keep, drop *metrics.RegCounter }

type bufTrace struct {
	id    pcommon.TraceID
	td    ptrace.Traces
	spans int
	first time.Time
	// gone marks the entry removed from the map, so its stale slot in `order` is
	// skipped.
	gone bool
}

// New builds a Buffer in front of next. It compiles the policy list, so config errors
// surface here.
func New(cfg Config, next TracesExporter, log *slog.Logger) (*Buffer, error) {
	if !cfg.Enabled() {
		return nil, errors.New("tail sampling: no policies configured")
	}
	set, err := cfg.settings()
	if err != nil {
		return nil, err
	}
	ev, err := tailsample.New(cfg.Config)
	if err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	// Deliberately NOT in Config.Validate, which touches no filesystem.
	limit, source := memLimit()
	if err := applyMemoryBudget(&set, cfg.MaxSpans > 0, limit, source, log); err != nil {
		return nil, err
	}
	b := &Buffer{
		ev:         ev,
		next:       next,
		set:        set,
		tick:       tickFor(set.wait),
		log:        log,
		now:        time.Now,
		trace:      make(map[pcommon.TraceID]*bufTrace, 1024),
		cache:      newDecisionCache(set.cacheSize, set.cacheTTL),
		res:        make(map[pcommon.TraceID]ptrace.ResourceSpans, 64),
		cur:        make(map[pcommon.TraceID]ptrace.ScopeSpans, 64),
		byPolicy:   make(map[string]policyCounters),
		spansKept:  obs.TailSampleSpans.WithLabelValues("kept"),
		spansDrop:  obs.TailSampleSpans.WithLabelValues("dropped"),
		spansLost:  obs.TailSampleSpans.WithLabelValues("lost"),
		lateKept:   obs.TailSampleLate.WithLabelValues("kept"),
		lateDrop:   obs.TailSampleLate.WithLabelValues("dropped"),
		earlyEvery: earlyWarnEvery,
	}
	// "" is the default drop when no policy had an opinion. It gets a series too.
	for _, name := range append(ev.Names(), "") {
		b.byPolicy[name] = policyCounters{
			keep: obs.TailSampleTraces.WithLabelValues("keep", policyLabel(name)),
			drop: obs.TailSampleTraces.WithLabelValues("drop", policyLabel(name)),
		}
	}
	for r := reasonNone + 1; r < numEarlyReasons; r++ {
		b.earlyCount[r] = obs.TailSampleEarly.WithLabelValues(r.String())
	}
	return b, nil
}

// policyLabel renders an unattributed decision as tailsample.NoPolicyLabel: in
// Prometheus an empty label value is the same as no label.
func policyLabel(name string) string {
	if name == "" {
		return tailsample.NoPolicyLabel
	}
	return name
}

// tickFor sizes the decision loop's cadence from the window. The clamps stop a tiny
// window from spinning and a long one from letting a due trace sit for minutes.
func tickFor(wait time.Duration) time.Duration {
	d := wait / 4
	if d < 100*time.Millisecond {
		return 100 * time.Millisecond
	}
	if d > time.Second {
		return time.Second
	}
	return d
}

func (b *Buffer) Wait() time.Duration { return b.set.wait }

// Stats snapshots what the buffer is holding, which is what a hard kill would lose.
type Stats struct {
	Traces int
	Spans  int
}

func (b *Buffer) Stats() Stats {
	if b == nil {
		return Stats{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return Stats{Traces: len(b.trace), Spans: b.spans}
}

// ExportTraces buffers every span whose trace has not been decided yet and forwards
// those whose trace was decided KEEP. It returns after copying, WITHOUT waiting for the
// decision; see the package doc.
//
// Its error is the forward of spans the SENDER still holds (late spans, and spans
// decided on arrival). Failing the push lets the sender's retry recover them at the
// cost of duplicates. They are never marked otlpexport.Own nor counted lost, and their
// tallies wait for this push's ack.
//
// Spans that came out of the BUFFER in the same send (`mine`, an early decision forced
// by a bound) are ours and leave through sendOwned, so the push can hold its in-flight
// slot for sendAttempts attempts. Counting them lost can slightly over-report: an
// early-decided trace may include spans from THIS push, which the retry re-delivers.
func (b *Buffer) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if td.SpanCount() == 0 {
		return nil
	}
	r := b.take(td)
	if r.out.spans > 0 {
		if r.mine > 0 {
			if err := b.sendOwned(ctx, &r.out, r.mine); err != nil {
				// sendOwned counted and reported the `mine` spans. NACK the rest of the
				// payload: it is the sender's.
				return err
			}
		} else if err := b.next.ExportTraces(ctx, r.out.td); err != nil {
			// Only the sender's spans rode this send, so nothing is lost and no tally
			// moves.
			b.warn(&b.nackWarn, "forwarding tail-sampled spans failed; the push is NACKed and the sender's retry re-presents them (nothing is lost here)",
				"spans", r.out.spans, "error", err)
			return err
		}
	}
	// This push is acked. The sender's spans are tallied only now: a NACKed push is
	// retransmitted whole, so counting at receive time would count them once per
	// attempt.
	if r.lateDropped > 0 {
		b.lateDrop.Add(float64(r.lateDropped))
	}
	if r.late > 0 {
		b.lateKept.Add(float64(r.late))
	}
	if r.heldDropped > 0 {
		b.spansDrop.Add(float64(r.heldDropped))
	}
	if r.mine+r.heldKept > 0 {
		b.spansKept.Add(float64(r.mine + r.heldKept))
	}
	return nil
}

// received is one push's walk: the payload to forward and how its spans divide by who
// still holds a copy.
type received struct {
	out outbound
	// late and lateDropped are spans of already-decided traces that followed a cached
	// keep / drop verdict. The sender still holds them.
	late, lateDropped int
	// mine is the spans an early decision took out of the BUFFER. Nobody else holds
	// them.
	mine int
	// heldKept and heldDropped are THIS push's spans decided on arrival (after Flush
	// latched the buffer, or because they carry no trace id). The sender still holds
	// them.
	heldKept, heldDropped int
}

// take is the receive path's whole critical section: one walk that buffers, classifies
// and enforces.
func (b *Buffer) take(td ptrace.Traces) (r received) {
	now := b.now()

	b.mu.Lock()
	defer b.mu.Unlock()

	// unkeyed is this push's pseudo-trace of spans with no trace id. It is decided at
	// the end of the walk and never cached: the all-zero id would merge unrelated
	// senders' spans into one trace and hand one sender's verdict to all the others.
	var unkeyed *bufTrace
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		clear(b.res)
		var lateRS ptrace.ResourceSpans
		haveRS := false
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			ss := sss.At(j)
			clear(b.cur)
			var lateSS ptrace.ScopeSpans
			haveSS := false
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				sp := spans.At(k)
				id := sp.TraceID()
				if id.IsEmpty() {
					// No enforce, for the post-Flush reason below.
					unkeyed = b.add(id, sp, rs, ss, now)
					continue
				}
				if keep, ok := b.cache.get(id, now); ok {
					// A second Decide would re-charge rateLimiting and could answer
					// differently, so apply the cached verdict.
					if !keep {
						r.lateDropped++
						continue
					}
					if !haveRS {
						lateRS = r.out.dest().ResourceSpans().AppendEmpty()
						rs.Resource().CopyTo(lateRS.Resource())
						lateRS.SetSchemaUrl(rs.SchemaUrl())
						haveRS = true
					}
					if !haveSS {
						lateSS = lateRS.ScopeSpans().AppendEmpty()
						ss.Scope().CopyTo(lateSS.Scope())
						lateSS.SetSchemaUrl(ss.SchemaUrl())
						haveSS = true
					}
					sp.CopyTo(lateSS.Spans().AppendEmpty())
					r.out.spans++
					r.late++
					continue
				}
				// Not decided, or the verdict aged out of the cache: then this starts a
				// FRESH window holding only the stragglers.
				e := b.add(id, sp, rs, ss, now)
				if b.flushed {
					// Post-Flush the span is only PARKED until the end of this walk.
					// Skip enforce: occupancy is bounded by one push, and a bound
					// firing here would classify the sender's own spans as `mine`.
					continue
				}
				r.mine += b.enforce(&r.out, e, now)
			}
		}
	}
	if b.flushed {
		// Nothing will drain this buffer again, so decide everything the walk parked.
		// Every trace here IS from this push, because Flush and every later take leave
		// the buffer empty, so the verdicts ride the push's own ack.
		for e := b.frontLocked(); e != nil; e = b.frontLocked() {
			kept, dropped := b.judge(&r.out, e, now, reasonShutdown)
			r.heldKept += kept
			r.heldDropped += dropped
		}
	} else if unkeyed != nil && !unkeyed.gone {
		// Decided on arrival, not early: no window would assemble more of it. (gone: a
		// bound took it out mid-walk, so its spans are already in `mine`.)
		kept, dropped := b.judge(&r.out, unkeyed, now, reasonNone)
		r.heldKept += kept
		r.heldDropped += dropped
	}
	return r
}

// add copies one span into its trace's buffer, creating the trace and the destination
// groups as needed.
//
// Grouping is per (source resource, source scope, trace), one resource copy per group.
// Merging across payloads would mean comparing attribute maps under the mutex every
// sender shares, for little gain (BenchmarkAssembleByPushSize).
func (b *Buffer) add(id pcommon.TraceID, sp ptrace.Span, rs ptrace.ResourceSpans, ss ptrace.ScopeSpans, now time.Time) *bufTrace {
	e := b.trace[id]
	if e == nil {
		e = &bufTrace{id: id, td: ptrace.NewTraces(), first: now}
		b.trace[id] = e
		b.order = append(b.order, e)
	}
	dst, ok := b.cur[id]
	if !ok {
		nrs, ok := b.res[id]
		if !ok {
			nrs = e.td.ResourceSpans().AppendEmpty()
			rs.Resource().CopyTo(nrs.Resource())
			nrs.SetSchemaUrl(rs.SchemaUrl())
			b.res[id] = nrs
		}
		dst = nrs.ScopeSpans().AppendEmpty()
		ss.Scope().CopyTo(dst.Scope())
		dst.SetSchemaUrl(ss.SchemaUrl())
		b.cur[id] = dst
	}
	sp.CopyTo(dst.Spans().AppendEmpty())
	e.spans++
	b.spans++
	return e
}

// enforce applies the three memory bounds after one span was admitted, deciding early
// where one binds, and returns how many buffered spans left as a result.
//
// The two FIFO bounds decide the OLDEST trace, never the largest: it is closest to its
// natural decision, and picking the largest would punish the deep traces a tail sampler
// exists to catch.
func (b *Buffer) enforce(out *outbound, e *bufTrace, now time.Time) int {
	moved := 0
	if e.spans >= b.set.maxSpansPerTrace && !e.gone {
		moved += b.decide(out, e, now, reasonSpansPerTrace)
	}
	for len(b.trace) > b.set.maxTraces {
		n, ok := b.decideOldest(out, now, reasonMaxTraces)
		if !ok {
			break
		}
		moved += n
	}
	// Terminates: every pass removes one trace.
	for b.spans > b.set.maxSpans && len(b.trace) > 0 {
		n, ok := b.decideOldest(out, now, reasonMaxSpans)
		if !ok {
			break
		}
		moved += n
	}
	return moved
}

// decideOldest decides the front of the arrival FIFO, reporting whether there was one.
func (b *Buffer) decideOldest(out *outbound, now time.Time, reason earlyReason) (int, bool) {
	e := b.frontLocked()
	if e == nil {
		return 0, false
	}
	return b.decide(out, e, now, reason), true
}

// frontLocked returns the oldest LIVE trace in the arrival FIFO, or nil, advancing head
// past decided slots. Called with the mutex held. It does not consume the slot: the
// caller must decide the trace, which marks it gone, or it gets the same trace again.
func (b *Buffer) frontLocked() *bufTrace {
	for ; b.head < len(b.order); b.head++ {
		if e := b.order[b.head]; !e.gone {
			return e
		}
	}
	return nil
}

// decide judges one trace and tallies a DROP at once. It returns the number of spans
// that left the buffer into out (0 for a drop). Not for arrival-decided traces, whose
// drop tally must wait for the push's ack: take calls judge for those.
func (b *Buffer) decide(out *outbound, e *bufTrace, now time.Time, reason earlyReason) int {
	kept, dropped := b.judge(out, e, now, reason)
	if dropped > 0 {
		b.spansDrop.Add(float64(dropped))
	}
	return kept
}

// judge decides one trace, removes it from the buffer, remembers the verdict for late
// spans, and appends the spans to out when the verdict is keep. It returns how many
// spans were kept or dropped, and tallies the DECISION but not the spans' fate, which
// is the caller's.
//
// reason names the bound that forced an early decision. A trace whose window has
// ALREADY elapsed was only waiting for the next tick, so it is not counted early.
func (b *Buffer) judge(out *outbound, e *bufTrace, now time.Time, reason earlyReason) (kept, dropped int) {
	if reason != reasonNone && now.Sub(e.first) >= b.set.wait {
		reason = reasonNone
	}
	// The all-zero trace id names no trace: caching a verdict or a charge would hand
	// one sender's to every other id-less span.
	keyed := !e.id.IsEmpty()
	var charged tailsample.ChargedMask
	if keyed {
		charged = b.cache.charged(e.id)
	}
	b.scratch = b.scratch[:0]
	rss := e.td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		attrs := rs.Resource().Attributes()
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				b.scratch = append(b.scratch, tailsample.Span{Span: spans.At(k), Resource: attrs})
			}
		}
	}
	// Charged: budgets an earlier decision already SPENT are checked, not spent again.
	// See cache.go.
	d := b.ev.Decide(tailsample.Trace{TraceID: e.id, Spans: b.scratch, Charged: charged})
	// The elements are HANDLES that pin whole span messages. `[:0]` alone would leave
	// the tail of the largest decision so far pointing into released traces.
	clear(b.scratch)

	c, ok := b.byPolicy[d.Policy]
	if !ok { // unreachable: Names() covers every name a Decision can carry
		c = policyCounters{
			keep: obs.TailSampleTraces.WithLabelValues("keep", policyLabel(d.Policy)),
			drop: obs.TailSampleTraces.WithLabelValues("drop", policyLabel(d.Policy)),
		}
		b.byPolicy[d.Policy] = c
	}
	if d.Sampled {
		c.keep.Inc()
	} else {
		c.drop.Inc()
	}
	if reason != reasonNone {
		b.earlyCount[reason].Inc()
		b.earlyPending[reason]++ // reported by the sweep
	}

	b.remove(e)
	if keyed {
		// d.Charged, not "we decided it": only a budget that was spent may be skipped
		// next time.
		b.cache.put(e.id, d.Sampled, d.Charged, now)
	}
	if !d.Sampled {
		dropped = e.spans
		// Release the payload: the entry's POINTER stays in b.order until compact, so
		// the dropped trace would otherwise keep up to ~2x maxSpans live. (The keep
		// branch's MoveAndAppendTo does this itself.)
		//
		// The ZERO value, not ptrace.NewTraces(), which allocates on the most common
		// verdict. Nothing may read a gone entry's td.
		e.td = ptrace.Traces{}
		return 0, dropped
	}
	kept = e.spans
	e.td.ResourceSpans().MoveAndAppendTo(out.dest().ResourceSpans())
	out.spans += kept
	return kept, 0
}

// remove takes a trace out of the buffer. Its slot in `order` is skipped later. Its
// grouping entries go too, so a later span of the same trace in the SAME payload is not
// appended to a payload already moved out.
func (b *Buffer) remove(e *bufTrace) {
	if e.gone {
		return
	}
	e.gone = true
	delete(b.trace, e.id)
	delete(b.res, e.id)
	delete(b.cur, e.id)
	b.spans -= e.spans
	b.compact()
}

// compact drops the consumed prefix of the arrival FIFO once it is more than half the
// slice; without it `order` grows without bound.
func (b *Buffer) compact() {
	if b.head < len(b.order)/2 || b.head == 0 {
		return
	}
	n := copy(b.order, b.order[b.head:])
	clear(b.order[n:]) // drop the tail's references so the entries can be freed
	b.order = b.order[:n]
	b.head = 0
}

// outbound accumulates everything leaving in one payload, created lazily so a push that
// only buffers does not allocate it.
type outbound struct {
	td    ptrace.Traces
	init  bool
	spans int
}

func (o *outbound) dest() ptrace.Traces {
	if !o.init {
		o.td = ptrace.NewTraces()
		o.init = true
	}
	return o.td
}

// Run decides traces as their windows close, until ctx is cancelled. The final pass
// belongs to Flush.
func (b *Buffer) Run(ctx context.Context) {
	t := time.NewTicker(b.tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// select picks at random between two ready cases, so a pending tick could
			// start a sweep after shutdown began and take traces from Flush, which has
			// its own budget.
			if ctx.Err() != nil {
				return
			}
			b.Sweep(ctx)
		}
	}
}

// Sweep decides every trace whose window has closed and exports the keeps.
func (b *Buffer) Sweep(ctx context.Context) { b.drain(ctx, false) }

// Flush decides EVERY buffered trace immediately, exports the keeps, and leaves the
// buffer LATCHED (see flushed). Call it after the receivers have been ASKED to stop and
// before the exporter closes.
func (b *Buffer) Flush(ctx context.Context) { b.drain(ctx, true) }

// drain decides the due traces (or all of them) and sends the keeps as ONE payload.
// Deciding happens under the mutex; the send never does.
func (b *Buffer) drain(ctx context.Context, all bool) {
	if b == nil {
		return
	}
	now := b.now()
	var out outbound

	b.mu.Lock()
	if all {
		// Latch BEFORE draining, under the mutex the receive path holds: a push lands
		// either before this drain, which decides it, or sees the latch.
		b.flushed = true
	}
	// The SWEEP path drops the mutex every decideChunk decisions, because a decision
	// can be a Starlark call and every push needs this mutex. That is safe because head
	// and order are re-read every iteration, `now` is sampled once so the due set stays
	// fixed, and out is this goroutine's alone.
	//
	// Gosched makes the gap real: an Unlock followed by a Lock usually re-acquires
	// ahead of the waiter it woke.
	//
	// The FLUSH path must be ONE hold. A latched take decides every trace it finds,
	// assuming that push put them there; in a gap it would send other senders'
	// already-acked spans on ITS ack, neither owned nor counted lost.
	for !b.decideChunkLocked(&out, now, all) {
		if all {
			continue
		}
		b.mu.Unlock()
		runtime.Gosched()
		b.mu.Lock()
	}
	early, report := b.takeEarlyLocked()
	b.mu.Unlock()

	// Outside the mutex: every receive goroutine needs it.
	if report {
		b.reportEarly(early)
	}

	if out.spans == 0 {
		return
	}
	// Every span here came out of the buffer, so nobody else holds a copy: hence
	// sendOwned. Timed, because the loop decides nothing while it sends.
	start := b.now()
	err := b.sendOwned(ctx, &out, out.spans)
	b.noteExport(b.now().Sub(start))
	if err == nil {
		b.spansKept.Add(float64(out.spans))
	}
}

// sendOwned sends a payload carrying `owned` spans that came out of the BUFFER, whose
// senders are already acked, and returns the final error. Every path that sends such
// spans must use it: the payload is marked otlpexport.Own so a disk buffer spools it,
// the send ignores the caller's cancellation (sendContext), it is retried, and on the
// final failure the owned spans are counted lost and reported on the LOSS gate.
//
// out may also carry spans that are the sender's; the caller NACKs the push for those.
//
// Accepted over-report: the send may be COMPOSITE (a routing fan-out, a size split),
// and a failure after some shares landed counts every owned span as lost. The counter
// is an upper bound on loss.
func (b *Buffer) sendOwned(ctx context.Context, out *outbound, owned int) error {
	sctx, cancel := sendContext(ctx)
	defer cancel()
	err := b.sendRetry(otlpexport.Own(sctx), out.td)
	if err != nil {
		b.spansLost.Add(float64(owned))
		b.warn(&b.lossWarn, "exporting tail-sampled traces failed on the final attempt; the spans that came out of the buffer are dropped from this process (their senders were acked at buffering time) and counted lost — an upper bound: under a routed or size-split export, earlier shares may already have been delivered or spooled. Any of a push's own spans riding the same send are NACKed back to their sender",
			"spans", out.spans, "buffered", owned, "error", err)
	}
	return err
}

// noteExport folds one decision-loop export's duration into slowestExport.
func (b *Buffer) noteExport(d time.Duration) {
	for {
		cur := b.slowestExport.Load()
		if int64(d) <= cur || b.slowestExport.CompareAndSwap(cur, int64(d)) {
			return
		}
	}
}

// decideChunk bounds ONE lock hold of a sweep, and so how long a concurrent push waits.
// Smaller than servicegraph's and spanmetrics' snapChunk because each unit is a POLICY
// EVALUATION.
const decideChunk = 128

// decideChunkLocked decides at most decideChunk traces and reports whether the drain is
// FINISHED (nothing left, or the next trace is not due). Called with the mutex held and
// returns with it held.
func (b *Buffer) decideChunkLocked(out *outbound, now time.Time, all bool) bool {
	for range decideChunk {
		e := b.frontLocked()
		if e == nil {
			return true
		}
		reason := reasonNone
		if now.Sub(e.first) < b.set.wait {
			if !all {
				// The FIFO is deadline-ordered: nothing behind it is due.
				return true
			}
			reason = reasonShutdown
		}
		b.decide(out, e, now, reason)
	}
	return false
}

// sendContext is the caller's DEADLINE without its CANCELLATION. The spans have left
// the buffer, so a send cancelled by shutdown would destroy the only copy. The deadline
// stays because Flush must not outlive the shutdown budget.
//
// WithoutCancel, never context.Background(): otlpexport.Own's marker is a context
// VALUE.
func sendContext(ctx context.Context) (context.Context, context.CancelFunc) {
	sctx := context.WithoutCancel(ctx)
	if d, ok := ctx.Deadline(); ok {
		return context.WithDeadline(sctx, d)
	}
	return sctx, func() {}
}

// sendRetry exports with otlpexport.Retry's bounded backoff.
func (b *Buffer) sendRetry(ctx context.Context, td ptrace.Traces) error {
	return otlpexport.Retry(ctx, sendAttempts, sendBackoff, func() error {
		return b.next.ExportTraces(ctx, td)
	})
}

// warn logs at most once per warnEvery on the given gate; see nackWarn and lossWarn.
func (b *Buffer) warn(gate *logdedupe.Throttle, msg string, args ...any) {
	if !gate.Allow(warnEvery) {
		return
	}
	b.log.Warn(msg, args...)
}
