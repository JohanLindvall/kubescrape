// SPDX-License-Identifier: MIT

package obs

import (
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// Trace tier (the -service-graph shard's head sampler and span metrics).
var (
	TraceSpansDropped = Registry.CounterVec("kubescrape_trace_spans_dropped_total",
		"Ingested spans dropped by the trace sampler (probability = the consistent trace-ID decision, rate = the spans/second cap).", "reason")
	SpanMetricsDropped = Registry.Counter("kubescrape_span_metrics_dropped_total",
		"Spans not aggregated into span metrics because the dimension-cardinality cap was reached.")
	SpanMetricsEvicted = Registry.Counter("kubescrape_span_metrics_evicted_total",
		"Span-metric series dropped at export because their dimensions went unobserved for traceMetrics.staleAfter (this is what frees cardinality-cap slots).")
)

// Service-graph edges (the -service-graph shard). Each counts a place where the
// graph is incomplete, which otherwise looks like a call that never happened.
var (
	ServiceGraphDropped = Registry.Counter("kubescrape_service_graph_dropped_total",
		"Edges not aggregated because the serviceGraph.maxCardinality series cap was reached (existing edges keep reporting; a new one is lost until eviction frees a slot).")
	ServiceGraphEvicted = Registry.Counter("kubescrape_service_graph_evicted_total",
		"Edge series dropped at export because they went unobserved for serviceGraph.staleAfter (this is what frees cardinality-cap slots).")
	// Counted per span, not per edge: the partner of a span that was never stored
	// later expires unpaired, so both counters move for one lost request.
	ServiceGraphStoreFull = Registry.Counter("kubescrape_service_graph_store_full_total",
		"Spans dropped because the pairing store held serviceGraph.maxItems half-edges (the request cannot become an edge).")
	// A non-zero baseline is normal: a client half whose server is uninstrumented
	// expires by design. A rising rate means serviceGraph.wait is too short, or
	// the two halves land on different shards.
	ServiceGraphExpired = Registry.Counter("kubescrape_service_graph_expired_total",
		"Half-edges that expired after serviceGraph.wait without their partner arriving.")
	// Counts only the kinds pairing would have used, or INTERNAL spans would
	// inflate its ratio against kubescrape_service_graph_completed_total. That one
	// counts edges, so halve this one first.
	ServiceGraphUnnamed = Registry.Counter("kubescrape_service_graph_unnamed_spans_total",
		"Edge-capable spans (client/server/producer/consumer) skipped by the service-graph processor because their resource carries no service.name — nothing to name a graph node with. INTERNAL and UNSPECIFIED spans are not counted: pairing would have skipped them too. The shipped tier enriches at entry and derives service.name for every attributable sender, so a sustained rate means unattributable senders whose spans can mint no edge (they still forward to the collector; only the graph skips them); two counted spans are one lost request.")
)

// ServiceGraphUnauthorized has no label: the sender is not authenticated, so nothing
// from its request may become one.
var ServiceGraphUnauthorized = Registry.Counter("kubescrape_service_graph_unauthorized_total",
	"Pushes the trace tier's INTERNAL receiver (-service-graph-listen, -service-graph-http-listen) refused for a missing or invalid bearer token, once per push over gRPC or HTTP. A steady rate means a sibling shard's -service-graph-token-file is wrong or stale, or somebody is probing the port; a short burst right after the Secret rotates is the shards re-reading it at different times. The refusing shard counts here; a sibling whose hop was refused counts it in its own kubescrape_service_graph_sends_failed_total.")

// ServiceGraphOverBudget must stay apart from IngestRejected, whose remedies are flags
// that do not affect the internal hop.
var ServiceGraphOverBudget = Registry.Counter("kubescrape_service_graph_over_budget_total",
	"Pushes the trace tier's INTERNAL receiver (-service-graph-listen, -service-graph-http-listen) refused, once per push over gRPC or HTTP, because the forwarded spans this shard already holds fill the receiver's fixed 96 MiB budget. Nothing is lost here: the application is told to retry its whole push. A shard holds a push until the collector has answered, so a steady rate means a slow collector, or most traces hashing to this one shard. The refusing shard counts here; the sibling whose hop was refused counts it in its own kubescrape_service_graph_sends_failed_total.")

// ServiceGraphReceiveExpired is separate from ServiceGraphOverBudget because its remedy is
// on the sending side.
var ServiceGraphReceiveExpired = Registry.CounterVec("kubescrape_service_graph_receive_expired_total",
	"Pushes the trace tier's INTERNAL receiver (-service-graph-listen, -service-graph-http-listen) gave up on before it had read them, once per push over gRPC or HTTP, by reason: upload = the sender did not finish its upload in time (5s at the default receive cap) and lost its receive slot; wait = no slot came free within 10s, or the sender gave up waiting first. Nothing is lost here: the application is told to retry its whole push. A steady upload rate means a sibling shard that stalls, or a network slower than about 28 Mbit/s between shards; a wait rate means such uploads hold all the slots. The refusing shard counts here; the sibling whose hop was refused counts it in its own kubescrape_service_graph_sends_failed_total.", "reason")

// RegisterServiceGraphStats publishes the pairing store's own numbers on the shard:
// the backlog, a leading indicator for the counters above, and the completed count
// they are read against. ServiceGraphStat mirrors servicegraph.Stats because that
// package imports obs.
//
// Stats.Dropped and Stats.Unpaired are not published: the first is
// kubescrape_service_graph_store_full_total, the second is
// kubescrape_service_graph_expired_total minus the virtual-node counter.
//
// stats is sampled once per export or scrape (metrics.PerPass).
func RegisterServiceGraphStats(stats func() ServiceGraphStat) {
	stats = metrics.PerPass(Registry, stats)
	Registry.GaugeFunc("kubescrape_service_graph_pending_edges",
		"Half-edges currently awaiting their partner. serviceGraph.maxItems caps this; at the cap spans are refused (see kubescrape_service_graph_store_full_total), so the ratio against the cap is the leading indicator.",
		func() float64 { return float64(stats().Pending) })
	Registry.CounterFunc("kubescrape_service_graph_completed_total",
		"Edges completed by BOTH halves arriving within serviceGraph.wait. The denominator for the loss counters: an expiry or drop rate only means something against the rate of pairings that worked.",
		func() float64 { return float64(stats().Completed) })
	Registry.CounterFunc("kubescrape_service_graph_virtual_node_total",
		"Half-edges that expired unpaired but named their far side through serviceGraph.virtualNodePeerAttributes, and so still reached the graph (as a virtual-node edge). The remainder of kubescrape_service_graph_expired_total is the genuinely lost part — nothing named the missing side, so that request is on no edge at all.",
		func() float64 { return float64(stats().VirtualNode) })
	Registry.CounterFunc("kubescrape_service_graph_unkeyable_total",
		"Spans that could not be keyed for pairing: no trace id, or a client/producer span with no span id of its own. Never stored — every zero id shares one key space, so they would cross-pair unrelated requests into invented edges (a zero-id client span keys exactly where every ROOT SERVER span of its trace does). A moving rate means an SDK is emitting malformed spans.",
		func() float64 { return float64(stats().Unkeyable) })
}

// ServiceGraphStat is the pairing store's snapshot (servicegraph.Stats' shape).
type ServiceGraphStat struct {
	Pending     int
	Completed   uint64
	VirtualNode uint64
	Unkeyable   uint64
}

// RegisterServiceGraphResharder publishes the tier's internal hop: how a shard
// distributed pushed spans to the shards that own their traces. In
// kubescrape_export_requests_total a failed hop looks like a collector failure.
//
// stats is sampled once per export or scrape (metrics.PerPass).
func RegisterServiceGraphResharder(stats func() ServiceGraphReshardStat) {
	stats = metrics.PerPass(Registry, stats)
	Registry.CounterFunc("kubescrape_service_graph_spans_forwarded_total",
		"Spans this shard handed to ANOTHER shard because that shard owns their trace, and which it accepted. Roughly (N-1)/N of everything pushed to this pod on an N-shard tier: the remainder is kubescrape_service_graph_spans_local_total. This is the tier's internal bandwidth.",
		func() float64 { return float64(stats().SpansForwarded) })
	Registry.CounterFunc("kubescrape_service_graph_spans_local_total",
		"Spans this shard already owned and kept in-process, taking no second hop. Its ratio against the forwarded count should track 1/N for an N-shard tier; a persistent skew means the ring is unbalanced or one shard is receiving most of the pushes.",
		func() float64 { return float64(stats().SpansLocal) })
	Registry.CounterFunc("kubescrape_service_graph_spans_unkeyed_total",
		"Pushed spans with no trace id. They cannot be hashed onto the ring, so they are kept locally and exported from here; they can never pair into an edge. A moving rate means an SDK is emitting malformed spans.",
		func() float64 { return float64(stats().SpansUnkeyed) })
	Registry.CounterFunc("kubescrape_service_graph_sends_failed_total",
		"Failed internal hops (one per owning shard per batch). Every one of them FAILS the application's push — the entry shard holds the only copy of those spans — so this moves together with the senders' export errors. A transient failure fails the whole push for the sender to retry; a rate that tracks one shard means that shard is down or its token is wrong. A shard's permanent refusal of its payload loses only that share: the rest of the push is delivered and the sender is told not to retry, unless something else in the push failed transiently. The warning that names the shard says which it was.",
		func() float64 { return float64(stats().SendsFailed) })
	Registry.CounterFunc("kubescrape_service_graph_loops_blocked_total",
		"Spans in application pushes refused for carrying the internal forwarded marker: an internal hop addressed to the tier's APPLICATION port instead of its authenticated receiver, which without the refusal would re-enrich and re-shard every span on every hop until the network is the incident. Always zero in a correct deployment; anything else is a config error to fix now.",
		func() float64 { return float64(stats().LoopsBlocked) })
}

// ServiceGraphReshardStat is the resharder's snapshot (servicegraph.ReshardStats'
// shape).
type ServiceGraphReshardStat struct {
	SpansForwarded uint64
	SpansLocal     uint64
	SpansUnkeyed   uint64
	SendsFailed    uint64
	LoopsBlocked   uint64
}

// Tail sampling (the -service-graph shard's buffering layer).
var (
	TailSampleTraces = Registry.CounterVec("kubescrape_tail_sampling_traces_total",
		"Traces decided by the tail sampler, by verdict (keep, drop) and by the policy that decided. policy=\"none\" is the default drop — no policy had an opinion — which is what a policy list matching nothing looks like. Every configured policy gets its series at startup, so a policy that has never fired reads as zero rather than as absent. This counts DECISIONS: whether the kept trace then reached the collector is kubescrape_tail_sampling_spans_total.", "decision", "policy")
	TailSampleSpans = Registry.CounterVec("kubescrape_tail_sampling_spans_total",
		"Spans leaving the tail-sampling buffer, by fate: kept = the trace was sampled and the export was acked (with -buffer-dir, acked means SPOOLED — a decided keep is durable and a collector outage becomes a backlog); dropped = the trace was not sampled; lost = the final attempt to move the trace's spans out of this process failed and nothing here holds a copy any longer (the sender was acked when the spans were buffered). Under a routed or size-split export, earlier shares may already have been delivered or spooled, so lost is an UPPER BOUND on loss — it never under-counts. A moving lost rate is data loss, not back-pressure; without -buffer-dir a collector outage produces it directly, with one it means the spool itself refused the payload.", "outcome")
	TailSampleEarly = Registry.CounterVec("kubescrape_tail_sampling_early_decisions_total",
		"Traces decided BEFORE their decisionWait elapsed, by the bound that forced it (spans_per_trace, max_traces, max_spans) or shutdown (a graceful stop flushing the buffer, plus any straggler push decided on arrival after that flush). An early decision judges the spans present, so it degrades gracefully — a slow trace can be missed, a fast one is never invented — but a sustained rate against a bound means that bound is sized below the shard's span rate, or that the decision loop is stalled behind a slow export (it decides nothing while its own send is in flight, so the buffer fills); the early-decision warning's slowestDecisionExport tells the two apart. A trace whose window had already closed when a bound caught it is not counted.", "reason")
	TailSampleLate = Registry.CounterVec("kubescrape_tail_sampling_late_spans_total",
		"Spans that arrived after their trace was decided and followed the cached verdict, by outcome (kept = forwarded immediately, dropped). A large kept+dropped share means decisionWait is shorter than the spread of a trace's arrival.", "outcome")
	TailSampleCacheEvicted = Registry.Counter("kubescrape_tail_sampling_cache_evictions_total",
		"Verdicts evicted from the decision cache by its SIZE cap while still LIVE (evicting an entry already past its TTL is the cache reclaiming space, not a signal, and is not counted). A span arriving for an evicted trace starts a fresh window AND re-charges the rateLimiting and composite budgets — the cache remembers a trace was charged for as long as it holds the entry at all, so eviction is the only thing that still double-charges. Raise tailSampling.decisionCacheSize if this moves.")
)

// RegisterTailSamplingStats publishes what the tail-sampling buffer is holding.
// Buffered spans are acked but not durable, so this is what a hard kill would lose,
// and a leading indicator for the early-decision counter.
//
// stats is sampled once per export or scrape (metrics.PerPass): it takes the
// buffer's mutex, and both gauges must describe one instant.
func RegisterTailSamplingStats(stats func() TailSamplingStat) {
	stats = metrics.PerPass(Registry, stats)
	Registry.GaugeFunc("kubescrape_tail_sampling_buffered_traces",
		"Traces currently assembling in the tail-sampling buffer, awaiting their decision. tailSampling.maxTraces caps it; at the cap the oldest is decided early (kubescrape_tail_sampling_early_decisions_total).",
		func() float64 { return float64(stats().Traces) })
	Registry.GaugeFunc("kubescrape_tail_sampling_buffered_spans",
		"Spans currently held in the tail-sampling buffer. These are acked to their senders but not yet decided and not durable anywhere (a DECIDED keep is spooled when -buffer-dir is set; an undecided one is not): this is what a hard kill of this pod would lose. tailSampling.maxSpans caps it, and is itself checked against the pod's memory limit at startup — the likeliest hard kill here is the OOM this buffer causes.",
		func() float64 { return float64(stats().Spans) })
}

// TailSamplingStat is the buffer's occupancy (tailbuffer.Stats' shape).
type TailSamplingStat struct {
	Traces int
	Spans  int
}
