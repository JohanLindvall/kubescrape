# Configuration: the trace tier

[Configuration index](CONFIGURATION.md) · [Traces invariants](AGENTS-INVARIANTS.md#traces)

- [Agent: span metrics](#agent-span-metrics)
- [Agent: service graph](#agent-service-graph)
- [Agent: trace sampling](#agent-trace-sampling)
- [Agent: tail sampling](#agent-tail-sampling)

## Agent: span metrics

The `traceMetrics` section tunes the RED metrics `-ingest-span-metrics` derives
from the spans the trace tier receives, exported on `-ingest-span-metrics-interval`
(default `1m`; a non-positive value is refused). Both the flag and this section belong on
that tier (`serviceGraph.spanMetrics` in the chart); aggregation runs on the
shard that OWNS each trace, so a span is counted exactly once however many
shards its push passed through:

```yaml
traceMetrics:
  namePrefix: traces.span.metrics   # .calls / .size / .duration
  buckets: [0.005, 0.05, 0.5, 5]    # duration histogram bounds, SECONDS
  dimensions: [http.route]          # extra span-then-resource attribute labels
  maxCardinality: 20000             # cap on distinct dimension tuples
  exemplars: true                   # per-bucket trace-id exemplars
  staleAfter: 15m                   # evict series unobserved for this long
```

The four built-in labels are `service.name`, `span.name`, `span.kind` and
`status.code`. The last two carry the OTLP proto enum spelling —
`SPAN_KIND_SERVER`, `STATUS_CODE_ERROR` — exactly as the OpenTelemetry
Collector's spanmetrics connector and Tempo's metrics-generator write them, so
Jaeger SPM and connector-shaped dashboards select on them unchanged. (Earlier
releases rendered pdata's `Server` / `Error`; a query written against those
values must be updated.) A `dimensions` entry that is empty, repeats an earlier
entry, or names one of those built-ins (or `le`, the bucket label the
Prometheus mapping generates for the duration histogram) is dropped, and
`-check-config` and every start say so.

`staleAfter` is what keeps `maxCardinality` from becoming a one-way latch: a
burst of one-off span names would otherwise fill the cap permanently and no
new service on the node would ever be measured again. Series whose dimensions
go unobserved that long are dropped at export time — the standard staleness
signal for a cumulative counter — and count into
`kubescrape_span_metrics_evicted_total`; a series that comes back is
re-created with a fresh start timestamp (the OTLP spelling of a counter
reset). Eviction only ever drops values a **delivered** export already
carried, so an export interval longer than `staleAfter`, or a failed export,
never loses observations. `"0"` disables eviction; a NEGATIVE value is refused
by `-check-config` rather than clamped, because clamping it would land on that
same `"0"` and disable the eviction the field was being set to configure. It is
parsed by the same code as `serviceGraph.staleAfter`, so the two agree.

## Agent: service graph

The **trace tier**: the workload that receives the cluster's OTLP traces,
enriches them, and derives service-graph **edge** metrics — one series per
caller→callee pair, with both sides' latency and the error count — by pairing
each request's CLIENT span with its SERVER span. Opt-in, and unlike every other
pipeline it is its own workload rather than part of the DaemonSet.

**Why its own tier.** The two halves of one request are emitted by two pods that
usually run on two different nodes, so a per-node receiver holds half of every
edge and cannot complete one no matter how the numbers are added up afterwards.
(RED span metrics are the opposite shape — each span is aggregated
independently, so cumulative counters simply sum — but they live here too,
because this is where the spans are.) So an application pushes to the tier's
Service, the shard that receives the push enriches and re-shards each span by
**trace ID** onto a ring, and the shard that owns that trace sees every span of
it: pairing, RED metrics, head sampling and the export all run there. This is
Grafana Tempo's distributor → metrics-generator split collapsed into one
workload, with Tempo's hash (FNV-1 32-bit over the trace id).

**Where applications point their SDKs:**

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://kubescrape-traces.monitoring.svc:4318
OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
# or :4317 with the default grpc protocol
```

| Flag | Default | Description |
|---|---|---|
| `-service-graph` | `false` | run the trace tier |
| `-service-graph-ingest` | `true` | accept application OTLP traces |
| `-service-graph-ingest-grpc` | `:4317` | application OTLP/gRPC listen address; empty disables |
| `-service-graph-ingest-http` | `:4318` | application OTLP/HTTP protobuf listen address (`/v1/traces`); gzip accepted; empty disables |
| `-service-graph-listen` | `:4319` | the **internal** receiver: spans a sibling shard re-sharded here. Never one of the application ports |
| `-service-graph-http-listen` | (empty) | internal OTLP/HTTP receiver, only needed with `serviceGraphShards.protocol: http` |
| `-service-graph-token-file` | (empty) | shared bearer token authenticating the **internal** hop; re-read periodically, so rotating the Secret needs no restart. **Without it the binary refuses to open that listener** |
| `-service-graph-shards` | `0` | number of shards in the tier; must equal the StatefulSet's replicas. 0 or 1 means no internal hop |
| `-service-graph-endpoint` | (empty) | the tier's governing **headless** Service (`<sts>.<ns>.svc:<port>`), from which each shard's stable per-pod name `<sts>-<ordinal>.<service>.<ns>.svc:<port>` is derived |
| `-service-graph-shard-name` | `$POD_NAME` | this shard's own name in the ring, so traces it already owns take no hop |
| `-service-graph-interval` | `1m` | export interval for the edge metrics; must be positive (`-service-graph=false` is off) |

### Two listeners, and why

The **application** ports are unauthenticated. Every instrumented pod in the
cluster is a sender, and requiring a credential from each of them is not a
bargain most fleets can make; a NetworkPolicy
(`serviceGraph.ingest.allowFrom` in the chart) is the lever that scopes them.
What that exposes, plainly: any pod that can reach those ports may push
arbitrary spans, naming any `service.name` it likes, at whatever volume it
chooses — the same bargain every unauthenticated in-cluster OTLP collector
makes.

The **internal** port is authenticated, because what arrives there is treated as
final: already enriched, already routed to its owner. An unauthenticated one
would let anything that can reach the pod put unattributed spans straight into
the collector.
A push refused for a missing or wrong token counts into
`kubescrape_service_graph_unauthorized_total` on the refusing shard.

Which port a payload arrived on is what decides its treatment — never anything
the payload claims — so the two rules that keep the topology sound are
structural rather than checks that could be wrong: **an application push is
re-sharded exactly once**, and **a re-sharded payload is never re-sharded
again** (the internal path contains no resharder and no enricher at all). As a
second line, a re-sharded payload carries the resource attribute
`kubescrape.service_graph.forwarded`, and an application port that sees it
refuses the push **permanently** and counts
`kubescrape_service_graph_loops_blocked_total`. That is the one misconfiguration
worth a runtime guard: pointing the internal hop at an application port instead
of `:4319` would otherwise re-enrich (against a peer that is now a kubescrape
pod) and re-shard every span on every pass, without bound. The owner strips the
attribute before anything else runs, so it never reaches the collector.

### Enrichment happens at first receipt

The entry shard enriches; the owner never does. This is not an optimisation but
the only correct placement: the connection's source address names the *sender*
exactly once, on the hop the sender itself opened. On the internal hop the peer
is a sibling shard, so enriching there would attribute an application's traces
to a kubescrape pod — confidently, plausibly, and wrong on every span.

`-ingest-peer-ip-fallback` (off by default) is what makes that address matter at
all: it attributes a resource carrying no `container.id`/`k8s.pod.uid` to the pod
owning the source address. A ClusterIP normally preserves the client IP
pod-to-pod, but a service mesh that terminates the connection, an ingress, or
any NAT hop replaces it. So the tier adds an explicit guard: a resolution that
names **this tier's own workload** — the same pod, or a sibling replica — is
refused and counted as
`kubescrape_ingest_resources_total{outcome="peer_ip_rejected"}`, with a
throttled log line naming the address and the pod it resolved to. Those
resources stay unenriched, which is a visible gap rather than a confident lie.
The identity comes from the self-metadata lookup the process already runs for
`-self-attributes`; before it lands nothing is refused, because inventing an
answer from a lookup that has not happened is the same mistake reversed. The
dependable alternative is for senders to set a resource-level `container.id`,
which every SDK's container detector does.

### The internal hop cannot shed

The shard that received a push holds the **only** copy of those spans, so the
hop is synchronous and failable: a transiently failed send fails the
application's push and the sender's retry is the recovery. There is no queue and no durability here —
`-buffer-dir` is deliberately not in this path, because a replayed hop would
double-count the owner's cumulative edge and RED counters. A push's shares go to
their owners **concurrently**, so a push costs its slowest hop rather than the
sum of them; the bound on concurrent hops is the entry listener's
`-ingest-max-in-flight` semaphore times the owners one push spans.

A fan-out that fails part-way is at-least-once: the split is a pure function of
the trace ID, so the sender's retry re-splits identically and the owners that
already accepted receive their share again — and they have already exported
**and counted** it (an owner's taps count after its own successful export, which
guards against the owner's failure, not a sibling's), so a re-delivered share is
counted twice. What keeps an outage of one shard from doing that on every retry
is ordering: a shard whose last hop failed transiently is sent its share
**first**, and another transient failure there refuses the push before any healthy owner has been handed
anything. The re-count is confined to the push that first discovers a failure
and to several shards being down at once. While a shard is down, every push
carrying one of its traces fails — including the traces in that push that
healthy shards own — until it returns; its arc is not handed to anyone else.

A shard that **permanently** refuses its share (it answered, but rejects the
payload) costs only that share. The other shards and the entry shard still take
theirs, and the application is then answered with a permanent error, so its SDK
reports the loss instead of resending spans that were accepted. If anything else
in the same push fails transiently, the whole push is retryable instead. The
refusing shard is not treated as down, and its warning, unlike an outage's,
does not say that the sender retries.

Failures of either kind count into `kubescrape_service_graph_sends_failed_total` (one per
refusing owner per push)
and move in step with the senders' own error rate; the split itself is visible in
`kubescrape_service_graph_spans_forwarded_total` (handed to another shard) and
`..._spans_local_total` (already ours — roughly 1/N on an N-shard tier).

Cannot shed does not mean cannot refuse. A shard holds each forwarded push until the
collector has answered, so a slow collector, or most traces hashing to one shard,
would otherwise let siblings fill its memory. The internal receiver therefore holds
at most **96 MiB** of decoded pushes, a fixed amount that is separate from the
application ports' budgets. A push over it is refused before it is decoded, with gRPC
`ResourceExhausted` or HTTP 429, and the application is told to retry: nothing is
lost, and the retry is an ordinary partial fan-out as above. Refusals count into
`kubescrape_service_graph_over_budget_total` on the refusing shard, which also warns
at most once a minute. A steady rate calls for a faster collector or more shards, not
for a flag.

* A typical push takes about 3.4 times its wire size of that budget. One that is
  larger than all of it is admitted only while the shard holds no other forwarded
  push, so raising `-ingest-grpc-max-recv-bytes` past about 26 MiB can leave the
  largest pushes waiting for a quiet moment.
* Uploads in progress are bounded separately: at the default cap, three are read at a
  time and the others wait. An upload must finish within 5 seconds, about 28 Mbit/s for
  the largest push, and a push waits at most 10 seconds for its turn. After that the
  push is refused, the application is told to retry, and
  `kubescrape_service_graph_receive_expired_total{reason}` counts it as `upload` or
  `wait` on the refusing shard, which also warns at most once a minute per reason. A cap
  raised above 17 MiB gets proportionally longer uploads, up to 10 seconds.
* With `tailSampling` the push is answered as soon as its spans are buffered, so
  buffered spans are bounded by `maxSpans` and not by this budget.
* The budgets do not add up to a guarantee. See
  [accepted security residual 9](CONFIGURATION.md#accepted-security-residuals).

The hop's receive cap is derived, not configured: the larger of
`-otlp-max-send-bytes` and the largest push the application ports admit (the
16 MiB OTLP/HTTP body, or `-ingest-grpc-max-recv-bytes` when raised past it),
plus 1 MiB for the attributes enrichment adds. A split cap does not bound a
part — a single span over it is shipped alone — so a hop sized from the split
cap alone refused a big span whenever a *sibling* owned its trace, while the
same span owned locally reached the collector.

The endpoint for the hop names the **headless** Service, never a ClusterIP: a
load-balanced destination round-robins, which is exactly what the hop exists to
undo. For the same reason the shard count is part of the ring's *definition*
rather than a local tuning knob: two shards disagreeing about it route a
request's two halves to two different owners, silently, with both reporting
success. Scaling the tier moves ~1/N of the traces to a different owner and
loses only the half-edges in flight at that moment.

### The emitted series

**Grafana-Service-Graph-compatible on purpose** — Grafana's Service Graph view
queries these exact names and labels, so a better-reading name would render in
nothing:

| Metric | Type | Description |
|---|---|---|
| `traces_service_graph_request_total` | counter | requests on the edge |
| `traces_service_graph_request_failed_total` | counter | the subset where either side reported an error (emitted at zero too, so the error ratio is defined before the first failure) |
| `traces_service_graph_request_server_seconds` | histogram | duration as the **server** measured it |
| `traces_service_graph_request_client_seconds` | histogram | duration as the **client** measured it |

Labels: `client` and `server` (the two `service.name`s), `connection_type`
(empty for a plain service-to-service call, else `messaging_system`,
`database` or `virtual_node`), `virtual_node` (`client`/`server`, only when
that side was synthesized) and any configured `dimensions`, which appear
twice — `client_<dim>` and `server_<dim>` — resolved from whichever side
carried the attribute. The two durations are separate histograms, not one:
they are measured by different processes with unsynchronised clocks, and their
difference (network plus queue time) is the operator's to take, not ours to
assert.

Tuning is the `serviceGraph` section of the agent config, mounted on the tier:

```yaml
serviceGraph:
  wait: 10s              # how long a half-edge waits for its partner
  maxItems: 10000        # half-edges held at once
  maxCardinality: 20000  # distinct edge series
  staleAfter: 15m        # evict edges unobserved for this long ("0" disables)
  histogramBuckets: [0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 12.8]   # SECONDS
  exemplars: true        # default: trace-id exemplars on both histograms
  dimensions: [http.route]
  virtualNodePeerAttributes: [peer.service, db.name, db.system]  # default
```

`wait` and `staleAfter` are Go durations written as **strings** (`10s`,
`15m`), like `traceMetrics.staleAfter` and `traceSampling.keepSlowerThan`.
Empty takes the default. `wait` must be positive — `wait: "0"` is refused, since
a zero pairing window would expire every half-edge before its partner arrives —
while `staleAfter: "0"` disables eviction outright. A value that does not parse,
or a negative one, is refused by `-check-config` with the field and the value
named, rather than silently taken as a default.

A `dimensions` key needs no counterpart anywhere: the spans reaching the pairing
store are the ones the sender pushed, whole, so adding a key starts resolving it
on the next export.

Every one of these four bounds trades completeness for memory, and each has a
counter that moves when it binds — an edge missing from the graph looks exactly
like a call that never happened, so none of them fails silently:

* `wait` — longer pairs more slow requests but holds more half-edges. A rising
  `kubescrape_service_graph_expired_total` means it is shorter than the real
  client-to-server delivery gap (or that the two halves are reaching different
  shards). A non-zero baseline is normal: an uninstrumented callee's client
  half expires by design.
* `maxItems` — the pairing store's cap. Over it, spans are refused by the
  pairing store — still forwarded, but their request can no longer become an
  edge (`kubescrape_service_graph_store_full_total`, counted per span: the
  partner will expire unpaired too, so one lost request moves both counters).
* `maxCardinality` — the emitted-series cap. A new edge over it is dropped
  (`kubescrape_service_graph_dropped_total`); existing edges keep reporting,
  because these are cumulative series.
* `staleAfter` — what keeps `maxCardinality` from being a one-way latch: without
  it one burst of short-lived services blinds the graph permanently. Evicted
  series count into `kubescrape_service_graph_evicted_total`. `"0"` turns
  eviction off and keeps every edge for the process' life.

`exemplars` (default on) attaches one exemplar per latency bucket to each
duration histogram — the link from "this call is slow" to the trace showing
why. The trace id is the same on both halves by construction (it is half the
pairing key), so there is nothing to choose there; the **span** id is each
half's own, so the client-latency exemplar points at the span that measured the
client latency and the server's at the server's. Exemplars are cleared only
after a DELIVERED export, so a failed send keeps them for the retry, and a span
with no trace id gets none rather than a link that resolves to nothing.

Both generators — this one and the span metrics' — sit **above** the tier's
samplers, because they count every request; so an exemplar is recorded only for
a trace that `traceSampling` will export, or at `probability: 0.1` nine in ten
of them would link to a trace that was never stored. The span-metrics histogram
asks the head sampler's own per-span decision (so the error and slow spans its
guard rails rescue, which do ship, still anchor one); an edge carries no span
status or duration, so the graph asks the probability alone and skips a trace
whose fragments a guard rail rescued. Neither can predict `tailSampling`, which
decides later over the whole trace: under a tail sampler an exemplar can still
name a trace it dropped.

The `serviceGraphShards` section covers what the flags do not: explicit
`endpoints` (a tier outside Kubernetes, or a test; they are the whole shard set,
so `-service-graph-shards` is not needed), `self`, `protocol`,
`headers`, `caFile`/`insecureSkipVerify` for the hop, and `tokensPerShard` (part
of the ring's definition — identical on every shard or nothing pairs). `port`
defaults to **4319**, the internal receiver's own default listen port. With
`protocol: http` the derived per-shard URL takes the `https://` scheme when TLS
is asked for in any form — `caFile`, `insecureSkipVerify: true` or an explicit
`insecure: false` — because for HTTP the scheme *is* the TLS decision; explicit
`endpoints` carry their own scheme instead.

**The honest limitation: an edge needs BOTH halves.** A callee that is not
instrumented produces no server span, so no true edge can form. Those calls
appear as **virtual nodes** instead — the far side is named from the first
matching `virtualNodePeerAttributes` key on the client span (`peer.service`,
`db.name`, `db.system` by default).

> **On current semconv, extend this list.** The default is Tempo's verbatim, and
> as of semconv v1.44.0 all three of its keys are deprecated upstream:
> `db.name` → `db.namespace` (v1.26.0), `db.system` → `db.system.name`
> (v1.30.0) and `peer.service` → `service.peer.name` (v1.39.0). The default
> stays as it is because it names the `server` label existing Tempo dashboards
> select on. The database pair matters least — `connection_type` is classified
> from both spellings either way — but a callee named *only* via
> `service.peer.name` mints **no virtual node at all**, so an SDK on current
> conventions loses the far side of every uninstrumented call. Set:
>
> ```yaml
> serviceGraph:
>   virtualNodePeerAttributes: [peer.service, service.peer.name, db.name, db.system, db.namespace, db.system.name]
> ```
>
> Listing both spellings is safe: the keys are tried in order and the first
> present one wins, so a span carrying the old key is unaffected.

It works in both directions: an expired
**server** half carrying such a key names its uninstrumented *caller* (an
ingress, a browser, an external client) and the edge is labelled
`virtual_node="client"` — though never from a `db.*` key, which describes a
span's own *callee*: a server span carrying `db.*` is a service that talks to a
database, not one a database called. A half naming none of those keys is
counted unpaired and mints no node at all — unlike Tempo, which synthesizes a
literal `user` client for an unpaired root server span. `virtual_node`
(`client`/`server`) names the side that was synthesized. An edge the spans did
not classify carries `connection_type="virtual_node"`; one they did classify
(`database`, `messaging_system`) keeps that classification — a deliberate
deviation from Tempo, which overwrites it, since every database edge is virtual
by nature and overwriting would erase `database` from the graph. The edge
carries only the duration histogram of the side that was OBSERVED:
`_request_client_seconds` for an expired client half, `_request_server_seconds`
for an expired server half. A client that names nothing at all produces no
edge whatsoever. The graph is therefore a
map of what is instrumented, not of what the cluster does; and spans that never
reach the tier (traces pushed straight to a collector) are outside it entirely.

**What the topology costs.** The tier is a hard, cluster-wide dependency for
traces: while it is down or unreachable every application's trace export fails,
with no per-node fallback. Each span crosses the network twice at full fidelity
(application → entry shard, then entry → owner for (N−1)/N of them). And the
tier is shared, so one noisy service's spans occupy the same shards as everyone
else's, bounded only by `-ingest-max-in-flight` per pod.

## Agent: trace sampling

The `traceSampling` section samples received spans before export. It runs on the
trace tier (it needs `-service-graph`):

```yaml
traceSampling:
  probability: 0.1        # keep this fraction of traces (unset/1 keeps all)
  keepErrors: true        # default: status-ERROR spans always kept
  keepSlowerThan: 2s      # spans at least this slow always kept (0 disables)
  maxSpansPerSecond: 500  # hard cap after sampling (0 = uncapped)
```

The probability decision is **consistent per trace ID** (a hash of the ID
against the threshold): all spans of a trace sample identically on every shard
running the same config, and a sender's retry re-samples identically.
`keepErrors` and `keepSlowerThan` bypass the probability decision but not
the rate cap (a cap that can be exceeded is not a cap). Dropped spans count
into `kubescrape_trace_spans_dropped_total{reason="probability"|"rate"}`; a
payload sampled down to nothing is acked without a send. The sampler sits below
both the span-metrics tap and edge pairing, so the `-ingest-span-metrics` RED
metrics and the service graph are derived from 100% of spans while only the
sampled subset ships.

## Agent: tail sampling

`traceSampling` above decides each span as it arrives, from the span alone.
`tailSampling` decides each **trace as a whole**, after holding its spans long
enough for them to arrive — which is what makes "keep every trace that contains
an error", "keep every trace slower than 500 ms" and "keep 5% of the rest"
expressible. It runs on the trace tier, where re-sharding by trace id has already
put every span of a trace in one process; it is off unless it has policies.

```yaml
tailSampling:
  decisionWait: 5s          # hold a trace this long from its FIRST span
  maxTraces: 100000         # traces held at once
  maxSpansPerTrace: 1000    # spans held for one trace
  maxSpans: 200000          # TOTAL spans held — the bound that sets the memory
  decisionCacheSize: 100000 # verdicts remembered for late spans
  decisionCacheTTL: 1m      # for how long
  policies:                 # ORDERED, first match wins
    - name: exclude-health-checks
      type: stringAttribute
      stringAttribute: {key: http.route, values: ["^/healthz$"], enabledRegexMatching: true, invertMatch: true}
    - name: errors
      type: statusCode
      statusCode: {statusCodes: [ERROR]}
    - name: slow
      type: latency
      latency: {threshold: 500ms, upper: 30s}
    - name: baseline
      type: probabilistic
      probabilistic: {samplingPercentage: 5}
```

Every duration is a Go duration **string** (`5s`, `1m`, `500ms`), like
`serviceGraph.wait` and `traceSampling.keepSlowerThan`.

### Policies

The policy set and semantics are the OpenTelemetry Collector's
`tailsamplingprocessor` — `alwaysSample`, `latency`, `statusCode`,
`stringAttribute`, `numericAttribute`, `booleanAttribute`, `probabilistic`,
`rateLimiting`, `and`, `composite` — plus one addition of this repo's,
`script`, whose body is the transforms file's `sample:` [hook](CONFIGURATION-EXPORT.md#hooks) and
which is a policy type like any other in the same list. They are spelled in this repo's camelCase, so a
Collector policy list is *transcribed* key for key rather than pasted
(`string_attribute` → `stringAttribute`, `threshold_ms: 500` →
`threshold: "500ms"`). A leftover snake_case key is a strict-decode failure, not
a silently ignored field.

Two deliberate differences from the Collector:

* **First match wins, in configured order** — rather than evaluating everything
  and OR-ing it. An OR has no attribution, and the deciding policy is a metric
  label (`kubescrape_tail_sampling_traces_total{policy}`): under an OR the answer
  to "why was this trace kept" is "some subset of them".
* **`invertMatch` vetoes on a match and abstains otherwise** — rather than
  sampling everything it does not match, which in the Collector makes an
  exclusion rule silently enable 100% sampling for everything else. Write
  exclusions first, sampling rules after. The Collector's reading is one line
  away: append a final `type: alwaysSample` policy.

A policy never errors: anything that can fail (regexes, durations, rate
allocations) fails at `-check-config`, and a policy that cannot form an opinion
at decision time (a missing attribute, a trace with no timestamps) abstains and
the next one decides.

### What it costs, and what a restart costs

**Spans are acked to their sender before their trace is decided.** They must be:
holding the push open for the decision window would pin one of the receiver's
in-flight slots for five seconds and stall every application in the cluster. The
consequence is the one departure in kubescrape from ack-after-delivery — spans
that are buffered but **not yet decided** are lost if the shard is hard-killed
(SIGKILL, OOM, node failure). No sender still holds them.

The exposure is bounded and visible:

* by **time** — a trace is decided about `decisionWait` after its first span,
  plus up to one decision tick (a quarter of the window, clamped to 100 ms–1 s),
  **plus however long the decision loop's own export takes**: the loop decides
  nothing while its send is in flight, and without `-buffer-dir` a send to a
  slow or blackholed collector can last three attempts × the exporter's timeout
  plus ~750 ms of backoff. For that long the buffer only fills, until the size
  bound below starts deciding the oldest traces early — the early-decision
  warning then carries `slowestDecisionExport`, and a value comparable to
  `decisionWait` says the cause is export latency rather than a bound sized
  below the shard's span rate;
* by **size** — at most `maxSpans`, whatever the rate;
* by **shutdown** — a graceful stop (SIGTERM, a rolling update, a drain) decides
  every buffered trace immediately and exports the keeps before the exporter
  closes, so a normal restart loses nothing;
* and it is **observable before it is spent**:
  `kubescrape_tail_sampling_buffered_spans` and
  `kubescrape_tail_sampling_buffered_traces` are exactly what a hard kill would
  lose at that instant.

### Decided traces are durable with `-buffer-dir`

Once a trace has been **decided**, the ack-first argument no longer applies: its
sender was told the spans had landed seconds ago and holds nothing. So a decided
keep is **spooled to disk** when the tier runs with `-buffer-dir`, exactly like a
log or metric batch — a collector outage becomes a backlog that survives a
restart, not `{outcome="lost"}`.

This is a deliberate exception to the rule that the disk buffer passes traces
through unbuffered, and it is made per payload rather than per signal. The same
exporter also carries plain forwarded traces from the tier's application
listener, and those must keep passing through: the pushing SDK still holds them
and retries, and spooling would ack that sender for data that has not shipped.
A third spool directory (`traces/`) is opened only on a workload where tail
sampling actually runs; everywhere else nothing marks a trace payload and the
behaviour is unchanged.

Without `-buffer-dir`, a decided trace whose export fails is retried a few times
and then dropped and counted
(`kubescrape_tail_sampling_spans_total{outcome="lost"}`) — by then nobody else
holds it either. With it, that counter moves only if the spool itself refuses the
payload (full, or a failed fsync). That holds whichever path decided the trace:
a keep a bound forced out early leaves inside the application push that made
the bound bind, and it gets the same retries, the same send detached from that
push's cancellation, and the same loss accounting and warning as a keep the
decision loop made — so during a collector failure such a push holds its
in-flight slot for up to three attempts plus the backoff.

Either way there is one further exception: a span arriving for an
already-decided trace is forwarded on the receiving goroutine, and a failure
there *fails the push*, so the sender's retry recovers it (at the price of the
still-buffering spans in that payload being buffered twice — the same
at-least-once trade the re-shard hop makes).

### Memory

The sizing rule, in one line:

> **`maxSpans` × 1 KiB must fit in a quarter of the pod's memory limit.**

At a 1 GiB limit that is ~262 000 spans; the default `maxSpans: 200000` is about
200 MiB of spans. The per-span figure is measured: a minimal two-attribute span
is ~365 B, a realistic one ~1 KiB, plus one resource copy per pushed payload per
trace (~320 B with a bare `service.name`, ~1040 B with the attribute set the
tier's enricher stamps). The quarter leaves room for the pairing store, the span
metrics, the exporter and Go's heap slack.

**It is checked at startup**, against the container's cgroup memory limit (or the
host's RAM when the pod is uncapped). The limit is resolved by the same reader
the Go soft memory limit uses — this container's own cgroup, named by
`/proc/self/cgroup`, so it is found under both cgroup layouts including
`cgroupns=host` — and the file it came from is printed as `limitSource` on the
sizing line, which is the thing to check if the sizing ever looks like it was
done against the node rather than the pod:

* an unset `maxSpans` is **lowered** to what the limit affords, with a warning
  naming the arithmetic — but never below `maxSpansPerTrace`, since one trace
  must still fit whole. A floor above the budget share warns like an explicit
  value would, and it can be **refused** by the next rule, naming
  `maxSpansPerTrace` as the field to lower: setting only `maxSpansPerTrace` can
  fail startup on a small pod;
* an explicit `maxSpans` above the budget share is honoured with a warning;
* a `maxSpans` whose spans alone would need the **whole** limit — an explicit
  one, or a derived one the `maxSpansPerTrace` floor pushed there — is
  **refused**: that config reaches its own ceiling only by being OOM-killed
  first, and an OOM loses every buffered span at once.

That refusal exists because the loss mode here is self-correlated: the likeliest
hard kill of this workload is the OOM its own buffer causes, so raising
`maxSpans` to avoid early decisions raises the odds of the event that loses
everything buffered. Early decisions are the relief valve; the OOM is the
failure.

The arithmetic to do before enabling it: a shard receiving *R* spans/second holds
up to `R × (decisionWait + tick)` spans — a trace waits for the first decision
tick after its window closes, and the tick is a quarter of the window clamped to
100 ms–1 s — plus *R* × the decision loop's export time whenever the collector is
slow (the time bound above). At **50 000 spans/s** with a 5 s window (a 1 s
tick) that is **300 000 spans (~300 MiB)** — above the default, so the ceiling
would bind and the oldest traces would be decided about a second before their
window closed. If that exceeds the
pod's budget, the answer is **more shards** (the ring divides *R* by the shard
count), not a bigger number.

At every bound a trace is *decided early* rather than evicted unjudged. Which
trace depends on the bound: at `maxTraces` and `maxSpans` it is the **oldest**,
the one closest to its natural decision; at `maxSpansPerTrace` it is the trace
that reached the cap, judged on the spans it holds (its remainder then follows
that verdict through the decision cache); and a graceful shutdown decides every
trace still buffered. The policy engine treats a partial trace as a lower bound, so an early
decision degrades gracefully (a slow trace can be missed, a fast one is never
invented) where a blind eviction loses the trace including whatever it was about
to reveal. Each is counted separately with the bound that caused it:
`kubescrape_tail_sampling_early_decisions_total{reason}` —
`spans_per_trace`, `max_traces`, `max_spans` or `shutdown`. A trace whose window
had already closed when a bound caught it (it was only waiting for the next
tick) was judged on its full window and is not counted.

Spans carrying the all-zero trace id (which OTLP calls invalid, and which the
shard ring keeps on the receiving shard rather than hashing) name no trace, so
they are never buffered or cached: each push's id-less spans are judged on
arrival as a trace of their own, and one sender's verdict never applies to
another's.

### Late spans

A span whose trace has already been decided follows that verdict from the
decision cache — forwarded immediately on a keep, dropped on a drop
(`kubescrape_tail_sampling_late_spans_total{outcome}`). Past `decisionCacheTTL`
the verdict no longer applies and the span starts a **fresh window**, which may
decide that trace a second time — on the stragglers **alone**, because the first
decision already moved the original spans out of the buffer (exported, or
released). Only `probabilistic` and `alwaysSample`, which are functions of the
trace id, are guaranteed to answer as before. Every span-set policy (`latency`,
`statusCode`, the string/numeric/boolean attribute policies, `script`) judges
just the stragglers: a straggler of a trace kept for an error is dropped unless
something else keeps it, and an error straggler of a dropped trace can ship on
its own. `rateLimiting` and `composite` additionally spend a budget (below).
Size `decisionCacheTTL` above the arrival spread you want judged whole.

Those two spend a spans/second budget, and a re-decision must not spend it twice
— a trace's own stragglers would otherwise shrink the budget available to
genuinely new traces. So the cache entry has **two lifetimes**: the *verdict*
expires at `decisionCacheTTL` (a straggler later than that really is a new
trace), while the record of which rate budgets that decision actually **spent**
lives until the entry is evicted by `decisionCacheSize`. A re-decision within
that window checks the buckets the trace already paid instead of charging them
again, and still charges any it did not pay — all of them, if the budget refused
it the first time, since a refused trace was never billed.

Eviction under the size cap is therefore the one thing that still double-charges,
and it is exactly what `kubescrape_tail_sampling_cache_evictions_total` counts —
only for entries whose verdict was still live, since reclaiming an expired
tombstone is the cache working. If it moves, `decisionCacheSize` is too small for
the arrival pattern. Note that the cache now fills to its cap and stays there
(~100 B an entry, so the 100000 default is ~10 MB at full occupancy) rather than
also draining by age.

### Composition

Tail sampling is the **last** stage above the exporter:

```
pair the edge -> RED metrics -> head sample (traceSampling) -> tail sample -> export
```

Edge pairing and the span metrics count *requests*, so they see 100% of spans;
only the sampled subset ships. The two samplers **nest** rather than compound:
both hash the trace id with the same unsalted hash against the same threshold
arithmetic, so `probabilistic: {samplingPercentage: 50}` keeps exactly the traces
`traceSampling: {probability: 0.5}` already passed, instead of halving them
again.

**The supported combination**, spelled out, because only part of `traceSampling`
is safe below a tail sampler:

| `traceSampling` field | Below `tailSampling` |
|---|---|
| `probability` | **safe** — the two nest exactly (same unsalted trace-id hash, same threshold) |
| `maxSpansPerSecond` | **safe enough** — an overload valve; when it bites it truncates traces, and the tail sampler judges the truncation |
| `keepErrors` | **unsafe** — per **span** |
| `keepSlowerThan` | **unsafe** — per **span** |

The guard rails rescue individual spans of traces the probability already
dropped, so the tail sampler is handed a trace that is only its error (or slow)
spans and judges *that* as if it were the trace — latency reads a lower bound, an
inverted attribute exclusion can miss the span that would have vetoed — and may
then export it, which is a trace that never existed.

Setting both sections therefore emits a **startup warning** (and a
`-check-config` one) naming the offending fields. It is a warning rather than a
refusal because `keepErrors` defaults to *on*: refusing would reject
`traceSampling: {probability: 0.1}` next to any `tailSampling` section — the most
natural composition there is — and would make the same effective config legal or
illegal depending on whether the operator spelled the default out. The fix is one
line: set `keepErrors: false`, drop `keepSlowerThan`, and express the same intent
as tail policies (`statusCode: {statusCodes: [ERROR]}`, `latency`), which judge
whole traces and are strictly better at it.
