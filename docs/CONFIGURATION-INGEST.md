# Configuration: OTLP ingest

[Configuration index](CONFIGURATION.md) · [Transport invariants](AGENTS-INVARIANTS.md#transport)

## Agent: OTLP ingest

Opt-in with `-ingest`: the agent receives OTLP **logs and metrics** that apps
push to the node and enriches each resource with k8s attributes deduced from a
container ID or pod UID already on the data, forwarding through the same
exporter. Enrichment leaves the sender authoritative about *itself* — every
descriptive attribute it set survives — with one deliberate exception: the
**resolved identity keys** (`k8s.namespace.name`, `k8s.pod.name`,
`k8s.pod.ip`, `k8s.node.name`, `k8s.container.name`, `container.name`) are
overwritten with what this receiver just read from the API server for that
exact resource, because `routing` keys tenancy on `k8s.namespace.name` and
these listeners authenticate nothing. Exempt are the keys the lookup was made
*by* (`-ingest-container-id-keys` / `-ingest-pod-uid-keys` — a value the
resolution is a function of has no independent truth to correct it with) and
`service.namespace` / `service.instance.id`, which are the same two exemptions
the receipt-time identity strip carves out (below), so both seams say one
thing about what a sender owns; `service.name` is descriptive and reserved by
neither. A resource that describes a *different* object — the
`datapoint`/`auto` split path — is relabelled wholesale instead: there the
sender's identity names the sender, not the object it reports on.

**Traces are received by the trace tier**, not here (see [Agent: service
graph](CONFIGURATION-TRACES.md#agent-service-graph)): pairing a service-graph edge and sampling a trace
as a unit both need every span of that trace in one process, which a per-node
receiver never has. This listener does not register the OTLP trace service or
`/v1/traces` at all, so a sender pointed here for traces gets Unimplemented /
404 — a named destination error rather than an ack for spans nothing will pair.

| Flag | Default | Description |
|---|---|---|
| `-ingest-grpc-endpoint` | `:4317` | OTLP/gRPC listen address; empty disables |
| `-ingest-http-endpoint` | `:4318` | OTLP/HTTP protobuf listen address (`/v1/logs`, `/v1/metrics`); gzip `Content-Encoding` accepted (the token is matched case-insensitively, and `x-gzip` is the same coding); empty disables |
| `-ingest-metrics-mode` | `auto` | `resource` (ID on the resource), `datapoint` (ID per point → split into per-object resources), or `auto` |
| (`-enrich`) | `true` | parse pushed log bodies with the same switch, filling only fields the sender left unset |
| `-ingest-peer-ip-fallback` | `false` | attribute telemetry whose resource carries **no** container id / pod uid to the pod owning the connection's source address (`GET /v1/pod-ips/{ip}`, live non-hostNetwork pods only). Opt-in: a proxy, a mesh sidecar or any NAT hop rewrites that address, and hostNetwork senders share the node IP and never resolve. Counted as `kubescrape_ingest_resources_total{outcome="peer_ip"}`. Read by the trace tier too |
| `-ingest-container-id-keys` | `container.id,k8s.container.id` | attribute keys inspected for a container ID |
| `-ingest-pod-uid-keys` | `k8s.pod.uid` | attribute keys inspected for a pod UID |
| `-ingest-metadata-wait` | `0` | how long a lookup may block for a not-yet-known object. A push's attribution lookups may block at most 4× this in TOTAL (the remainder proceed without waiting), so a payload naming many distinct unknown IDs cannot stack waits into a long in-flight-slot hold |
| `-ingest-max-in-flight` | `0` (= 32) | bound on pushes processed concurrently **across both transports**. Over it, senders are refused *retryably* rather than queued. It bounds PROCESSING only — the raw-byte and decoded-structure budgets below are what bound memory, and neither moves when this is raised. `0` is the only spelling of "use the default": a **negative is refused at startup**, `-check-config` included, because it reads like the "negative disables" that `-otlp-max-send-bytes` documents and in fact ran at 32 in silence — there is no "no bound" here, since the bound is what keeps an unauthenticated listener from being an OOM |
| `-ingest-grpc-max-recv-bytes` | `0` (= 4 MiB) | cap on **one decoded gRPC message** (the counterpart of a collector's `max_recv_msg_size`); an over-cap push is refused, not truncated. Applies to the trace tier's application ports too; the OTLP/HTTP body cap stays 16 MiB. Raising it is a per-push memory grant on an unauthenticated listener — BOTH byte budgets below scale with it (the raw one to 4x the new cap once that passes its 64 MiB floor, the decoded one to twice the raw). Like the flag above, `0` is the only spelling of "use the default" and a **negative is refused at startup**: unlike `-otlp-max-send-bytes`, it has no "unbounded" |

A container ID resolves the exact container incarnation; a pod UID resolves
the pod.

**The operator's log cost levers reach pushed logs too**: after enrichment,
ingested log records run the same compiled `logs.rules` chain, feed the same
`logMetrics` set, and take the same `logAttributes` lifts (the `target: log`
half — see that section for why a `target: resource` lift resolves but is not
written, and why a `target: scope` lift does neither) as the tailer, journald,
events and Azure producers —
one config, one behavior, however the line arrived. Metrics observe every
record (before the rules), rules select on the enriched severity
(`__severity__`), a dropped record is removed before forwarding and counted
(`kubescrape_log_rules_dropped_total`) while the push is still acked — the
sender delivered it; the operator chose to drop it. A payload filtered to
nothing is acked without a send.

The two side effects are counted against **different units**, and this is the
one path in kubescrape where they diverge. The drop tally is applied when the
push is *acked*, not when the chain runs: a transient forward failure is
answered retryably on purpose, so the sender resends the identical bytes and
the chain runs again, and counting inline multiplied
`kubescrape_log_rules_dropped_total` by the number of delivery attempts an
outage spanned. A log-derived metric **observation**, by contrast, is once per
*receive attempt* — a retransmitted push observes again. It cannot be deferred
the same way: the observations are lazy (value and labels resolve per rule,
inside the metric store, off the record and the line), and the record that
would have to be re-read after the export is not the same record — a script may
have mutated the payload in place, and a rules-dropped record is not in it at
all. So on the ingest path an SDK's retries inflate log-derived metrics and
`kubescrape_log_scrubbed_total`, but not the drop counter. Everywhere else in
the repo — the tailer, journald, events, Azure — delivery is at-least-once and
observation is once per delivery. Bodies are scrubbed first (`logScrubbing`,
structured bodies included), then enriched (`-enrich`) from ONE bounded text
view per body that metrics and rules share — a structured (map/slice) body
enriches from its JSON rendering, the same text the tailer would have seen,
and `__severity__` falls back to the OTLP severity-number band when a sender
set only the number. Because the listeners are unauthenticated, the
line-derived half is bounded: a string body whose text exceeds 1 MiB is
enriched, observed and rule-matched on its first 1 MiB (the tailer truncates a
joined entry the same way) and a structured one that large on an empty line;
a map/array/bytes resource attribute is rendered once per resource for the
rules and log-metric labels, and one whose text exceeds 64 KiB resolves empty
for them; resources wider than 64 attributes and resources past the first 256
of one push skip log-metric observation. The rules still run on every record
under every one of these bounds, so a line-keyed rule can drop an over-cap
record. All are counted in `kubescrape_ingest_log_chain_skipped_total{reason}`,
with the data itself always still forwarded. Duplicate resource keys (legal
OTLP, a hostile-sender shape) are deduped last-wins before enrichment whenever
`logs.rules` or `logMetrics` is configured, so the metadata lookup, the rules
and the forwarded payload all read the same value.

Outcomes count into `kubescrape_ingest_resources_total{outcome}`: `enriched` /
`unresolved` / `peer_ip` / `peer_ip_rejected` / `split_capped`. The last is the
degradation signal of the datapoint split (`-ingest-metrics-mode=datapoint`, or
`auto` taking that path): one push may inflate into at most 2,048 per-object
resources and 16 MiB of copied resources, scopes and metric descriptors, and
past either bound the remaining objects' points are still forwarded, but on one
overflow resource stripped of the sender's identity and **unenriched**. It is
counted once per refused object, with a throttled warning naming the cap that
was hit (`reason=groups` or `copied_bytes`); the fix is on the sender — fewer
objects per push, or smaller pushes.

### How an application addresses the local agent

The listeners are node-local, and as shipped that means **reachable at the
agent's pod IP and nothing else**: the DaemonSet sets no `hostNetwork`, so
without one of the two options below there is no stable address to put in
`OTEL_EXPORTER_OTLP_ENDPOINT`. In order of preference:

**1. A Service with `internalTrafficPolicy: Local`** (Helm:
`agent.ingest.service.enabled: true`, which renders `<release>-agent-ingest`).
kube-proxy sends a connection to such a Service only to an endpoint on the
*client's* node, so the push stays on the sender's node, and in its default
configuration it leaves a pod-sourced connection's source address alone — it
masquerades off-cluster sources and hairpin traffic, not pod-to-Service
traffic (`--masquerade-all`, or a mesh sidecar that terminates the connection,
are the exceptions) — so `-ingest-peer-ip-fallback` still names the sender. It has a DNS name, claims no port on the node, and the traffic arrives
at the agent's pod IP, so `agent.ingest.allowFrom` still applies:

```yaml
env:
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: "http://kubescrape-agent-ingest.monitoring:4318"
```

With no *ready* agent on the sender's node (one starting, or mid-rollout) there
is no local endpoint, and the push fails rather than leaving the node; the
SDK's retry covers the gap. Applying `deploy/agent.yaml` directly, the
equivalent is:

```yaml
apiVersion: v1
kind: Service
metadata: {name: kubescrape-agent-ingest, namespace: monitoring}
spec:
  internalTrafficPolicy: Local
  selector: {app: kubescrape-agent}
  ports:
    - {name: otlp-grpc, port: 4317, targetPort: 4317}
    - {name: otlp-http, port: 4318, targetPort: 4318}
```

**2. A `hostPort`**, for a sender that cannot use cluster DNS. Set
`agent.ingest.hostPort: true` (Helm; on the raw manifest, uncomment the
`hostPort:` lines of the commented `otlp-grpc`/`otlp-http` port entries that
`deploy/agent.yaml` ships beside its commented `-ingest` offer) and address the
node itself through the downward API — carrying the pod's own UID with it:

```yaml
env:
  - name: NODE_IP
    valueFrom: {fieldRef: {fieldPath: status.hostIP}}
  - name: POD_UID
    valueFrom: {fieldRef: {fieldPath: metadata.uid}}
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: "http://$(NODE_IP):4318"
  - name: OTEL_RESOURCE_ATTRIBUTES
    value: "k8s.pod.uid=$(POD_UID)"
```

The `POD_UID` half is not decoration. On a CNI that implements `hostPort` with
the portmap plugin (kind's does), the hop **masquerades a same-node sender** —
portmap SNATs traffic from the node's own pod subnet so the reply can find its
way back — so the agent sees the node's address and the peer-IP fallback
resolves nothing. A `k8s.pod.uid` (or `container.id`) on the resource is what
the enricher resolves instead, and it survives any NAT; it is worth setting on
every path, and on this one it is the only attribution there is.

A `hostPort` is **off by default** for two further reasons worth weighing: it
claims that port on every node, so 4317/4318 collide with a collector DaemonSet
or anything else already holding the OTLP defaults and the pods go
unschedulable; and it widens the listeners from the pod network to the node's
own addresses, which `agent.ingest.allowFrom` does *not* cover — a
NetworkPolicy does not filter traffic arriving on a hostPort.

**Not a plain ClusterIP Service** over the DaemonSet (the default
`internalTrafficPolicy: Cluster`): it round-robins a push to some *other*
node's agent, which breaks node locality and invalidates the node-local
reasoning behind `-ingest-max-in-flight`. It does *not* defeat the peer-IP
fallback — `/v1/pod-ips` is cluster-wide, so the receiving agent resolves a
sender on any node — but option 1 gives the same address with none of the
cost. (The trace tier is the opposite case, and does ship a round-robin
Service — a span must leave the node for its trace to be assembled.)

Both listeners are unauthenticated, and every in-flight request
holds its body plus the inflated pdata — on the same process that tails the
node's logs — so the count is bounded. A push arriving over the bound is not
queued (that would turn back-pressure into latency the sender cannot see) and
not dropped: it is refused with an answer the sender can act on, keeping the
payload where the retry logic lives.

* **HTTP**: `429 Too Many Requests` with `Retry-After: 1`.
* **gRPC**: `ResourceExhausted` **with a `RetryInfo` detail** (`retry_delay: 1s`).
  The status code alone reads as permanent to conformant senders — OTLP makes
  `ResourceExhausted` retryable only when `RetryInfo` is attached, and both the
  OTel SDK and the Collector drop the batch without it. `grpc.MaxConcurrentStreams`
  is set to the same value.

There are **three** resources to bound and no one of them covers another, so
there are three bounds. The count above is the first: it bounds *processing*,
not *buffering*, because the HTTP handlers read the whole body before taking a
slot (holding one across a trickled 16 MiB upload would let a few senders shed
everyone else for a `ReadTimeout`) and gRPC decodes the message before the
interceptor runs.

The second is **64 MiB of RAW payload** across both transports — four
full-size HTTP bodies. Precisely it is
`max(64 MiB, 4 x -ingest-grpc-max-recv-bytes)`, so the flag moves it only once
set above 16 MiB (four times its 4 MiB default), and one legal message always
fits. It covers
exactly that window: an HTTP body is charged as it is read, in 64 KiB
steps — a declared `Content-Length` is never credited up front, since the
declaration is the sender's claim, not a fact — and a gRPC push reserves
`MaxRecvMsgSize` from the moment its headers arrive until its message is
decoded. That gRPC reservation is bounded by a **decode window** — 10 s at the
default 4 MiB message cap, scaled in proportion when
`-ingest-grpc-max-recv-bytes` raises it (5 minutes is the ceiling), so a
raised cap buys the time to deliver the bigger message it just authorised
rather than becoming a silent per-byte deadline. A peer that opens a stream and
then sends nothing is reaped when the window elapses: the bytes come back, the
stream is cancelled (the sender sees `Canceled`, which OTLP lists as
retryable), and it counts `kubescrape_ingest_reserve_expired_total` — kept
apart from `kubescrape_ingest_rejected_total` because nothing was refused and
the budget had room.

The third is a **DECODED-structure budget of twice that** (128 MiB), because a
count cannot bound a size and raw bytes do not bound what they inflate INTO. A
legal 15.99 MiB logs body of 578 000 minimal `ResourceLogs` compresses to about
40 KiB on the wire and inflates roughly 16x, to ~256 MiB of live heap; the raw
budget deliberately admits four full-size bodies, so the shape it is designed to
allow is ~1 GiB of heap on a pod the chart limits to 512Mi — an OOM-kill of the
node's whole agent bought with ~160 KiB of unauthenticated traffic, repeatable
into CrashLoopBackOff. The same 16 MiB carrying a realistic 60 000-record batch
inflates 1.12x, so the hazard is SHAPE, not size. The budget is estimated from
the payload's WIRE bytes and charged BEFORE the decode, so a refused push never
materialises at all. It charges STRUCTURE — 512 B per resource, 256 B per scope,
256 B per record/metric/point/span, and every repeated sub-message below them: a
KeyValue at any level (two wire bytes, a 40-byte struct), array and kvlist
elements, exemplars, span events and links, summary quantiles and bucket counts,
measured against pdata — and deliberately not the strings a decode copies out,
which are already bounded transitively (on HTTP the raw body is charged for the
same lifetime; on gRPC by the in-flight count times the per-message cap), and
charging them twice would shed honest senders.

Neither byte budget has a flag of its own; the count's is
`-ingest-max-in-flight`. Both byte budgets follow `-ingest-grpc-max-recv-bytes`
only once it is set above 16 MiB, because a receiver told to accept messages
bigger than the floor was sized for was told to hold more of everything; below
that the 64 MiB / 128 MiB floors bind whatever the flag says. All three refuse the
same retryable way (`429` + `Retry-After`, or `ResourceExhausted` + `RetryInfo`)
and count into `kubescrape_ingest_rejected_total`. The decoded budget's cost is
worth stating plainly: a SINGLE push whose structure alone estimates past the
whole budget can never be admitted and is refused **every time** — roughly
130 000 resources, 500 000 records or 1.6 million attributes in one push, an order of magnitude past
what a batching SDK emits. That case logs a throttled warning naming the
estimate, because "every push from this sender is 429" is otherwise
indistinguishable from ordinary back-pressure; the sender must batch smaller.

The per-push size caps are **4 MiB per gRPC message**
(`-ingest-grpc-max-recv-bytes` raises it; the raw byte budget always holds at
least four such messages, so a single legal push always fits) and a fixed **16 MiB per HTTP body**. An
over-cap push is refused (`ResourceExhausted` / `413 Content Too Large`),
never truncated — and unlike an over-the-count refusal, retrying the same
batch cannot succeed, so a sender that hits the gRPC cap must ship smaller
batches (an SDK batch-processor setting), switch to OTLP/HTTP, or have the
cap raised to what a collector's `max_recv_msg_size` used to grant it.

**Which refusal lands in which counter**, since the response differs by bound.
All three ADMISSION bounds — the in-flight count, the raw byte budget and the
decoded budget — count into `kubescrape_ingest_rejected_total`, which is the
receiver protecting itself and is retryable as sent. The per-push SIZE caps are
a different event: an over-cap HTTP body is
`kubescrape_ingest_body_rejected_total{reason="too_large"}` (the request is
wrong, and no retry of those bytes can work), while an over-cap gRPC message is
refused by grpc-go before any kubescrape code runs and moves no counter here at
all — `-ingest-grpc-max-recv-bytes` and the sender's own batch size are the only
evidence of it.

The counter says a refusal happened; the LINE says which bound bound and where
its limit comes from. Each of the three names itself on a throttled warning
carrying `reason=in_flight|buffer_bytes|decoded_bytes` — the same three values.
The `in_flight` line carries `limit` and `flag=-ingest-max-in-flight`. A
byte-budget line carries `limitBytes` and `recvBytes`, and names
`flag=-ingest-grpc-max-recv-bytes` ONLY when that flag is what raised the budget
(set above 16 MiB); at the floor it carries `floorBytes` and a `note` saying to
shrink the senders' batches instead, because raising the flag there cannot
change the limit the same line reports.

A persistently non-zero `kubescrape_ingest_rejected_total` means the node cannot
keep up with what is being pushed at it, but there is no single knob for it:
raising `-ingest-max-in-flight` relieves ONLY the count, and does nothing
whatever for either byte budget. Neither byte budget moves until
`-ingest-grpc-max-recv-bytes` is set above 16 MiB, and raising it that far is a
per-push memory grant on an unauthenticated listener, so at the floor the answer
to a byte-budget shed is smaller sender batches (what the line's `note` says).
The bound-independent fixes are the better ones: speed up the
collector's acks (a slow collector holds every slot for `-otlp-timeout`), push
less at this node, or — for the decoded budget, whose throttled warning names
the sender's own estimate — make that sender batch smaller.

A body that **nests** deeper than 100 length-delimited protobuf levels is
refused before it is decoded at all — `400` on HTTP, gRPC `Internal`, counted
`kubescrape_ingest_body_rejected_total{reason="too_deep"}`, on both transports
including the gRPC codec. The decoder recurses per level (an `AnyValue` holding
an `ArrayValue` calls back into `AnyValue`), so without a depth bound ~1.6 MiB
of perfectly legal body — inside every cap above — peaks at 128 MiB of goroutine
stack for ONE decode. Current pdata has a recursion limit of its own; this bound
is checked first, so the refusal costs no decode and is counted as what it is
rather than as `malformed`. 100 WIRE levels
is roughly 31 levels of nested attribute structure (an OTLP log body already sits
5 down, and each further map/array level costs three), an order of magnitude past
what any SDK emits, and it is also protobuf's own portability limit — a payload
deeper than that is already undecodable by a conformant consumer.

A push's **header block** is bounded at **64 KiB** on every kubescrape gRPC
receiver — the ingest listeners, the trace tier's application ports and its
internal shard port. grpc-go's own server default is 16 MiB, and the block is
HPACK-decoded before anything kubescrape wrote runs: before the byte-budget tap,
before the auth tap on the internal hop (the credential arrives *in* the block),
before the codec's nesting guard. It was therefore both unbounded buffering per
stream and, since grpc renders a header it cannot decode into its own log line,
the amplifier [accepted security residual 2](CONFIGURATION.md#accepted-security-residuals) discusses. 64 KiB is many times the
largest header set an OTLP sender writes — a bearer token, a tenant id, the h2
pseudo-headers — so no legitimate push is refused; a sender past it gets a clean
protocol-level refusal rather than a stream reset, because grpc-go advertises
the value in its `SETTINGS` frame and a conformant client checks against it
before writing. The OTLP/HTTP arm of the same listeners takes the same 64 KiB
as its request-line-plus-headers bound (net/http's default is 1 MiB), refused
`431` before any handler runs. On that arm it bounds what one connection costs,
not the total — see [Accepted security residuals](CONFIGURATION.md#accepted-security-residuals).

**A sender's identity claim dies at the door.** The application-facing
receivers — the DaemonSet's `-ingest` listeners and the trace tier's
application ports — strip the Kubernetes identity keys a sender declares about
itself (`k8s.namespace.name`, `k8s.pod.name`, `k8s.pod.ip`, `k8s.node.name`,
`k8s.container.name`, `container.name`) at first receipt, counted
`kubescrape_ingest_identity_stripped_total{key}`. `routing` keys tenancy on
`k8s.namespace.name`, so on a listener with no credentials a pod declaring
someone else's namespace would have its records exported to that tenant's
endpoint under that tenant's headers; the siblings are exactly the keys a
resolved lookup overwrites anyway, so on a resource that resolves the strip
changes nothing, and on one that does not a claim nobody can check would name
someone else's pod on every series and every log-derived metric bound to the
resource. Enrichment cannot stand in for the strip, because a resource with no
resolvable ID has no correction available and there the declaration was the only
namespace there was.

What the strip does **not** close, said plainly so the counter is not mistaken
for a solved problem: the lookup keys (`container.id`, `k8s.pod.uid`) are exempt,
so a sender that pushes another pod's container ID — which the unauthenticated
metadata service hands out — is *resolved* into that pod's namespace and routed
to its tenant, with nothing stripped and
`kubescrape_ingest_identity_stripped_total` unmoved. That is
[accepted security residual 1](CONFIGURATION.md#accepted-security-residuals), where the
reasoning and the NetworkPolicy levers you have today are written down.

That counter is deliberately **not**
`kubescrape_ingest_reserved_stripped_total`, which stays for kubescrape's own
plumbing markers (the transform `route()` selector and the drop marker): every
conformant SDK names its own pod — a workload instrumented by the OpenTelemetry
Operator ships several of these keys on every push — so the identity strip is a
routine correction that a healthy cluster runs continuously and there is nothing
on it to alert on, while a *plumbing* marker arriving on the wire is a key only
kubescrape has a reason to set and any rate at all is worth finding. For the
same reason the identity strip logs at **debug**, throttled per key; the
plumbing strip warns.

Three things are deliberately NOT stripped. The sender's own OTLP service
triple — `service.name`, `service.namespace` and `service.instance.id` — is how
a sender names *itself*: `service.name`, the half that decides which workload's
series a sample joins, is sender-controlled by design, so a sender out to
masquerade as another workload need only declare that workload's
`service.name`, and deleting the two dimensions beside it stops nothing while
costing an honest sender its instance identity (half of the Prometheus/Tempo
job+instance pair). kubescrape reads none of the three. And this receiver's own
lookup keys (`-ingest-container-id-keys` / `-ingest-pod-uid-keys`) survive
because the strip runs BEFORE enrichment — stripping those would disable
attribution entirely.
The cost, so it is a decision and not a surprise: a sender this receiver
**cannot resolve** loses its own honestly-declared `k8s.pod.name`,
`k8s.namespace.name` and the rest of the Kubernetes half, because nothing at an
unauthenticated door can tell an honest declaration from a forgery. On the trace
tier that means an application whose spans carry k8s attributes but no
`container.id`/`k8s.pod.uid` (and no working peer-IP fallback) ships them
without those attributes — it keeps its service triple, so it is still named,
but it is no longer placed on a node or in a namespace.
