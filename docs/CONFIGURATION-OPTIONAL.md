# Configuration: journald, Kubernetes events and Azure diagnostics

[Configuration index](CONFIGURATION.md) · [Optional pipelines invariants](AGENTS-INVARIANTS.md#optional-pipelines)

- [Agent: journald](#agent-journald)
- [Agent: Kubernetes events](#agent-kubernetes-events)
- [Agent: Azure diagnostics](#agent-azure-diagnostics)

## Agent: journald

Opt-in with `-journald`, and **behind the `journald`
[build tag](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines)** (set by default): this is the
only pipeline that makes the agent need cgo, so an agent built without the tag
is fully static and refuses `-journald` at startup rather than collecting
nothing. The agent reads the systemd journal natively through
libsystemd (`github.com/coreos/go-systemd/v22/sdjournal`, cgo — the agent binary
is built with cgo and the image ships libsystemd) and exports the entries as
OTLP log records, one resource per systemd unit (`service.name` = the unit
without `.service`, `systemd.unit`, plus node attributes via the `journal` attrs
pipeline; syslog priorities map to OTLP severities; `syslog.identifier`,
`process.pid` and `systemd.transport` — the journal's `_TRANSPORT`, which is
what separates `kernel`/`stdout`/`syslog` streams sharing a unit — become
record attributes).

**The persistent journal needs `/etc/machine-id` mounted, and nothing else
reports its absence.** libsystemd is opened with `SD_JOURNAL_LOCAL_ONLY`, and
under that flag it reads a `/var/log/journal/<id>` directory only when `<id>`
equals the **container's own** machine id (`sd_id128_get_machine()`, i.e.
`/etc/machine-id`). The kubescrape image ships no `/etc/machine-id`, so an agent
that mounts the node's `/var/log` and nothing else opens the journal
successfully, blocks on entries that can never arrive, answers `/readyz` 200 and
exports zero records — with no counter moving, an untouched counter never being
exported at all. `/run/log/journal` is exempt from the rule, which is why a
volatile-journal node works without the mount and a persistent one (the
Debian/Ubuntu/RHEL default) silently does not, and why a kind-based end-to-end
test never sees it. Promtail, Alloy and fluent-bit all carry the same mount.

```yaml
volumeMounts:
  - {name: machineid, mountPath: /etc/machine-id, readOnly: true}
volumes:
  - name: machineid
    hostPath: {path: /etc/machine-id, type: File}   # File, not FileOrCreate
```

`type: File` and not `FileOrCreate`: an *empty* `/etc/machine-id` fails
`sd_id128_get_machine()` exactly as an absent one does, so creating one would
hand the agent a mount that looks right and reads nothing. The alternative, if
mounting it is impossible, is `-journald-dir=/var/log/journal` — that goes
through `sd_journal_open_directory`, which takes no `LOCAL_ONLY` flag and reads
the directory outright, at the cost of the volatile journal (an explicit
directory is opened *alone*).

`type: File` has a price outside the journal, and it is a per-node
requirement: the kubelet checks a hostPath's type before it starts the pod, so
on a node with **no** `/etc/machine-id` the mount fails and that node's
**whole** agent — logs, metrics, cadvisor, not only the journal — stays in
`ContainerCreating` (a `FailedMount` event), and a DaemonSet rollout stalls
there. With `agent.journald.enabled` (or the mount uncommented in
`deploy/agent.yaml`) every node the agent schedules on must therefore have one.
Every systemd node does; a non-systemd node (an OpenRC/Alpine edge node) has no
journal to read anyway, so give it a machine id
(`tr -d - < /proc/sys/kernel/random/uuid > /etc/machine-id`) or leave journald
off for the fleet. The failure is loud on purpose — the chart prefers a mount
that refuses to start over one that starts and reads nothing.

> **Upgrade note.** Journal records now carry an instrumentation-scope name —
> `otel_scope_name=github.com/JohanLindvall/kubescrape/agent/journald` — where
> earlier releases shipped an empty one. Every other producer named its scope;
> journald was the outlier. This is **wire-visible**: backends that turn the
> scope into a label (Loki, Elasticsearch) see a new label value, so every
> journal stream splits at the upgrade boundary. Expect a discontinuity in
> dashboards and alerts that group on labels including `otel_scope_name`, and
> match on the unit (`service.name` / `systemd.unit`) instead if you need
> continuity across the upgrade.

> **Upgrade note.** Journal severities were one grade too low at the top of the
> syslog range: priority 0/1/2 (emerg/alert/crit) mapped to FATAL/ERROR3/ERROR2
> where the OpenTelemetry logs data model says FATAL3 (23) / FATAL2 (22) /
> FATAL (21). They now use the data model's numbers, which is also what the
> enrichment step (`-enrich`) has always applied — and since enrichment
> OVERWRITES the severity whenever it parses a level out of the message, the
> same journal entry previously reported a different severity number depending
> on whether its text happened to look like a log line to a parser. **Wire-
> visible**: alerts selecting `severity_number >= 21` (or 18/19) on journal
> streams need re-checking.
>
> Severity **text** is now lowercase across every log producer — journald,
> Kubernetes events and Azure diagnostics — matching what enrichment writes and
> what `logs.rules` already matched on (the rules lowercase before comparing, so
> no rule changes). Events and Azure diagnostics previously emitted `WARN` /
> `INFO` / `ERROR` / `FATAL` / `DEBUG`. **Wire-visible** for anything comparing
> `severity_text` case-sensitively.

| Flag | Default | Description |
|---|---|---|
| `-journald-dir` | — | read a specific journal directory; empty opens the default system journal, which already covers the volatile one. **What the pipeline actually needs is the host journal MOUNTED into the container** — `/var/log/journal` (persistent) and/or `/run/log/journal` (volatile) — **plus the node's `/etc/machine-id` for the persistent half** (see below). The chart mounts all three behind `agent.journald.enabled`; a hand-rolled manifest must add them, or the reader starts, reports ready and collects nothing. The agent WARNs at startup when the resolved journal holds no readable files, and says which of the two is missing |
| `-journald-units` | — | comma-separated units (matched on `_SYSTEMD_UNIT`); empty reads everything |
| `-journald-batch-size` | `1024` | flush after this many entries |
| `-journald-max-batch-bytes` | `1048576` | flush before a batch's summed message bytes exceed this |
| `-journald-flush-interval` | `2s` | flush at least this often |
| (`-enrich`) | `true` | per-message enrichment, same switch as container logs; an explicit level in the message wins over the journal priority |

Delivery is at-least-once: the cursor is committed only after a successful
export. A READER error restarts from the committed cursor with backoff; an
EXPORT failure retries the same batch in place and never re-reads it — re-reading
rebuilds the batch, and rebuilding re-runs the per-record chain, which multiplied
the log-metric and rules counters by the number of retries an outage spanned.
The attempts are counted `kubescrape_journal_export_failures_total`. The cursor is
persisted only through `-positions-file` (there is no standalone journald
cursor file), at the tailer's cadence — at most every 10s, plus once at
shutdown, and the first position at once — because each write rewrites and
fsyncs that whole shared file: a hard kill re-reads up to ten seconds of
entries (duplicates, never loss). A first start skips the existing backlog and
saves where it started before anything is exported, so entries written while the
agent restarts are delivered even from a unit that had been quiet. That position
is the newest entry of the configured units or, if they have none yet, the time.
Two gaps remain. If the units had no entry yet, the clock is then set back, and
the agent restarts before its first export, entries stamped before the first
start are skipped. And journal files that share neither a sequence nor a boot
(after a corrupted file was replaced, or copied from another machine) are ordered
by their time stamps: while the newest entry read is stamped ahead of the clock,
new entries in another such file are skipped until the clock passes it. Without `-positions-file`, every
start begins at the journal tail. The reader says which it is at startup
(`start=tail`, `start=cursor` or `start=time`), because
"everything already in the journal is never exported" is correct behaviour that
reads exactly like a broken pipeline.

Three read-side repairs change the exported record INVISIBLY and are therefore
counted, `kubescrape_journal_entry_defects_total{defect}`: `invalid_utf8` (the
journal stores raw bytes, so U+FFFD replacement makes the body differ from what
the producer wrote), `invalid_identifier` (the same repair to the syslog
identifier, which is `service.name` for an entry without a unit) and
`no_timestamp` (the entry carried no realtime stamp, so
the record is dated with the agent's clock at read time). Each carries a
throttled warning naming the unit. An unknown PRIORITY is deliberately NOT
counted — it is visible in the record's own severity field. Over-cap messages
are a separate, already-visible event:
`kubescrape_journal_truncated_total`, plus `log.truncated` and
`log.original_length` on the record itself.

## Agent: Kubernetes events

Opt-in with `-events`. Kubernetes events are a **cluster-wide** stream, not a
per-node one, so this pipeline runs the agent binary as its own single-replica
Deployment with every per-node pipeline off — see
[deploy/events.yaml](../deploy/events.yaml) or `events.enabled=true` in the
chart:

```sh
kubescrape-agent -events \
  -logs=false -metrics=false -cadvisor=false -node-metrics=false \
  -metadata-endpoint=http://kubescrape.monitoring \
  -otlp-endpoint=otel-collector.monitoring:4317
```

It is deliberately **not** part of the DaemonSet: that would put cluster-wide
`events` read plus lease/ConfigMap write credentials on every node (the
DaemonSet's ServiceAccount holds only `get` on `nodes/metrics` and
`nodes/stats`), and every
non-leader would poll the election Lease once per retry period — an
API-server fan-out that grows with the node count. Exactly one replica reads
at a time (a `coordination.k8s.io` **Lease**), so a rolling update's overlap,
or `replicas > 1`, never double-ships.

| Flag | Default | Description |
|---|---|---|
| `-events` | `false` | enable the events reader |
| `-events-namespace` | — | watch one namespace; empty is cluster-wide |
| `-events-start` | `auto` | where a **cold** start begins (no stored position): `end` skips the backlog, `start` replays everything still within the API server's event TTL (typically 1h), `auto` resumes the stored position and otherwise behaves as `end` |
| `-events-batch-size` | `512` | flush after this many events, **clamped to the retained-batch cap** (16384). The startup backlog walk blocks the single reader goroutine and services no flush ticker, so its only trigger is this count — unclamped, a larger value made the trigger unreachable and shed the entire backlog into `kubescrape_events_overflow_dropped_total` before the watch even opened. A failed export during that walk makes it **wait** at the cap, retrying in place, rather than read on and shed: what it has not read is still in the API server, so a collector outage costs a paused walk (at worst a continue token aging out and another relist), never loss |
| `-events-flush-interval` | `2s` | flush at least this often |
| `-events-position-interval` | `10s` | how often the position is written to its ConfigMap. A write per event would be an API-server write per event, so this bounds how much is **replayed** after a hard kill (bounded duplicates, never loss); a graceful stop always writes a final position. A position that has not moved since the last write is not rewritten (so on a quiet cluster the ConfigMap's `updated` stamp means the last checkpoint that MOVED), except for the first write of each leadership term, which records the new holder |
| `-events-position-configmap` | `kubescrape-events-position` | ConfigMap holding the resume position |
| `-events-lease` | `kubescrape-cluster-leader` | Lease coordinating the singleton |
| `-events-lease-namespace` | — | namespace for the Lease and the ConfigMap; empty uses this pod's own (`$POD_NAMESPACE` via the downward API, else the ServiceAccount projection) |
| `-kubeconfig` | — | kubeconfig for the watch; empty uses the in-cluster config (only read with `-events`) |

RBAC: `list`/`watch` on core (`""`) `events` cluster-wide — or, with
`-events-namespace`, in that one namespace only (the chart then renders a Role
and RoleBinding there instead of the ClusterRole) — the reader is
core/v1 only and does exactly one LIST (paginated on a relist) plus one WATCH,
so it needs neither `get` nor the `events.k8s.io` mirror — plus
`get`/`create`/`update` on `leases` and `configmaps` in the reader's own
namespace, name-scoped to the one Lease and the one ConfigMap the flags above
name (`create` excepted: RBAC ignores `resourceNames` there).

**Records.** The body is the event message, with `k8s.event.reason`,
`k8s.event.action`, `k8s.event.type`, `k8s.event.count`, `k8s.event.name`,
`k8s.event.uid`, `k8s.event.involved_object.*` and
`k8s.event.reporting_component`/`_instance` as record attributes; severity
comes from the event type (`Warning` → severity number WARN with the text
`warn`, anything else → INFO / `info` — the lowercase text is new, see the
upgrade note under [journald](#agent-journald)). The **resource is
the involved object's own**: an event about a pod is resolved through the
metadata service (`GET /v1/pods/{ns}/{name}`, with the UID cross-checked so a
recreated pod of the same name cannot lend its identity to an event about its
predecessor) and carries the same `k8s.*`/`service.*` attributes as that pod's
container logs, so events and logs line up in one query. Other kinds get
`k8s.namespace.name` plus the kind's own name attribute. Aggregated events
(the API server's `count`/`lastTimestamp` rollup) arrive as MODIFIED and are
exported as fresh occurrences. This reader's own node is never stamped on a
record — the node an event is about is the involved object's property.

A Pod that does **not** resolve — the metadata service could not answer, or a
pod of that name exists but is not the one the event names — is still exported, under the
identity the event itself carries, and counted
`kubescrape_events_unresolved_total{reason}` (`lookup` or `uid_mismatch`) with a
throttled Warn naming the pod. That is lost **correlation**, not lost data,
which is exactly why it needs its own counter: correlation is the point of this
pipeline, the events keep flowing when it fails, and every other counter stays
green. A sustained rate means the metadata service is not answering; a
`uid_mismatch` rate means pods are being recreated under the same name faster
than the events about them are delivered. Events about static pods are not
refused: the kubelet names its own UID for the pod in them, and that UID is
checked against the mirror pod's `kubernetes.io/config.mirror` and
`kubernetes.io/config.hash` annotations, by the same rule as
[the kubelet's statistics](CONFIGURATION-METRICS.md#statssummary--ephemeral-storage-and-volumes). Each lookup is bounded at 2s, and one
that runs out of it (a metadata service that hangs rather than refuses) pauses
pod lookups for 30s, with a throttled Warn: the lookups run on the reader's only
goroutine, so an unbounded hang would stall the event stream itself, and the
paused events export and count exactly like any other failed lookup. A failed
resolution is remembered for 30s and then asked again, so events about a pod
that arrive after the metadata service recovers carry its identity even while a
collector outage keeps the earlier ones buffered.

**Delivery** is at-least-once, as everywhere else: the position (the watch
`resourceVersion` plus a timestamp watermark) is persisted only *after* the
collector acks, and it lives in a ConfigMap rather than a node-local file
because the leader moves — the successor of a killed pod resumes where its
predecessor stopped. A written position is only ever a *lower bound* on what
was delivered, so even a zombie writer can at worst cause a replay, never a
gap. When the API server's watch window has passed (`410 Gone`) the reader
re-lists and the watermark suppresses what it already shipped; resumption is
therefore exact only within that window (minutes) — beyond it, the replay
protection is the watermark.

The whole agent chain applies: `logScrubbing`, `logAttributes`, `-enrich`,
`logMetrics` (which observe every event, including dropped ones),
`logs.rules`, Starlark transforms, `routing` and the disk buffer.

## Agent: Azure diagnostics

Opt-in with `-azure-diagnostics`. Azure resources stream their **diagnostic
settings** output — resource logs and platform metrics — to an Event Hubs
namespace; the agent consumes it over the namespace's **Kafka endpoint**
(franz-go, port 9093) and exports OTLP. Like `-events` it is cluster-scoped
and belongs in the singleton Deployment (`azure.enabled=true` in the chart
renders it there), not the DaemonSet — but it needs **no leader election**:
the Kafka consumer group is the coordination (each partition is owned by
exactly one member), and its **committed offsets are the resume position**,
shared across restarts and replicas with no ConfigMap. `replicas > 1` simply
share partitions.

It is **behind the `azure` [build tag](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines)**
(set by default): its Kafka client is 11 franz-go packages (≈5 MB) shipped in
every DaemonSet image for a pipeline only the singleton Deployment ever runs, so
`make build TAGS=journald,events` drops it — and `-azure-diagnostics` on such a binary
is a startup error, caught by `-check-config`.

| Flag | Default | Description |
|---|---|---|
| `-azure-diagnostics` | `false` | enable the consumer |
| `-azure-eventhub-namespace` | — | comma-separated namespace hosts (`myns.servicebus.windows.net`; the portal's Endpoint form `sb://myns.servicebus.windows.net/` is accepted too), one client each; may be omitted when the connection strings supply it, where at most one is allowed as an override |
| `-azure-eventhub-topics` | — | comma-separated hubs; empty consumes the hub an entity-scoped connection string's `EntityPath` names, else every hub matching `^insights-.*` (the names diagnostic settings create by default) |
| `-azure-eventhub-group` | `$Default` | consumer group holding the committed offsets; an empty value is refused at startup (and by `-check-config`) |
| `-azure-eventhub-connection-string-file` | — | comma-separated files, one connection string each, namespace- or entity-scoped → **SASL PLAIN** (re-read per connection, so rotation needs no restart), **one client per file**; empty → **managed identity** |
| `-azure-client-id` | `$AZURE_CLIENT_ID` | user-assigned managed identity / workload identity client id |
| `-azure-tenant-id` | `$AZURE_TENANT_ID` | Entra tenant for workload identity |
| `-azure-start` | `end` | where a group with **no committed offsets** starts: `end` (skip the backlog) or `start` (replay everything the hubs retain) |
| `-azure-metric-prefix` | `azure.` | prefix for converted metric names |

**Auth.** Two paths. A **connection string** authenticates as SASL PLAIN
(user `$ConnectionString`, the string as the password). **Managed identity**
authenticates as SASL OAUTHBEARER with a Microsoft Entra token scoped to the
namespace: AKS **workload identity** when its environment is present (the
webhook-injected federated token file + `$AZURE_CLIENT_ID`/`$AZURE_TENANT_ID`
— in the chart, setting `azure.clientId` annotates the ServiceAccount and
labels the pod so the webhook injects them), else **IMDS** (system-assigned,
or user-assigned via `-azure-client-id`). Tokens are cached and refreshed
ahead of expiry; a token-endpoint blip serves the still-valid cached token,
and a failed fetch is not re-attempted for 30s (never past the cached token's
own expiry) so an unreachable endpoint does not put a round trip in front of
every new Kafka connection. When the consumer is rebuilt after a fetch error
that only a new client can clear — the broker refusing the group or the
cluster to this credential (`GROUP_AUTHORIZATION_FAILED`,
`CLUSTER_AUTHORIZATION_FAILED`), or rejecting it at the **SASL handshake** for
several seconds (`SASL_AUTHENTICATION_FAILED`) — the cached token is dropped
with it, so fixing a wrong role assignment takes effect at the next rebuild
rather than at the token's next expiry, which can be the better part of an hour
away.
Both protocols are implemented directly (two small HTTP exchanges) — no
Azure SDK dependency. On the Azure side the identity needs the **Azure Event
Hubs Data Receiver** role on the namespace (or hub); a connection string
needs a policy with the **Listen** claim.

**Connection-string scope.** Both shapes are accepted, and which one you paste
changes the topic default:

```
# namespace-scoped — copied from the NAMESPACE's shared access policies
Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=<key>

# entity-scoped — copied from ONE event hub's shared access policies
Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=<key>;EntityPath=azure
```

An `EntityPath` both names a hub and bounds what the credential may reach (a
SAS rule's scope is the resource it was created on), so with no explicit
`-azure-eventhub-topics` the consumer subscribes to exactly that hub. That is
not a convenience — the `^insights-.*` default would not work:

* it is a *pattern*, and your entity is rarely named `insights-...`, so it
  matches nothing and the consumer joins the group and then reads no topic at
  all, which looks exactly like a hub with no traffic; and
* being a pattern, it makes the client request metadata for the **whole
  namespace**. How an entity-scoped key is answered there is undocumented; the
  nearest precedent (entity-level *OAuth*,
  [azure-event-hubs-for-kafka#159](https://github.com/Azure/azure-event-hubs-for-kafka/issues/159))
  had the broker closing the connection. Treat namespace-wide metadata as
  unsupported for such a credential rather than as something to rely on.

An explicit topic list still wins; if it does not include the `EntityPath`
hub, startup warns, because every fetch will then fail authorization. If you
want one deployment to consume *several* hubs, use a **namespace-level**
policy with **Listen** — that is the shape the regex default is built for.

The string is sent as the SASL password **verbatim**, `EntityPath` included.
Do not strip it: SAS scope follows the rule the key was created on, so
stripping cannot widen access, while an entity-level rule *name* is only
unique within its entity. If an entity-scoped string is genuinely refused, the
fix is a namespace-level policy, not an edited string.

**Several hubs.** How many *clients* that takes depends on how many
*credentials* it takes, because a Kafka connection authenticates exactly once:

| you have | you get |
|---|---|
| one namespace-scoped string (or managed identity) + `-azure-eventhub-topics=a,b` | **one** client, both hubs |
| *N* entity-scoped strings (`-azure-eventhub-connection-string-file=a,b`) | ***N*** clients, one hub each |
| *N* namespaces (`-azure-eventhub-namespace=ns1,ns2`, managed identity) | ***N*** clients, sharing the topic list |

So prefer a namespace-level policy with **Listen** when you can: one client,
one group, one set of offsets. Entity-scoped credentials force one client per
hub — that is a property of SAS, not of this agent. Each client owns its
offsets and its `/readyz` gate; with more than one, the gate names what it
consumes (`azure-eventhub[myns.servicebus.windows.net/azure]`), so an
unreadable hub is identified rather than masked by a readable sibling. Two entries resolving to the same namespace *and* topics are refused as
a duplicate — and so is an entity-scoped string for an `insights-*` hub beside
a namespace-scoped one for the same namespace, whose `^insights-.*` default
already reads that hub: accepted, every record of it would be exported twice.

**Consumer groups span the namespace,** which is why the group name is not
always the one you configured. Event Hubs' Kafka groups are autocreated and
distinct from the AMQP ones (there is no need for `$Default` to exist), but
they are namespace-wide names — so several clients sharing one there are one
*group*. That is correct when they share a subscription (members split
partitions) and a trap when they do not: the group **leader** computes the
assignment from the union of the members' subscriptions using *its own*
metadata, and an entity-scoped credential is not authorized for its siblings'
hubs, so it sees no partitions for them and assigns none — starving them in a
way that looks exactly like a hub with no traffic.

So when a namespace has more than one client, each gets its own group,
`<group>.<topics>` (e.g. `$Default.azure`; the `^insights-.*` default is
spelled `insights`, or `insights-regex` beside a hub literally named
`insights`), logged at startup; a namespace
with a single client — and every namespace when there are several, since their
groups cannot collide — keeps the name verbatim. (Two clients of the *same*
namespace and topics never arise: that is the duplicate refused above.)
**One consequence worth planning for:** growing a namespace from one client to
several renames the first one's group, and a group's committed offsets *are*
the resume position — so that transition restarts consumption per
`-azure-start` rather than resuming where it left off.

**Position.** A partition without a committed offset gets one as soon as it is
assigned, before anything is exported: the oldest retained record with
`-azure-start=start`, the first record since the agent started with `end`. A
restart therefore resumes there, and a hub created while the agent runs is read
from its first record. `end` compares record timestamps with the agent's clock,
so a clock that runs ahead of the producers' skips records from that interval.
The agent's start also decides for a hub that was created, but not yet
discovered, when the agent restarted: with `end`, the records it received before
the restart are skipped.
An existing commit always wins over `-azure-start`. If its offset is no longer
in the log (it expired, or the hub was truncated or recreated), reading resumes
at the oldest retained record. So does a running reader that has received nothing
yet; one that has re-reads a truncated hub from one minute before the last
record. Each reset logs a warning naming the
hub and partition, and `kubescrape_azure_offset_resets_total` counts it; a reader
that retention overtakes while it consumes is only logged. If a starting position
cannot be looked up or committed, a warning says so,
`kubescrape_azure_commit_errors_total` counts each attempt, and it is retried, at
most 30 seconds apart, until it is committed or a record arrives.
These retries run between exports, so while they fail they can delay exporting by
about a second each, longer if a broker does not answer.

**Readiness.** The `azure-eventhub` gate opens once a client has proved that it
can work:

- it received a record; or
- the broker accepted an offset commit for every partition assigned to it. An
  existing commit is committed again unchanged for this, so a quiet hub becomes
  ready too. A refused commit is retried, at most 30 seconds apart; or
- it owned no partition for 15 seconds after joining the group, as a surplus
  replica does. `kubescrape_azure_partitions_assigned` covers that state.

An identity without read permission therefore stays not ready, and the log names
each refused hub and partition. So does a client that finds no hub to consume,
which never joins the group. The gate does not close again: after a rebalance, or
when the consumer is rebuilt because its credential was rejected, watch the
warnings and counters. A client that was not ready yet has to prove itself with
its new partitions or connection.

**Records.** Each Event Hubs message is the `{"records":[...]}` envelope;
every record is classified individually, so logs and metrics may share a
hub. A **log** record exports with the record's verbatim JSON as the body,
severity from `level`, and `azure.category`, `azure.operation.name`,
`azure.result.type`/`.description` (scrubbed), `azure.correlation.id` and
`azure.tenant.id` as record attributes. `azure.category` comes from the
envelope's own `category` field and is distinct from the `azure.event_category`
that `-enrich` may stamp from an `eventCategory` key inside the body — related
concepts, different source fields, so both are kept. A **metric** record — Azure's
pre-aggregated window statistics — becomes **real OTLP gauge data points**,
one per present aggregation: `azure.<metricname>.count`/`.total`/`.minimum`/
`.maximum`/`.average`, with `azure.metric.timegrain` on the data point
(gauges because each value describes one closed timeGrain window — the shape
the widely-deployed Prometheus Azure exporters use; `sum_over_time` and
friends recover longer windows).

**Resource identity.** The ARM resource the record describes becomes the
OTLP resource: `cloud.provider=azure`, `cloud.resource_id` (verbatim),
`cloud.account.id` (subscription), `azure.resource_group.name`,
`azure.resource.type`, `azure.resource.name`, `cloud.region` — with
`service.name` = the resource name, `service.namespace` = the resource
group and `service.instance.id` = the lowercased resource ID, so Mimir
job/instance identity works out of the box and two same-named resources in
different groups never merge.

**Delivery** is at-least-once: offsets are committed only after the
collector (or the disk buffer) acknowledges **both** signals of a poll. A
crash or rebalance before the commit replays the poll (duplicates, never
loss); a payload the collector permanently rejects — and any undecodable
message — is counted and committed past, so one poison batch cannot wedge a
partition. The log path runs the whole shared chain: `logScrubbing` (before
anything copies from the body), `logAttributes`, `-enrich`, `logMetrics`,
`logs.rules`, Starlark transforms, `routing` and the disk buffer.
