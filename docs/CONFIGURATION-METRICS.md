# Configuration: scraped metrics

[Configuration index](CONFIGURATION.md) · [Metrics invariants](AGENTS-INVARIANTS.md#metrics)

- [Agent: metrics scraping](#agent-metrics-scraping)
- [Agent: kubelet scrapes (cadvisor, node, stats summary)](#agent-kubelet-scrapes)
- [Agent: high-frequency cgroup sampling](#agent-high-frequency-cgroup-sampling)
- [Metrics config](#metrics-config)

## Agent: metrics scraping

| Flag | Default | Description |
|---|---|---|
| `-scrape-interval` | `30s` | one cycle scrapes every target of this node; must be positive (a non-positive one would stop the whole scrape loop, kubelet scrapes included — `-metrics=false -cadvisor=false -node-metrics=false -kubelet-summary=false` is off) |
| `-scrape-timeout` | `15s` | per target. A non-positive value does not mean "no timeout": it *is* each request's context budget, so it would expire before the request went out and every target plus all three kubelet scrapes would fail with `context deadline exceeded`. Passing one is **refused at startup**, `-check-config` included — there is no spelling of "unbounded" here |
| `-scrape-concurrency` | `4` | concurrent target scrapes |
| `-metrics-batch-size` | `10000` | export chunk size in data points — a 100k-series target is exported in ten chunks and never held in memory |
| `-metrics-batch-bytes` | `3145728` | also flush a chunk once its estimated encoded size reaches this (`0` = the 3 MiB default; **negative** disables the byte bound, leaving only `-metrics-batch-size`). The collector's gRPC receive limit applies to the **decompressed** message (4 MiB by default), which a label-rich target (kube-state-metrics, Istio) can exceed well before the point limit — every export of that target would then fail, so this bound is what keeps a chunk deliverable |
| `-scrape-max-samples` | `0` | abort a single scrape beyond this many samples (0 = unlimited) |
| `-scrape-exemplars` | `false` | negotiate OpenMetrics and attach exemplars to counter and histogram points (`trace_id`/`span_id` map to OTLP trace/span fields) |
| `-scrape-health-metrics` | `true` | export synthetic `up`, `scrape_duration_seconds` and `scrape_samples_scraped` gauges per target after each cycle |
| `-scrape-native-histograms` | `false` | offer the Prometheus **protobuf exposition** to annotation/monitor targets — splitter-backed ones included — and convert native histograms to OTLP **exponential histogram** points (a split rule routes native points through the same groupBy/enrichment machinery as every other kind). A family carrying both native and classic data uses the native representation; a custom-bucket message (NHCB, schema −53) whose bounds live in `custom_values` is REFUSED and counted — `kubescrape_scrape_malformed_total` standalone, `kubescrape_scrape_histogram_mixed_total{dropped="nhcb"}` inside a native family — because client_model v0.6.2 (Prometheus' own pin) does not generate that field, so the bounds are unreachable; one that also carries classic `bucket` rows converts through the classic path; each delimited message is bounded at 4 MiB on the wire AND by an estimate of the heap it would DECODE to, checked before the decode (an in-cap message of empty metrics inflates ~63x, a dense real histogram family ~9x) — past either the scrape fails as `kubescrape_scrape_failures_total{reason="body"}`, with what was converted before the message still exported; targets that ignore the Accept header keep serving text (the parse mode follows the response Content-Type) |

Series filters and target splitters live in the `metrics` section of `-config`
([below](#metrics-config)).

Histograms and summaries are converted to proper OTLP Histogram/Summary
points (de-cumulated buckets, explicit bounds, quantiles); counters become
cumulative monotonic sums.
Their start time is the agent's own start. A sample whose
exposition timestamp is not later than that is exported without a start time.

Per-target outcomes — pipeline, URL, source, monitor, up, error, duration,
samples, scrape time — are served on `GET /debug/targets` (failures first,
then pending, then by URL): the human-readable counterpart of the health
gauges. The snapshot **merges across cycles** rather than showing only the
last one: per-target cadences mean a cycle scrapes only what was due, so a
long-interval target keeps its LAST outcome (`scraped` says how old it is), a
discovered-but-never-scraped target appears as `"pending": true` instead of
not at all, and a target only disappears when a *successful* listing no
longer contains it. Targets derived from monitor endpoints may carry
`insecureSkipVerify`, a `serverName`, Secret references for their credentials
and TLS material — `bearerTokenSecret`, `basicAuth`, `authorization` and the
secret-backed `tlsConfig` `ca`/`cert`/`keySecret` (resolved via
`GET /v1/scrape-auth/...`, which requires `-scrape-auth-secrets` on the
metadata service) — and keep/drop `metricRelabelings` applied per sample —
all honored automatically, no agent flags involved.

**When nothing is being scraped**, read `kubescrape_scrape_targets` first: the
targets this node was handed on the last successful fetch, after the transforms
file's `targets:` hook. **Absent** means annotation and monitor scraping is off
(`-metrics=false`); **0** means the metadata service answered and this node has
no targets, or that the hook dropped them all — the agent warns naming the node
and which of the two it is, re-states it every 30 minutes while it stays true,
and logs an Info when targets appear.
It does not count the kubelet pipelines, which are configured rather than
discovered.

**When the metadata service cannot be reached** — it is a singleton, so a
rollout or a node drain is enough — the agent keeps scraping the list its last
successful fetch returned, for up to **five minutes** (the transforms file's
`targets:` hook re-applied each cycle), so the outage costs no discovered target
its data; `kubescrape_scrape_targets` keeps its last-successful-fetch value
throughout. The bound exists because that list is a snapshot of pod IPs: an
address freed by a pod deleted during the outage can be recycled on this very
node, and for as long as the stale list is honoured it is scraped under the
dead pod's identity. Past the bound, discovered targets are not scraped until
the service answers (the kubelet scrapes continue either way). The agent logs
`fetching scrape targets failed` once at the transition, repeats it at most once
a minute with the failure count and the outage length, logs the moment the
stale list stops being reused, and logs `fetching scrape targets recovered` when
it ends; `kubescrape_metadata_requests_total{outcome="error"}` is the ongoing
signal. A monitor's secret-ref credentials ride the same outage: a resolved
value is re-fetched once a minute, and a refresh that fails WITHOUT a verdict
(unreachable, a timeout, a 5xx — including the service's `upstream` while the
API server is down) keeps serving the value last resolved for up to ten
minutes, with a throttled warning, while a refusal (401/403/404) drops it at
once.

**When everything is `up=0`**, read `kubescrape_scrape_failures_total{reason}`
before anything else. It is the breakdown of
`kubescrape_scrapes_total{outcome="error"}` (the two move from the same place
once per scrape, so their sums agree by construction), and its fourteen
reasons take completely different remedies — `dns`/`connect`/`tls`/`timeout` mean the
target was not reached, `unauthorized`/`status` mean it answered and refused,
`auth`/`relabel` mean the scrape never left this agent, and `export` means the
target is **innocent** and the collector is refusing the payload. The
accompanying `scrape failed` Warn carries the URL and, for
`unauthorized`/`auth`/`proto_refused`/`export`/`tls`, a `note=` naming the
remedy. [FIRST-RUN.md](FIRST-RUN.md#every-target-is-up0) has the full table.

At `-log-level=debug` the agent additionally answers, per object, "why is this
cadvisor series unlabelled" and "why does this pod have (or not have) a pause
resource".

## Agent: kubelet scrapes

| Flag | Default | Description |
|---|---|---|
| `-kubelet-endpoint` | — | kubelet base URL, typically `https://$(NODE_IP):10250` with `NODE_IP` from the downward API. On an IPv6 node that expands to a BARE IPv6 literal (`https://fd00:10::5:10250`), which `net/url` refuses since Go 1.26's strict-colon host parsing — the agent re-forms the authority with `net.JoinHostPort` (`https://[fd00:10::5]:10250`), so the one default serves both families; do NOT pre-bracket it in the manifest, which renders `[10.0.0.5]` on IPv4 and is rejected as an invalid IP-literal. A bare IPv6 authority is read **host:port first**, because both readings succeed on `https://fd00::1:8443` — a 1-4 digit port is also a legal hextet — so a kubelet on a non-default port below 10000 works too; if you really mean an address whose last group is decimal, bracket it (`https://[fd00::1:8443]`). `-check-config` parses the value and refuses one no request can be built from. Empty disables all THREE kubelet scrapes (cadvisor, node-metrics, stats-summary) |
| `-kubelet-token-file` | ServiceAccount token | bearer token towards the kubelet, re-read at most once a minute (a failed re-read keeps the last good token). Needs `get` on `nodes/metrics` for the cadvisor and node-metrics scrapes, plus `nodes/stats` for `-kubelet-summary`; the shipped manifests and the chart grant both |
| `-kubelet-insecure-tls` | `true` | kubelet serving certificates are typically self-signed |
| `-cadvisor-rollups` | `true` | `false` drops the hierarchy aggregates (`/`, `/kubepods`, QoS/system slices) and pod-level rows of container-scoped families, keeping container-level series, `container_network_*` and `machine_*` |

**A metadata outage costs attribution, not data.** Every enriched kubelet
pipeline resolves the objects it describes through the metadata service, and
those lookups are bounded by a **per-scrape allowance of half the scrape's
budget** — the smaller of `-scrape-timeout` and `-scrape-interval` (for a
monitor target, also its own `scrapeTimeout`/`interval`), so raising the
timeout past the interval moves nothing. Past it the remaining objects are not
looked up at all: they export
under the identity the payload itself carried and lose only the join, and the
scrape ships.

The allowance exists because the two outage shapes are not alike. A metadata
service that **refuses** connections is harmless — lookups fail instantly, the
scrape actually gets *faster*, and attribution is all that is lost. One that
**hangs** — a partition, a dropping firewall, a blackholed address — used to
consume the entire scrape budget and take *both* kubelet pipelines down with it,
discarding stats already parsed: measured on a live cluster, 23 consecutive
cycles of `context deadline exceeded` on cadvisor and summary together, with
~3300 summary samples and ~6100 cadvisor samples parsed and then thrown away,
while the `/metrics` pipeline beside them — the one that resolves nothing — kept
succeeding. The allowance turns the hanging case into the refused case.

When it binds, `kubescrape_scrape_metadata_budget_exhausted_total{pipeline}`
counts the scrape (once per scrape, not per shed object) and a warning naming
the allowance and the budget it was cut from (`scrapeBudget`) is logged at most
once a minute per pipeline. A sustained rate
means the metadata service is slow or unreachable and this node's series are
arriving unjoinable.

The RESULT of that — a resource built without an answer — is
`kubescrape_cadvisor_unresolved_total{level}` (`container` or `pod`), counted
once per resource per exported chunk, and `kubescrape_summary_unresolved_total`
for `/stats/summary`. The rows still export under whatever identity their own
labels carry, so this costs the owner chain, the pod labels and a real
`service.name` rather than the measurement. A steady low rate is ordinary — a
container started seconds ago has no id in the API server yet and resolves on a
later cycle — while a sustained or fleet-wide rate is the same condition the
budget counter reports, seen from the other end. At `-log-level=debug` the
agent names, per object, why a cadvisor row could not be attributed and why a
pod did or did not get a pause resource.

cadvisor series are split into one OTLP resource per pod/container, keyed by
the cgroup path in the `id` label: the container ID resolves the exact
container incarnation through the metadata service; pod-scoped series (e.g.
`container_network_*`) resolve by namespace/name cross-checked against the
cgroup pod UID.

### `/stats/summary` — ephemeral storage and volumes

| Flag | Default | Description |
|---|---|---|
| `-kubelet-summary` | `false` | scrape `<kubelet-endpoint>/stats/summary`, the kubelet's JSON stats report |

The kubelet's third endpoint is **JSON, not exposition**, and it is the only
source of one number an operator repeatedly wants: **per-pod ephemeral-storage
usage** — a pod's containers' writable layers, plus their logs, plus their
on-disk `emptyDir`s. That is the quantity the kubelet's eviction manager
measures a pod against, and the one `limits["ephemeral-storage"]` bounds.
Neither cadvisor nor kube-state-metrics reports it. Also only here: per-container
log bytes, **inodes-used** at every level (cadvisor has no metric for it
anywhere), and every volume the kubelet can measure — `emptyDir`, `configMap`,
`secret` and the projected token included — attributed to the pod that mounts
it.

**It is OFF by default because of RBAC, not cost.** The kubelet authorizes
`/stats/*` against the `nodes/stats` subresource, while `/metrics` and
`/metrics/cadvisor` go through `nodes/metrics` — so a binary that rolls ahead
of its ClusterRole 403s on every node in the fleet, every scrape interval, with
the ClusterRole looking correct. The shipped manifests and the chart grant
`nodes/stats` **unconditionally** for that reason, rather than behind the
value: enabling the scrape through `extraArgs` is a thing people do.

**What overlaps, stated plainly**, because `/metrics/cadvisor` is not silent
about filesystems — it carries `container_fs_usage_bytes`,
`container_fs_limit_bytes` and the inode pair, keyed by *device*:

* the eighteen `k8s.node.{filesystem,imagefs,containerfs}.*` restate cadvisor's
  root-cgroup rows, adding the nodefs/imagefs/containerfs **role** the eviction
  thresholds are written against, which a device name cannot give you. Note the
  two sides arrive under **different `job` and `instance`** — the summary node
  resource is `service.name=kubelet`, `service.instance.id=summary-<node>`, the
  cadvisor rollup resource `cadvisor-<node>` — so the overlap cannot be
  deduplicated, or even compared, in a single backend query without a join on
  `k8s.node.name`;
* `k8s.pod.process.count` is **not** a pre-summed `container_processes`, though
  it is tempting to read it as one. Measured on a live node, three different
  numbers exist for one pod: the pod-cgroup row reads 0, the sandbox row 1, and
  the app container its own count. This is the kubelet's own figure for the pod,
  and it survives `-cadvisor-rollups=false`, which deletes the pod-cgroup row;
* `k8s.container.ephemeral_storage.usage{fs.type="rootfs"}` **has no cadvisor
  counterpart on a modern node**, whatever the family names suggest. Measured on
  v1.33.1 + containerd, `container_fs_usage_bytes` is emitted only for `id="/"`,
  keyed by device, with `container=""` and `pod=""` — there are no per-container
  filesystem rows for it to disagree with. Treat the per-container figure as
  this endpoint's alone;
* on a PVC-backed volume the six `k8s.volume.*` restate `kubelet_volume_stats_*`
  from the `-node-metrics` scrape, adding the pod attribution those lack (they
  carry namespace and PVC only). Not reproducible on kind, whose default
  StorageClass yields hostPath PVs that the kubelet measures on *neither* side.

**A caveat on `k8s.volume.available` and `k8s.volume.capacity`.** For a volume
that lives on the node filesystem — `emptyDir`, `configMap`, `secret`, the
projected token — the kubelet reports the **node filesystem's** free and total
bytes, repeated identically for every such volume, because that genuinely is
the space the volume can grow into. Only `usage` and the inode triple describe
the volume itself. So a "volume percent full" alert built from
`usage / capacity` measures the node's disk, not the volume, and reads near-zero
for every one of them. Alert on `k8s.volume.usage` directly, or restrict the
ratio to PVC-backed volumes (those carrying
`k8s.persistentvolumeclaim.name`).

CPU, memory, network and swap are left to the cadvisor scrape entirely.

**Attribution is the point.** Every statistic lands on the resource for the
object it *describes* — a container stat on that container's resource, a pod
stat on the pod's, a volume stat on its **pod's** resource with
`k8s.volume.name` on the data point (a volume is a property of the pod, not an
identity of its own), a node stat on the node's. The resource is built by the
same code a cadvisor row goes through, so these series **join** cadvisor's for
the same `container.id`.

Static (mirror) pods resolve too, and the mechanism is worth knowing because
the obvious implementation is wrong. A kubelet mints a static pod's UID from
its manifest, so it matches no pod in the API server and a UID lookup misses
forever — which would leave `kube-apiserver`, `etcd`, `kube-scheduler` and
`kube-controller-manager` permanently unattributed, on the node whose disk is
most likely to fill. Falling back to namespace/name would fix those and break
something worse: a pod that merely **reuses** a name would lend its identity to
statistics about its predecessor. So the UID cross-check is *redirected* rather
than dropped — the kubelet stamps that same UID onto the mirror pod as
`kubernetes.io/config.hash`, which the mirror client copies to
`kubernetes.io/config.mirror`, and a by-name answer is accepted only when one
of those annotations equals the UID the kubelet reported. A name-reusing pod
carries neither and stays unresolved.

An object the metadata service cannot place is **still exported**, carrying the
identity the payload itself gave it; what it loses is the join. That is counted
by `kubescrape_summary_unresolved_total{level}`, once per object per scrape
rather than per data point.

A container is placed by its **name** inside its pod's document, and a name is
not an incarnation: just after a restart the document can still name the
previous container. When the container's `startTime` postdates the document's
start time the agent asks the metadata service again, and while the service
has not caught up (usually a second or so) the container is exported without
`container.id` and counted as unresolved, rather than under the dead
container's id — which would give it `service.instance.id=cadvisor-<old id>`
and join nothing.

Cost, measured on a synthetic 110-pod node with two containers and two measured
volumes each: **2550 data points per scrape** — 1320 volume series (just over
half, at six per measured volume), 880 container, 330 pod and 20 node. The lever
is a drop rule under `metrics.pipelines.summary`, which sees the data-point
attributes (`k8s.volume.name`, `fs.type`) as labels; the flag itself is all or
nothing.

A stat carries **its own timestamp**, not the scrape's, and volume statistics
are **older than the "roughly a minute" the kubelet's refresh period suggests**.
Measured over six consecutive scrapes on a 12-pod node (n=72 volume points, age
taken against the fetch instant): min 6s, median 56s, p90 107s, **max 167s**,
with 42% older than 60 seconds. The kubelet refreshes volume stats on its own
jittered cycle and the jitter compounds, so size a staleness alert against the
p90, not the period. Stamping scrape time instead would fabricate freshness; an
unrefreshed stat re-sends an identical (series, timestamp, value) triple, which
Prometheus accepts as idempotent.

## Agent: high-frequency cgroup sampling

| Flag | Default | Description |
|---|---|---|
| `-cgroup-stats` | `false` | sample container cgroups directly and export the distribution of each `-scrape-interval` window |
| `-cgroup-stats-interval` | `1s` | sampling period; must be well below `-scrape-interval` |
| `-cgroup-stats-discover-interval` | `15s` | how often the container set is re-read from the hierarchy; the blind spot for short-lived containers |
| `-cgroup-stats-root` | — | cgroup v2 mount point; empty autodetects `/sys/fs/cgroup` |

The cadvisor scrape above reads a cumulative counter once per
`-scrape-interval`, which yields exactly one number: the average over that
window. A container that pins 4 cores for 2 seconds inside a 60s window is
reported as ~0.13 cores. Shipping 1s raw series instead would restore the
signal at 30-60x the egress.

`-cgroup-stats` samples each container's own cgroup at
`-cgroup-stats-interval` and exports ten gauges per container per window,
named in cadvisor's Prometheus style so they sit beside the series they
explain:

| Metric | Unit |
|---|---|
| `container_cpu_usage_stddev` / `_max` / `_min` / `_mean` | cores (the *rate* of `cpu.stat`'s `usage_usec`, hence no `_seconds` in the name) |
| `container_cpu_usage_samples` | readings taken this window |
| `container_memory_working_set_bytes_stddev` / `_max` / `_min` / `_mean` | bytes (`memory.current − inactive_file`, cadvisor's own definition) |
| `container_memory_working_set_bytes_samples` | readings taken this window |

`_mean` and `_samples` exist because the other four are not interpretable
alone. cadvisor's CPU *counter* yields the window mean as a `rate()`, but its
`container_memory_working_set_bytes` is a gauge sampled once per scrape, so the
average working set was available nowhere; and `-cadvisor=false` (or a failing
kubelet scrape) removes the CPU one too. `_samples` is **this** window's own
reading count, so a value below 2 says the four statistics beside it are the
previous window's, re-stated (see the sparse-window hold below) — the one thing
the six-gauge set could not tell you about a single container.

The resource attributes are built by the same code that builds a cadvisor
row's, so the two join on `job`/`instance`. The standard deviation is the
population one over the window, computed with Welford's algorithm.

Requirements and refusals:

* **The host's `/sys/fs/cgroup` must be mounted read-only.** A container sees
  only its own cgroup otherwise. The chart mounts it behind
  `agent.cgroupStats.enabled`, at `/host/sys/fs/cgroup` with
  `-cgroup-stats-root` pointing there; `deploy/agent.yaml` carries the flags,
  the mount and the volume commented out together. Mount it **beside** the
  container's own `/sys/fs/cgroup`, never over it: that path is where the agent
  reads its own memory limit for the Go soft memory limit (see
  [Runtime memory](CONFIGURATION-RUNTIME.md#runtime-memory-and-cpu-gomemlimit-gomaxprocs)), and the
  node's hierarchy mounted there hides it. Without pod cgroups the agent WARNS
  loudly at startup (and periodically after) and publishes
  `kubescrape_cgroup_containers` at 0 — registered exactly when the sampler
  runs, so 0 means "on and finding nothing", never "off".
* **cgroup v2 only**, because v1's `cpuacct.usage` is nanoseconds and reading
  it as microseconds would silently report usage 1000x low. A v1 node
  **disables this pipeline alone** and logs an ERROR naming v1 and the flag —
  every other pipeline keeps running, because the cgroup version is a
  property of the node and not an operator mistake, and one flag must not
  take the log pipeline down across a mixed fleet — and that holds at an
  explicit `-cgroup-stats-root` too, whenever what is mounted there IS a
  cgroup v1 hierarchy (the operator pointed at the right place; the node's
  version is what differs). An explicit `-cgroup-stats-root` with no cgroup
  hierarchy behind it IS fatal: that one is an operator mistake, identical on
  every node, and `-check-config` cannot catch it because it reads no node. A v2 hierarchy must
  also list `memory` in its `cgroup.controllers` (the sampler reads
  `memory.current` and `memory.stat`, which exist only where that controller
  is enabled), so a systemd hybrid node's controller-less unified mount
  (`/sys/fs/cgroup/unified`) is refused the same way rather than started as a
  sampler that opens nothing.
* The layout below the mount point is **discovered**, so kind's
  `kubelet.slice` nesting, a stock systemd node's `kubepods.slice` and a
  cgroupfs-driver node's `kubepods` all work with `-cgroup-stats-root` unset.
* **Short-lived containers are missed, and the miss is not fully countable.**
  Discovery is the only way into the sampled set, so a container that starts
  and exits between two `-cgroup-stats-discover-interval` passes is never
  sampled — and its cgroup directory is created and removed inside the
  interval, so nothing is left to count it by. Measured capture at the 15s
  default, by container lifetime (6000 trials, following (L-2)/15): 0% at 2s,
  20% at 5s, 53% at 10s, 87% at 15s, 100% from 17s up.
  cadvisor's housekeeping has the same blind spot for the same reason. Lower
  the interval to catch init containers, CronJob pods and crashloops; the
  price is a directory walk plus one metadata lookup per still-unresolved
  cgroup per pass, which for the first three minutes of a pod's life includes
  its permanently unresolvable sandbox cgroup. The half that IS countable is
  `kubescrape_cgroup_windows_dropped_total{reason="too_short"}`: a container
  seen and then gone before it produced two samples of anything — a lower
  bound on what a shorter interval would recover.
* **A sparse window holds the last value, at most twice.** A CPU rate needs
  two readings and the working-set gauge needs two for a distribution, so a
  window that collected fewer re-emits that signal's previous distribution
  rather than a stddev over one sample or a gap — per signal, since CPU is
  structurally one reading behind memory. That hold is bounded to two
  consecutive windows (a window is a whole `-scrape-interval`, so two of them
  cover any real sampling hiccup several times over); past it the signal
  stops entirely, and a container's FIRST window emits nothing rather than
  inventing a value. Held windows are counted in
  `kubescrape_cgroup_held_windows_total`, which is how you tell a bridged gap
  from a live reading — the value itself carries no marker, deliberately,
  because a resource attribute would fork the derived job/instance and a
  data-point attribute would break the cadvisor join for exactly the windows
  that are held.
* **These gauges are built by the `cadvisor` resource-attribute pipeline**, not
  by one of their own. That is deliberate and load-bearing: the whole point of
  these series is to sit beside the cadvisor series for the same
  `container.id`, and a join works only while both resources carry a
  byte-identical attribute set — so they are built through the same
  `Resolver.FillContainerResource` the cadvisor batcher uses, and they read
  `resourceAttributes.pipelines.cadvisor` with it. The consequence to know
  before you edit that section: a template or an `instancePrefix` set there
  moves BOTH (as the global `enable`/`disable` lists do; a pipeline section
  [cannot set those](CONFIGURATION.md#resource-attributes)), and setting one for the cgroup gauges
  alone is not expressible — it would break the join it exists to serve.
* A container that VANISHES flushes its final window and is then retired, so
  an OOM-killed container's burst is exported rather than discarded — that
  case is the reason the feature exists. That final flush is never a held
  value: the last datapoint before a kill is the one an operator zooms into,
  so it is real or it is absent.
* A container the metadata service cannot resolve is **not exported at all**.
  A cgroup path carries a pod UID and a container ID but never a pod NAME, so
  there is nothing to derive `service.name` from, and a series with no
  Prometheus `job` cannot join the cadvisor series these gauges exist to
  annotate. This is also what keeps the pod sandbox out: a pause container's
  ID appears in no pod's `containerStatuses`, so it never resolves and never
  ships. Unresolved cgroups are retried on a cadence that depends on **why**
  the lookup failed, which is the difference between a sandbox and an outage:
  a **404** is a definitive answer — a pause container will never become a
  workload container — so after a short grace it drops to one retry every ten
  minutes, roughly one lookup per pod per ten minutes for the whole sandbox
  set; a lookup the metadata service **could not answer** (unreachable, 5xx,
  timeout) abandons nothing, so a transient outage never costs a node its
  real containers, and it puts an already-abandoned cgroup back on a
  one-minute clock so sampling resumes within a minute of the service
  returning. Both are counted in `kubescrape_cgroup_unresolved_total`, whose
  `outcome` label separates them.
* A container that is still **listed but answers no read** for three
  consecutive windows is **retired**: its descriptors are released, a
  throttled warning is logged and `kubescrape_cgroup_containers_retired_total`
  is incremented. It is then held on the ten-minute clock rather than
  re-adopted on the next 15-second discovery pass, so a lingering CRI-O
  supervisor scope or a stale listing cannot pin three descriptors and three
  failing reads per second indefinitely. Consequently
  `kubescrape_cgroup_containers` counts what is being **sampled**, not what is
  tracked — a container that goes unreadable leaves the gauge after one window
  and rejoins it if a read succeeds again.
* `-check-config` prints `cgroupStats=requested`, never `on`: the dry run
  acquires nothing and cannot know the node's cgroup version, so it reports
  what was asked for. The startup log is authoritative — `cgroup sampler
  started` or `cgroup stats are not available on this node`.

## Metrics config

The `metrics` section (for scraped series, distinct from `logMetrics`) has two
subsections.

**`pipelines`** — ordered keep/drop rules per pipeline (`all` is prepended
to every pipeline; then `targets`, `cadvisor`, `node`, `summary`). First matching rule
decides; no match keeps the series. Regexes are anchored; `labels` matchers
must all match (a missing label matches `""`). Filtering happens on the
scraped series names (`foo_bucket`, …) before histogram grouping. Native
histograms (the protobuf exposition, `-scrape-native-histograms`) have no
component series: a rule, a `metricRelabelings` `__name__` match and a
splitter rule's `metrics` all see the FAMILY name (`foo`) once per point, as
Prometheus' own relabeling does — so a `foo_bucket` rule does not reach a
native `foo`, and a rule matching `foo` keeps or drops the whole point.

```yaml
metrics:
  pipelines:
    all:
      - action: keep                # exceptions go before the drop they pierce
        metrics: 'envoy_requests_total'
      - action: drop
        metrics: '(envoy_|otelcol_|prometheus_|go_|process_).+'
    cadvisor:
      - action: keep
        metrics: 'container_network_.+'
        labels: {interface: eth0}
      - action: drop
        metrics: 'container_network_.+'
```

**`splitters`** — re-attribute targets whose series describe *other*
objects (kube-state-metrics style). Per matching target, rules are checked
in order per series (first `metrics` match wins); the `groupBy` labels move
into a per-object resource under the mapped attribute names, the remaining
labels stay on the data points, and unmatched series stay on the target's
own resource. With `enrich: true` the object resolves through the metadata
service (by `container.id` if mapped, else namespace+name, cross-checked
against a mapped `k8s.pod.uid`) and carries the full metadata set.
`datapointAttributes` (default `[k8s.node.name]`) lists resource attributes to
emit on the **data points** instead of the resource — the described object's
node is a property of the object, not the exporter's identity; set `[]` to keep
everything on the resource, or list more attributes to demote. `instancePrefix`
(default: the describing target's `service.name`) prefixes each split resource's
`service.instance.id` so the described object doesn't collide with its own
self-scraped `target_info`; set `""` to disable. `dropLabels` (anchored regex on
label names) omits matching labels from the data points (e.g. `label_.+` strips
the object's own Kubernetes labels off `kube_.+_labels` series once grouped).
`attributes` sets resource attributes **only where absent** — fallbacks for what
neither `groupBy` nor enrichment provided (e.g. `service.name: unknown`).
Several `groupBy` labels may map to the same attribute: labels apply in name
order and non-empty values overwrite, giving a deterministic coalesce (e.g.
`label_gp_service_name` beats `label_app_kubernetes_io_name` for
`service.name`).

```yaml
metrics:
  splitters:
    - match:                        # all set fields must match the target pod
        namespace: monitoring       # anchored regex
        podLabels:
          app.kubernetes.io/name: kube-state-metrics
      rules:
        - metrics: 'kube_.+_labels'     # ordered before kube_pod_.+ (first match wins)
          groupBy: {namespace: k8s.namespace.name}
          dropLabels: 'label_.+'        # the object's labels stay off the points
          attributes: {service.name: unknown}   # fallback, set only if absent
        - metrics: 'kube_pod_.+'
          groupBy:
            namespace: k8s.namespace.name
            pod: k8s.pod.name
            uid: k8s.pod.uid
            container: k8s.container.name
          enrich: true
          # instancePrefix: kube-state-metrics   # default: target's service.name
        - metrics: 'kube_.+'
          groupBy: {namespace: k8s.namespace.name}
```
