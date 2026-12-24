# Configuration reference

kubescrape consists of two binaries built from one image:

* **`kubescrape`** — the metadata service (Deployment). Watches the
  Kubernetes API and serves pod/container metadata and scrape targets over
  HTTP.
* **`kubescrape-agent`** — the per-node agent (DaemonSet). Tails container
  logs and scrapes Prometheus targets, exporting OTLP.

Everything is configured through flags plus one optional unified YAML file on
the agent ([`-config`](#unified-config-file)) — plus, optionally, a separate hot-reloaded
Starlark transforms file (`-transforms-file`). The
[Helm chart](../charts/kubescrape) exposes all of it as values; the raw
manifests live in [deploy/](../deploy).

This guide is the narrative reference; the exhaustive per-binary flag
inventory is [FLAGS.md](FLAGS.md), **generated** from the registered flag sets
— its defaults are authoritative because they cannot drift. Installing for the
first time? [FIRST-RUN.md](FIRST-RUN.md) is the runbook: what must exist
before you install, the smallest useful configuration, what to watch in the
first ten minutes, a symptom→cause table, and which counters are worth an
alert.

Two machine-readable schemas, both generated/enforced by tests:
[agent-config.schema.json](agent-config.schema.json) is a JSON Schema for the
`-config` YAML, generated from the very structs the file decodes into
(`additionalProperties: false` matches the strict decoder exactly) — point
your editor at it (`# yaml-language-server: $schema=…`) or validate in CI.
The RECURSIVE sections — `resourceAttributes.pipelines` and `tailSampling`'s
`and`/`composite` sub-policies — are expressed with `definitions`/`$ref` and
are as strict as the rest, rather than the open `{}` a self-referential struct
would otherwise render as. Every key also admits `null`, because the decoder
does: a section left with nothing under it (`logs:` with its children
commented out) loads fine and validates clean;
the chart carries a `values.schema.json`, so a typo'd Helm value fails
`helm install`/`template` instead of being silently ignored. Structural
only — `-check-config` remains the semantic validator (regexes, durations,
bounds, templates).

## Pages

| Page | Covers |
|---|---|
| This page | [Unified config file (`-config`)](#unified-config-file), [Agent: general](#agent-general), [Resource attributes](#resource-attributes), [Accepted security residuals](#accepted-security-residuals) |
| [Build, runtime and logging](CONFIGURATION-RUNTIME.md) | Go version floor, build variants, memory and CPU limits, log format and levels, startup and readiness output |
| [Metadata service and scrape discovery](CONFIGURATION-METADATA.md) | The `kubescrape` binary: flags, RBAC, counters, `prometheus.io/*` annotations, ServiceMonitors, PodMonitors and their ceilings |
| [Export, buffering, routing and transforms](CONFIGURATION-EXPORT.md) | OTLP destinations and credentials, the disk buffer, per-namespace routing, Starlark transforms and hooks |
| [OTLP ingest](CONFIGURATION-INGEST.md) | Logs and metrics pushed by applications: addressing the agent, admission bounds, sender identity |
| [Container and file logs](CONFIGURATION-LOGS.md) | Tailing, sources, keep/drop rules, the `kubescrape.io/logs` annotation, attributes, log metrics, scrubbing |
| [Journald, Kubernetes events and Azure diagnostics](CONFIGURATION-OPTIONAL.md) | The systemd journal reader and the two pipelines of the singleton Deployment |
| [The trace tier](CONFIGURATION-TRACES.md) | Span metrics, the service graph and its shards, head and tail sampling |
| [Scraped metrics](CONFIGURATION-METRICS.md) | Target scrapes, kubelet and `/stats/summary` scrapes, cgroup sampling, keep/drop rules and splitters |
| [Helm values](CONFIGURATION-HELM.md) | How chart values map to flags and objects, and a complete `values.yaml` |

## Unified config file

All of the agent's YAML configuration lives in one file, passed with `-config`.
Every section is optional and mirrors the shape of the standalone file it
replaces, so migrating means nesting the former file under its section key:

```yaml
resourceAttributes: {...}          # see Resource attributes
logs:          {sources: [...]}    # see Agent: log sources
logAttributes: {rules: [...]}      # see Agent: log attributes
logMetrics:    {metrics: [...]}    # see Agent: log metrics
logScrubbing:  {builtin: [...], rules: [...]}         # see Agent: log scrubbing
metrics:       {pipelines: {...}, splitters: [...]}   # see Metrics config
traceMetrics:  {dimensions: [...], buckets: [...]}    # see Agent: span metrics
traceSampling: {probability: 0.1, ...}                # see Agent: trace sampling
tailSampling:  {policies: [...], decisionWait: 5s}    # see Agent: tail sampling
serviceGraph:  {wait: 10s, dimensions: [...]}         # see Agent: service graph
serviceGraphShards: {endpoints: [...], self: ...}     # see Agent: service graph
routing:       {routes: [...]}                        # see Agent: routing
export:        {headers: {...}, logs: {...}, ...}     # see Per-signal destinations
```

The two `serviceGraph*` sections are read only by the trace tier
(`-service-graph`); every other section is ignored by a role that does not run
the pipeline it configures.

The [pages above](#pages) document each. (Starlark transforms deliberately
do **not** live here: they have their own file, `-transforms-file`, so they
can hot-reload without touching the rest of the config — see
[Agent: transforms](CONFIGURATION-EXPORT.md#agent-transforms-starlark).)

## Agent: general

| Flag | Default | Description |
|---|---|---|
| `-node-name` | `$NODE_NAME` | the node this agent runs on (set via the downward API) |
| `-listen` | `:8081` | serves `/debug` (homepage linking the debug surfaces), `/healthz`, `/readyz`, `/debug/tailer` (per-file positions/lag, malformed pod annotations), `/debug/targets` (per-target last outcomes, failures first), `/debug/transforms` (active transform program hash), `/debug/otlp` (live stream of exported OTLP as JSON lines; `signal`/`attr`/`sample` query params — `attr` is capped at 16 ANDed globs per stream and 512 bytes per glob, since every filter is walked against every resource of every export on the exporting goroutine and a glob's cost is linear in its length — UI at `/debug/otlp/ui`); empty disables. NOT `/metrics` — the Prometheus endpoint lives on its own `-metrics-listen` port |
| `-debug-token-file` | — | file with a shared bearer token gating the **data-bearing** debug surfaces on `-listen`: `/debug/otlp`, `/debug/otlp/ui` and `/debug/tailer`. Those three stream (or enumerate) everything this process exports — on the DaemonSet that is every container log line on the node, from every namespace scheduled there, selectable by resource-attribute glob — and the port is reachable from every pod in the cluster, so they are **not** open. **Without this flag they are served only to a LOCAL connection**: `kubectl port-forward` (the kubelet dials `127.0.0.1` inside the pod, so port-forward *is* the loopback address, and reaching it already requires `pods/portforward` on the namespace), a container in the agent's own pod, or — on an agent deliberately put on `hostNetwork` — the node itself. Set the flag to read them from anywhere else with `Authorization: Bearer <token>`; it is re-read periodically with the previous value accepted for a grace window, exactly like `-scrape-auth-token-file`, so rotating the Secret needs no restart. A local connection must **also** carry a loopback `Host` header (`localhost`, `127.0.0.1`, `::1`, or none at all): every client that dialled the port directly sends one, and a page in a browser whose DNS name has been rebound to `127.0.0.1` — the classic attack on a local debug UI, which reaches an operator's own `kubectl port-forward` and, being same-origin, can read the answer — keeps sending its own name. A refusal names the flag and counts `kubescrape_debug_refused_total{reason}` (`no_token`, `unauthenticated`, `forwarded`, `host`). `/healthz`, `/readyz`, `/debug`, `/debug/targets` and `/debug/transforms` are never gated: probes must answer, and target/transform state is what the metadata service's `/v1` routes already serve unauthenticated. Residual: the `/debug/otlp/ui` page cannot present a token from its own `fetch`, so with a token configured the UI is reachable through port-forward or a header-adding proxy — a token is deliberately NOT accepted in a query parameter, which would write a credential into every access log |
| `-self-metrics-interval` | `1m` | export the agent's own metrics over OTLP at this interval (0 disables); both binaries have this flag |
| `-metadata-endpoint` | `http://kubescrape.monitoring` | base URL of the metadata service; must serve directly (HTTP redirects are refused to keep credentials and caller attribution on this endpoint) |
| `-metadata-wait` | `5s` | server-side wait for not-yet-known containers (covers the gap between container start and the kubelet posting its status) |
| `-node-metadata-refresh` | `1m` | refresh interval for the node's labels/annotations used in attribute templates (0 disables) |
| `-self-attributes` | `true` | add THIS pod's Kubernetes resource attributes (namespace, pod, uid, pod IP, owners, labels, plus the `resourceAttributes` section's `self` pipeline) to the metrics the agent generates about itself — its self-metrics, span metrics and service-graph edge metrics. Resolved from the metadata service's `GET /v1/self`, which attributes the request by its connection's source address, falling back to a lookup by name (`$POD_NAME` or the hostname, in `$POD_NAMESPACE` or the ServiceAccount projection's namespace) when that cannot work — hostNetwork agents share the node IP, a NAT hop replaces the source address, and a dual-stack pod may connect from the family `status.podIP` does not carry. Fill-if-absent: `service.name` stays `kubescrape-agent` and `service.instance.id` stays the node, but `service.namespace` becomes the pod's namespace — so the agent's own job reads `<namespace>/kubescrape-agent`. A caller the service cannot attribute to a live pod (hostNetwork, an address-rewriting hop, no Kubernetes) simply gets no extra attributes; nothing waits on the lookup, and `kubescrape_self_metadata_resolved` reports whether it succeeded |
| `-self-attributes-refresh` | `1m` | how often `-self-attributes` re-reads this pod's own metadata, so a pod or namespace **relabelled after startup** reaches the metrics that stamp it. The poll is nearly free: `/v1/self` answers with `private, max-age=<-metadata-cache-ttl>` + `ETag`, so a fresh entry is served from the client's own cache and a stale one revalidates with `If-None-Match` — a 304 whenever nothing changed. (`private` is what makes caching a caller-dependent response safe: one client belongs to one process, which is the pod the answer describes; shared caches are told not to store it.) Retries before the first success start at 5s and back off to this. `0` disables the lookup entirely (and with it the `kubescrape_self_metadata_resolved` gauge, which is published exactly when the lookup runs — so a `0` reading always means unresolved, never "switched off"); the `resourceAttributes` section's `self` pipeline still applies, with no pod, so its static attributes (a cluster name) and node templates stay on the agent's own metrics. The agent's own metrics bypass the namespace router regardless of this setting: they keep the durable default chain rather than following a route glob that happens to cover the agent's namespace |
| `-check-config` | `false` | compile every config section plus the flags, print a summary and exit — nothing acquired (CI / pre-rollout). Flag **values** are checked too: one you passed that the process cannot honour — a non-positive `-scrape-timeout`, a `-logs-rate-burst` below one whole token — is an error naming the flag, the value and a usable one, rather than a value quietly replaced by a working default on a fleet you are already rolling out to. Only what you passed: an untouched flag is always its default |
| `-test-config` | — | run the YAML test cases in this file through the compiled log pipeline (scrub → logAttributes → enrich → logMetrics → `logs.rules` → transforms) and exit non-zero on failure; like `-check-config`, nothing is acquired. See the README's "Config unit tests" for the file shape |
| `-log-level` | `info` | as for the service (logfmt output, always) |

Pipeline toggles (`-logs`, `-metrics`, `-cadvisor` and `-node-metrics` default
`true`; every other one is opt-in and defaults `false`):

| Flag | Enables |
|---|---|
| `-logs` | container log tailing |
| `-metrics` | annotation-discovered pod/service targets |
| `-cadvisor` | `<kubelet-endpoint>/metrics/cadvisor` (needs `-kubelet-endpoint`) |
| `-node-metrics` | `<kubelet-endpoint>/metrics` (needs `-kubelet-endpoint`) |
| `-kubelet-summary` | `<kubelet-endpoint>/stats/summary` — ephemeral storage, volumes, inodes (default `false`; needs `-kubelet-endpoint` and `get` on `nodes/stats`, [details](CONFIGURATION-METRICS.md#agent-kubelet-scrapes)) |
| `-cgroup-stats` | per-container CPU and memory distributions sampled straight from the cgroups (default `false`; needs the host's `/sys/fs/cgroup` mounted and cgroup v2, [details](CONFIGURATION-METRICS.md#agent-high-frequency-cgroup-sampling)) |
| `-journald` | systemd journal tailing (default `false`, [details](CONFIGURATION-OPTIONAL.md#agent-journald); needs the `journald` [build tag](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines), which the default build sets) |
| `-ingest` | OTLP logs and metrics pushed by applications, enriched and forwarded (default `false`, [details](CONFIGURATION-INGEST.md#agent-otlp-ingest)) |
| `-events` | Kubernetes events as OTLP logs (default `false`; **cluster-singleton** — its own Deployment, not the DaemonSet, [details](CONFIGURATION-OPTIONAL.md#agent-kubernetes-events); needs the `events` [build tag](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines), which the default build sets) |
| `-azure-diagnostics` | Azure diagnostic-settings logs + metrics from Event Hubs (default `false`; **cluster-scoped** — same singleton Deployment as `-events`, [details](CONFIGURATION-OPTIONAL.md#agent-azure-diagnostics); needs the `azure` [build tag](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines), which the default build sets) |
| `-service-graph` | the trace tier: receives application traces and derives service-graph edges from them (default `false`; its own StatefulSet, not the DaemonSet, and requires `-service-graph-token-file`, [details](CONFIGURATION-TRACES.md#agent-service-graph)) |

## Resource attributes

The `resourceAttributes` section controls how resource attributes are built for
**all** exported data (logs and metrics). The built-in mapping also derives
`service.namespace` (= the k8s namespace) and `service.instance.id` (fallback
chain: `container.id`, pod-uid[/container], namespace/pod[/container], node) so
Prometheus/Mimir gets a unique `job` (`service.namespace/service.name`) and
`instance` — both omitted when a template sets them.

An `instancePrefix` (per pipeline, or per splitter rule) prepends `prefix-` to
`service.instance.id`. This keeps an exporter that *describes other objects*
(cadvisor, a kube-state-metrics splitter) from colliding with the described
pod's own self-scraped `target_info` — they share `service.name`/namespace, so
without a distinct instance they clash on `(job, instance)` with different
resource attributes. It defaults to `cadvisor` for the cadvisor pipeline, to
`summary` for the `-kubelet-summary` one (`defaultInstancePrefix` in
`internal/agent/attrs/builder.go` holds exactly that pair; the summary entry
prevents the same clash one level up, its node resource carrying `service.name`
`kubelet` and the node's name exactly as the `-node-metrics` scrape's does — so
the summary node resource is `service.instance.id: summary-<node>` out of the
box, as documented under `-kubelet-summary`), and to the describing target's
`service.name` for splitter rules; set `""` to disable. Precedence: explicit
pipeline section > built-in default > top-level base — so a top-level
`instancePrefix: ""` does NOT strip the built-in `summary-`; only
`pipelines.summary.instancePrefix: ""` does. The two knobs, in one place (they
are config keys only — the former `-resource-attrs-static`/`-enable`/`-disable`
flags are gone, and the sole home for each is below):

* `resourceAttributes.static` — fixed attributes on every resource.
* `resourceAttributes.enable` / `.disable` — anchored regex lists selecting which attribute keys are exported (global; a pipeline section setting them is rejected).

The config section:

```yaml
resourceAttributes:
  # Include the built-in mapping: k8s.namespace.name, k8s.pod.name,
  # k8s.pod.uid, k8s.node.name, k8s.pod.ip, owners (k8s.deployment.name, ...),
  # pod labels (k8s.pod.label.*), namespace labels, container.id,
  # container.image.name, service.name (workload owner). Default true.
  defaults: true

  # Fixed attributes on every resource. This is the only home for them: the
  # former -resource-attrs-static flag is gone, and the chart's convenience
  # value agent.staticAttrs merges INTO this map (an explicit entry here wins).
  static:
    k8s.cluster.name: prod-eu

  # Go templates evaluated per resource against {Node, Pod, Container,
  # Service}. Empty or failing templates (e.g. .Container on a pod-level
  # resource) omit the attribute. A template that FAILS (as opposed to
  # rendering empty) says so once per template at -log-level=debug, naming
  # the attribute key and the error; value-independent mistakes are still
  # refused at startup, so what reaches that line is a template that does
  # not fit the context it was given. enable/disable likewise report each
  # key they remove, once per key, at debug.
  attributes:
    team: '{{ index .Pod.Labels "team" }}'
    container.image: '{{ with .Container }}{{ .Image }}{{ end }}'
    k8s.node.zone: '{{ with .Node }}{{ index .Labels "topology.kubernetes.io/zone" }}{{ end }}'
    service.name: >-
      {{ with .Pod }}{{ coalesce (index .Labels "gp/service-name")
      (index .Labels "app.kubernetes.io/name") .Name }}{{ end }}
    infra: '{{ with .Pod }}{{ if regexMatch "-system$" .Namespace }}yes{{ end }}{{ end }}'

  # Per-pipeline overrides (logs | targets | cadvisor | node | summary |
  # journal | ingest | self — pipelineNames in internal/agent/attrs/builder.go
  # is the authoritative list, and -check-config prints it on a typo);
  # maps merge with the pipeline entry winning. `summary` governs the
  # /stats/summary NODE resource only: its pod/container/volume resources are
  # the CADVISOR pipeline's, because a summary series is worth something only
  # while it joins the cadvisor series for the same object, and two resources
  # join only while they are byte-identical. `ingest` also governs the
  # -events and -azure-diagnostics resources (there is no pipeline of their
  # own), so a `logs` override — of service.name, say — reaches a pod's
  # logs but NOT the Kubernetes events about that pod.
  pipelines:
    node:
      attributes:
        service.name: kubelet
    cadvisor:
      instancePrefix: cadvisor   # default; "" disables the collision prefix
```

Template context and functions:

| | |
|---|---|
| `.Pod` | full pod model: `.Name`, `.Namespace`, `.UID`, `.Labels`, `.Annotations`, `.Owners`, `.Containers`, … |
| `.Container` | the specific container: `.Name`, `.ID`, `.Image`, `.ImageID`, … (nil on pod/node-level resources) |
| `.Service` | the discovering Service on service-source targets |
| `.Node` | the agent node's `.Name`, `.Labels`, `.Annotations` (refreshed per `-node-metadata-refresh`) |
| `env` | `{{ env "CLUSTER" }}` |
| `coalesce` | first non-empty argument |
| `default` | `{{ default "unknown" $x }}` |
| `regexMatch` | `{{ if regexMatch "-system$" .Pod.Namespace }}…{{ end }}` |
| `regexReplace` | `{{ regexReplace ":.*$" "" .Container.Image }}` |

A `regexMatch`/`regexReplace` pattern whose compiled program would exceed
8192 instructions is refused rather than compiled. A repeat multiplies —
`x{999}` alone is ~1000 — and a class such as `\pL` counts for its Unicode
table, so a few kilobytes of pattern can be a program of tens of megabytes. A
pattern that is slow to parse is refused too: many `\p` classes, or several
class ranges tens of thousands of characters wide under `(?i)`. A LITERAL
pattern refused this way fails startup (and `-check-config`); a pattern built from pod data (an annotation, a label)
omits the attribute from that resource, like any other failed render.

Order of application: defaults → static → templates → enable/disable filter.

On the `self` pipeline — the metrics the agent generates about ITSELF
(self-metrics, span metrics, service-graph edge metrics), see
`-self-attributes` — `.Pod` is the pod the
AGENT runs in and `.Container` is nil: which of the pod's containers this
process is cannot be known, and guessing would mislabel every self-metric.
What that pipeline produces is applied fill-if-absent, so it extends the
agent's own identity rather than replacing it.

## Accepted security residuals

These things were argued about and **left in place**. They are written here, in the document
an operator reads, rather than only in the comment at the code that leaves
them — a residual nobody can find is indistinguishable from one nobody thought
about. Each says what it is, why the obvious closure was rejected, and what
lever you actually have.

**1. A stolen `container.id` still crosses a tenancy boundary, and no counter
moves when it does.** The application-facing OTLP ingest listeners (the
DaemonSet's `-ingest` ports and the trace tier's application ports) strip the
Kubernetes identity keys a sender declares *about itself* at first receipt, so
a pod cannot simply push `k8s.namespace.name: payments` and have
[routing](CONFIGURATION-EXPORT.md#agent-routing) — which keys tenancy on exactly that attribute —
deliver its records to the payments endpoint and `X-Scope-OrgID`. What the
strip cannot remove are the **lookup keys** (`-ingest-container-id-keys`,
`-ingest-pod-uid-keys`), because stripping what the attribution is *made of*
turns the receiver into one that resolves nothing. So the crossing survives one
hop over: the metadata service's `/v1/pods/{namespace}/{name}` is
unauthenticated by design and returns each container's id and the pod UID, and
the store's container index is cluster-wide rather than node-scoped, so a pod
that can reach both services reads a victim's `container.id`, pushes it while
declaring no namespace of its own, and the enricher **derives** the victim's
namespace — correctly, from a stolen input. Nothing is forged on the wire, so
`kubescrape_ingest_identity_stripped_total` does not move either.

It is documented rather than closed because the obvious closure fails on both
axes. Refusing to enrich an object resolved on another *node* would cost
legitimate attribution — the datapoint/split path exists precisely so a sender
can describe objects across the cluster, the trace tier receives from every node
by design, and a DaemonSet receiver behind a Service round-robins away from the
sender's own node — and it would not even close the hole, a co-located victim
being the common case on a cluster that spreads namespaces across nodes.
Narrowing the victim set while silently un-attributing honest senders is the
worse bargain. **What actually closes it** is a credential on one of the two
doors — the ingest listener, or the metadata routes that hand out the id — and
kubescrape has neither on offer: the application-facing receivers are
unauthenticated by design (every instrumented pod is a sender), and of the `/v1`
routes only `/v1/scrape-auth`, which serves Secret material, is
bearer-authenticated. **What you can do
now**: scope the receivers with a NetworkPolicy (`agent.ingest.allowFrom`,
`serviceGraph.ingest.allowFrom` — both empty by default, which means *any pod
may push*), and treat `routing`'s per-tenant endpoints as a convenience rather
than an isolation boundary. If tenants must not be able to write into each
other's streams, the split has to happen at a collector that authenticates its
senders.

**2. grpc-go's own warnings are peer-driven, which is why they are at `debug`.**
Routing grpc-go's logger into the process logger (which is what makes every line
logfmt) has to choose a level for grpc's `Warning` class, and part of that class
is transport-level and therefore driven by the *peer*: `Failed to decode
metadata header (%q, %q)` renders a header's **name and value verbatim** for any
header any client sends, before any application code runs, and
`Encountered http2.StreamError` is likewise one line per broken stream. Against
an unauthenticated ingest listener at a printed level, the sender would choose
both the *rate* (one line per attempt, with no honest throttle available — grpc
hands over an already-rendered string, so a `logdedupe` key would be the peer's
bytes and one shared gate would let header warnings suppress the collector line)
and the *size* of records in your log — grpc-go's default header list size is 16
MiB, which every kubescrape gRPC receiver now lowers to 64 KiB as a *receive*
bound, far above any real OTLP header set and far below a log flood — and a
`-bin` header that fails to decode is printed whatever it holds. So
the class maps to `debug`, which costs nothing relative to grpc's own default —
that logger sends only its `Error` class to stderr and discards `Warning`
entirely unless `GRPC_GO_LOG_SEVERITY_LEVEL` says otherwise — and every
grpc-rendered message is clipped into the record at every level, so the stream
stays a stream. **What this leaves**: the connection-failure line
(`addrConn.createTransport failed to connect to …`) is one `-log-level=debug`
away rather than on by default, and at that level a peer can still drive volume
(clipped, and only while an operator has deliberately turned it on). The
NetworkPolicies above (`agent.ingest.allowFrom`, `serviceGraph.ingest.allowFrom`
— both empty by default, which means *any pod may push*) are what remove the
peers entirely.

**3. The chart's `values.schema.json` cannot express a CONDITIONAL requirement,
and has no generator behind it.** Unlike
[agent-config.schema.json](agent-config.schema.json), which is generated from
the structs the file decodes into, the chart's schema is hand-maintained. What
it does catch is real — `additionalProperties: false` turns a typo'd value into
a refused render, and a key added to `values.yaml` but not to the schema fails
the chart's own default render, which `internal/chartcheck` runs. What has no
generator behind it is the schema's *content*: the types, the enums and — the
part that matters here — anything CONDITIONAL. Two consequences, both real:

* *Conditional requirements live in the templates instead.*
  `serviceGraph.enabled: true` requires `serviceGraph.tokenSecret.name` — the
  binary refuses to start without `-service-graph-token-file`, so a chart that
  rendered anyway shipped a StatefulSet that CrashLoopBackOff'd on every shard
  with the reason visible only in a pod log. That one is now a template
  `fail()`, which also protects subchart use, where a parent's schema does not
  apply. It is *not* in the schema, because that is not a shape the schema
  expresses today.
* *An unguarded one is still there.* `seccompProfile.type: Localhost` is
  accepted by the schema's enum and rendered verbatim, but Kubernetes requires
  `localhostProfile` alongside it — so that combination renders a pod the API
  server rejects. Set both, or leave the default `RuntimeDefault`.

The rule for anyone editing the chart: **a new value must be added in two
places**, `values.yaml` and `values.schema.json`. Forgetting the second is at
least loud — every render becomes `additional properties … not allowed`, and
`internal/chartcheck` fails — but a value whose declared TYPE is wrong or merely
loose is caught by nothing until a cluster rejects the object.

**4. The container base images float.** Both `Dockerfile` and
`Dockerfile.static` build `FROM golang:<version>-bookworm`, and the runtime is
`gcr.io/distroless/base-debian12` (`static-debian12` for the static image) —
tags, not digests. The **Go** half of the supply chain is nailed down anyway by
`go.mod`'s `go` line (see [Toolchain and build floor](CONFIGURATION-RUNTIME.md#toolchain-and-build-floor)):
an older toolchain either upgrades itself or refuses to build. The half that
floats is everything else, and it is not only the runtime base: the default
(journald) image COPIES `libsystemd` plus its six transitive `.so` files out of
the **build** stage, so a cached or mirrored `golang:` layer puts
that library into a shipped image whose Go binary is current, while glibc and
the CA bundle come from the equally floating distroless base. Two builds of the
same commit are therefore not guaranteed to produce the same image. Pin the bases by digest in your own build
if reproducibility or base-layer CVE tracking matters to you; `make image` is
deliberately a developer convenience, not a release pipeline.

**5. The DEPLOYED image floats too, and `deploy/*.yaml` pins `IfNotPresent`
over it.** Residual 4 is about what goes *into* an image; this one is about
which image a cluster runs. Every hand-written manifest under `deploy/` says
`image: ghcr.io/johanlindvall/kubescrape:latest` with
`imagePullPolicy: IfNotPresent`, and the chart's `appVersion` is `latest`. A
floating tag makes an upgrade **unobservable**: re-pushing `:latest` leaves the
rendered Deployment/DaemonSet specs byte-identical (the image string does not
change, and the only rollout-forcing annotation hashes the *config*), so
`helm upgrade` or `kubectl apply` rolls nothing at all; and under `IfNotPresent`
a manual `kubectl rollout restart` then starts pods that reuse the `latest`
layer every node already cached. The operator sees a successful upgrade with the
old binary running, and the `version=` field on the startup log line is the only
place the truth is stated.

The CHART now closes half of it: `image.pullPolicy` defaults to empty and the
render follows Kubernetes' own rule — `Always` while the resolved tag is
`latest`, `IfNotPresent` once you pin one — so a floating tag at least pulls.
`deploy/*.yaml` deliberately keeps `IfNotPresent`, one policy across all four,
because applied to a kind cluster after `make image` + `kind load` they run a
working-tree image that exists in no registry (`hack/e2e.sh` does this for
`deploy/kubernetes.yaml` and `deploy/agent.yaml`), and `Always` there would
either fail the pull or fetch a *published* `:latest` over the build under
test. **What you should do**: set `image.tag` to
a released version, or `image.digest` to a `sha256:` digest (chart — it renders
`repository@sha256:...`, and the pull policy then defaults to `IfNotPresent`),
or edit the four `image:` lines (deploy). At that point the pull policy question
disappears with it.

**6. A pod's OWN labels are unbounded, and enough fat-labelled pods on one node
blind that node's target discovery.** The metadata service bounds everything
else a pod document carries — annotations per value and per object, the owner
count, each owner's labels (16 KiB, `kubescrape.io/labels-omitted` naming the
rest, counted in `kubescrape_metadata_labels_omitted_total`) — but not the
pod's own labels, nor its namespace's, because Service and PodMonitor
selectors match on them: no filter can know which label is load-bearing, and
refusing one would silently change *what is scraped* to bound a response. The
API server bounds each value at 63 bytes but the count only by the object's
~1.5 MiB ceiling, and the node-targets response carries one pod document per
pod on its first target unconditionally. So a tenant able to create pods can
put ~1.4 MiB of labels on each, and a few dozen of them scheduled onto one node
push that node's response past the agent's 64 MiB read cap: the decode fails and
the agent on that node schedules **no** annotation or monitor target for any
pod there until the pods go away (`kubescrape_metadata_requests_total{outcome="error"}`
on that node's agent shows it). **What you can do**: cap label size at admission (a
ValidatingAdmissionPolicy on `pods` measuring `object.metadata.labels`), and
use a ResourceQuota on pods per namespace so one tenant cannot fill a node.

**7. The OTLP/HTTP receivers bound a connection's header, not the number of
connections.** Every OTLP/HTTP push listener (the DaemonSet's `-ingest` HTTP
port, the trace tier's application HTTP port and its internal shard port) caps a
request's line plus headers at 64 KiB, the gRPC arm's bound. That caps what one
connection costs, but it is not a total: a handler reading its body keeps the
parsed header — roughly three times its wire size — for up to the 60-second body
read timeout, the ingest byte budget charges only BODY bytes, and the listener
does not cap its connection count. So a peer that opens many connections, each
with a full header block and a trickled body, still grows the agent's heap in
proportion to the connections it holds (about 200 KiB each). Charging the parsed
head to the byte budget was rejected because its retained cost cannot be priced
from the request (net/http pre-sizes the header map and drops some headers
after parsing), and a connection cap was rejected because it would shed honest
senders sharing a node with a noisy one, with no retryable status to tell them
so. **What you can do**: the same NetworkPolicies as residual 1
(`agent.ingest.allowFrom`, `serviceGraph.ingest.allowFrom`), plus the pod's
memory limit, which turns the worst case into a restart rather than a node
problem.

**8. Log scrubbing misses some shapes of secret, and never looks at OTLP
attributes.** Three gaps are accepted, all described under
[Agent: log scrubbing](CONFIGURATION-LOGS.md#agent-log-scrubbing):

* *Text lines* in the partial-redaction table there, such as
  `{"secret":{"data":"hunter2"}}` or `password=correct horse`. The line can say
  `[REDACTED]` and still carry the secret. Finding where such a value ends needs
  a scanner, and guessing would redact into the next field.
* *A nested map under a secret key* in a structured OTLP body. The map is judged
  by its own keys, so `secret: {value: hunter2}` is forwarded unchanged.
* *OTLP attributes* on resources, scopes and log records. Scrubbing covers
  bodies only.

`kubescrape_log_scrubbed_total` cannot show any of them. **What you can do**:
quote values, avoid nesting objects under secret keys, add `logScrubbing` rules
for the text and body shapes your applications write, and drop or rewrite
sensitive attributes with a [transform](CONFIGURATION-EXPORT.md#agent-transforms-starlark) or in the
sender.

**9. A trace-tier shard can still exceed a 512 MiB memory limit.** The internal hop's
receiver holds at most 96 MiB of decoded pushes
([The internal hop cannot shed](CONFIGURATION-TRACES.md#the-internal-hop-cannot-shed)),
but three things are left:

* *The application ports have their own budgets*, 64 MiB of raw bodies and 128 MiB of
  decoded structure. Full, they alone were measured at a peak of 427 MiB, so both
  listeners full, or tail sampling's buffer on top, can exceed the limit. Lowering
  those budgets was rejected because it refuses ordinary pushes, and one shared budget
  because two full shards could then refuse each other forever.
* *A forwarded push larger than the whole hop budget is admitted when no other is
  held*, since refusing it retryably would refuse it forever. A sibling only forwards
  what its own application ports admitted, but a holder of the hop's token can send
  8 MiB that decode to 550 MiB.
* *Uploads in progress* can take up to three copies of a message in each of the three
  receive slots: about 150 MiB, for a token holder or for siblings that all forward
  the largest push at once.

An upload loses its slot after 5 seconds, so siblings that stall only delay the others.
A holder of the hop's token can still keep the slots taken by opening uploads faster
than they expire; pushes that find no slot within 10 seconds are then refused.

**What you can do**: raise `serviceGraph.resources.limits.memory`, add shards, lower
`-ingest-max-in-flight` on the tier, scope the application ports with
`serviceGraph.ingest.allowFrom`, and keep the hop's token secret.
`kubescrape_service_graph_over_budget_total` and `kubescrape_ingest_rejected_total`
show which budget is full, and `kubescrape_service_graph_receive_expired_total` that
uploads stall.

**A smaller one is documented at its flag rather than here**: what
[`-debug-token-file`](#agent-general) means for the `/debug/otlp/ui` page.

## Moved sections

Each heading below kept its anchor for older links; the text is on the linked page.

## Toolchain and build floor
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#toolchain-and-build-floor).

## Build variants (optional pipelines)
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#build-variants-optional-pipelines).

## Runtime memory and CPU (GOMEMLIMIT, GOMAXPROCS)
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#runtime-memory-and-cpu-gomemlimit-gomaxprocs).

## Logging
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#logging).

### Levels
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#levels).

### Reading the output
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#reading-the-output).

### The key vocabulary
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#the-key-vocabulary).

### What is deliberately NOT logged
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#what-is-deliberately-not-logged).

### What a healthy start looks like
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#what-a-healthy-start-looks-like).

### When a rollout will not advance
Moved to [build, runtime and logging](CONFIGURATION-RUNTIME.md#when-a-rollout-will-not-advance).

## Metadata service
Moved to [metadata service and scrape discovery](CONFIGURATION-METADATA.md#metadata-service).

## Scrape annotations
Moved to [metadata service and scrape discovery](CONFIGURATION-METADATA.md#scrape-annotations).

## Agent: OTLP export
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#agent-otlp-export).

### Per-signal destinations (`export` section)
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#per-signal-destinations-export-section).

### Disk buffer
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#disk-buffer).

## Agent: routing
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#agent-routing).

## Agent: transforms (Starlark)
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#agent-transforms-starlark).

### Builtins
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#builtins).

### Extended fields and verbs
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#extended-fields-and-verbs).

### Hooks
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#hooks).

### Deliberate refusals
Moved to [export, buffering, routing and transforms](CONFIGURATION-EXPORT.md#deliberate-refusals).

## Agent: OTLP ingest
Moved to [OTLP ingest](CONFIGURATION-INGEST.md#agent-otlp-ingest).

### How an application addresses the local agent
Moved to [OTLP ingest](CONFIGURATION-INGEST.md#how-an-application-addresses-the-local-agent).

## Agent: log collection
Moved to [container and file logs](CONFIGURATION-LOGS.md#agent-log-collection).

## Agent: log sources
Moved to [container and file logs](CONFIGURATION-LOGS.md#agent-log-sources).

### Log rules (drop / keep / sample)
Moved to [container and file logs](CONFIGURATION-LOGS.md#log-rules-drop--keep--sample).

### Per-workload log config (pod annotation)
Moved to [container and file logs](CONFIGURATION-LOGS.md#per-workload-log-config-pod-annotation).

## Agent: log attributes
Moved to [container and file logs](CONFIGURATION-LOGS.md#agent-log-attributes).

## Agent: log metrics
Moved to [container and file logs](CONFIGURATION-LOGS.md#agent-log-metrics).

## Agent: log scrubbing
Moved to [container and file logs](CONFIGURATION-LOGS.md#agent-log-scrubbing).

## Agent: journald
Moved to [journald, Kubernetes events and Azure diagnostics](CONFIGURATION-OPTIONAL.md#agent-journald).

## Agent: Kubernetes events
Moved to [journald, Kubernetes events and Azure diagnostics](CONFIGURATION-OPTIONAL.md#agent-kubernetes-events).

## Agent: Azure diagnostics
Moved to [journald, Kubernetes events and Azure diagnostics](CONFIGURATION-OPTIONAL.md#agent-azure-diagnostics).

## Agent: span metrics
Moved to [the trace tier](CONFIGURATION-TRACES.md#agent-span-metrics).

## Agent: service graph
Moved to [the trace tier](CONFIGURATION-TRACES.md#agent-service-graph).

### Two listeners, and why
Moved to [the trace tier](CONFIGURATION-TRACES.md#two-listeners-and-why).

### Enrichment happens at first receipt
Moved to [the trace tier](CONFIGURATION-TRACES.md#enrichment-happens-at-first-receipt).

### The internal hop cannot shed
Moved to [the trace tier](CONFIGURATION-TRACES.md#the-internal-hop-cannot-shed).

### The emitted series
Moved to [the trace tier](CONFIGURATION-TRACES.md#the-emitted-series).

## Agent: trace sampling
Moved to [the trace tier](CONFIGURATION-TRACES.md#agent-trace-sampling).

## Agent: tail sampling
Moved to [the trace tier](CONFIGURATION-TRACES.md#agent-tail-sampling).

### Policies
Moved to [the trace tier](CONFIGURATION-TRACES.md#policies).

### What it costs, and what a restart costs
Moved to [the trace tier](CONFIGURATION-TRACES.md#what-it-costs-and-what-a-restart-costs).

### Decided traces are durable with `-buffer-dir`
Moved to [the trace tier](CONFIGURATION-TRACES.md#decided-traces-are-durable-with--buffer-dir).

### Memory
Moved to [the trace tier](CONFIGURATION-TRACES.md#memory).

### Late spans
Moved to [the trace tier](CONFIGURATION-TRACES.md#late-spans).

### Composition
Moved to [the trace tier](CONFIGURATION-TRACES.md#composition).

## Agent: metrics scraping
Moved to [scraped metrics](CONFIGURATION-METRICS.md#agent-metrics-scraping).

## Agent: kubelet scrapes
Moved to [scraped metrics](CONFIGURATION-METRICS.md#agent-kubelet-scrapes).

### `/stats/summary` — ephemeral storage and volumes
Moved to [scraped metrics](CONFIGURATION-METRICS.md#statssummary--ephemeral-storage-and-volumes).

## Agent: high-frequency cgroup sampling
Moved to [scraped metrics](CONFIGURATION-METRICS.md#agent-high-frequency-cgroup-sampling).

## Metrics config
Moved to [scraped metrics](CONFIGURATION-METRICS.md#metrics-config).

## Helm values
Moved to [Helm values](CONFIGURATION-HELM.md#helm-values).

## Complete example
Moved to [Helm values](CONFIGURATION-HELM.md#complete-example).
