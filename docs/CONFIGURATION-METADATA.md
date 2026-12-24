# Configuration: metadata service and scrape discovery

[Configuration index](CONFIGURATION.md) · [Metadata service invariants](AGENTS-INVARIANTS.md#metadata-service)

- [Metadata service](#metadata-service)
- [Scrape annotations](#scrape-annotations)

## Metadata service

```sh
kubescrape -listen :8080 -wait-timeout 5s -cache-ttl 5m -log-level debug
```

| Flag | Default | Description |
|---|---|---|
| `-listen` | `:8080` | HTTP listen address (the `/v1` API, `/healthz`, `/readyz`, and a `/debug` homepage with forms for the parameterised routes; `/` redirects there) |
| `-kubeconfig` | — | kubeconfig path; defaults to in-cluster config, then `$KUBECONFIG` / `~/.kube/config` |
| `-wait-timeout` | `5s` | default and maximum time a container lookup blocks waiting for metadata (`?wait=` can shorten per request, never lengthen) |
| `-cache-ttl` | `5m` | how long metadata of deleted pods and replaced container IDs stays resolvable (tombstones) |
| `-max-blocked-lookups` | `512` | how many container lookups may be blocked on `-wait-timeout` at once; past it `/v1/containers` answers 503 + `Retry-After` (counted `kubescrape_container_lookups_shed_total`) instead of parking another handler. **It is a memory bound wearing a count**: a parked lookup is an HTTP handler — two goroutines, their stacks, the connection buffers and the parsed request — held for the whole wait, on a route that is unauthenticated by design. Measured against a real listener: about 30 KiB for an agent's actual poll and 46 KiB for the worst shape the server's header bound admits, against a 64 KiB budget apiece — so the default spends 32 MiB, a quarter of the 128Mi the chart requests for this pod. (The budget is the arithmetic rather than the measurement: a parked lookup retains one ordinary poll plus, at most, one copy of the admitted head.) The same cap covers BOTH places a lookup parks — the per-ID waiters and the readiness wait during the initial informer sync. Legitimate demand is normally at most one blocked lookup per NODE, since the agent's tailer resolves on a single sweep goroutine and the cadvisor path never waits; the exception is an agent run with `-ingest-metadata-wait` (default 0, which blocks not at all), whose ingest handlers wait one lookup at a time per push and can add up to its own `-ingest-max-in-flight` (default 32). So a fleet larger than the default needs this raised — together with the pod's memory, by n x 64 KiB, since a cluster that big has outgrown the request the default was derived against. **Upgrade note:** this default was 16384 and is now 512, a 32x reduction, and the same budget now also covers the readiness park. Nothing warns on upgrade, so a cluster that was relying on the old headroom will start seeing retryable 503s where it previously parked: watch `kubescrape_container_lookups_shed_total` after upgrading and set this flag explicitly if it moves. The old value permitted several times the pod's entire memory request in parked requests alone, i.e. it could cause the eviction the cap exists to prevent. Reachable from the chart via `extraArgs` |
| `-metadata-cache-ttl` | `10s` | `max-age` stamped on metadata responses (`Cache-Control` + `ETag`) so the agent's client caches lookups and revalidates with `If-None-Match`/304; 0 disables cache headers |
| `-resync` | `0` | informer resync period (0 = watch stream only) |
| `-apiserver-probe-interval` | `30s` | how often to check that the API server is still reachable **from this pod** (0 disables). This is the outage signal, and it exists because nothing else is one: readiness LATCHES once the initial sync completes (deliberately — an unready service is dropped from its Service endpoints, cutting every agent off a cache that is still serving useful data), and `kubescrape_informer_watch_errors_total` cannot be relied on to cover an unreachable server, because client-go treats a refused connection as retriable and retries the watch inside the reflector without ever returning an error to the handler the counter lives in — measured silent across four outage shapes up to five minutes. Each probe is one `limit=1` metadata list of namespaces (a resource the service already watches, so no extra RBAC) with no `resourceVersion`, so it fails when etcd does rather than being answered from the watch cache. It publishes `kubescrape_apiserver_reachable` (1/0) and `kubescrape_apiserver_probe_failures_total`, warns on the transition and re-warns on a throttle while the outage persists, and logs the recovery. **Alert on it sustained, not on a single failure**: the probe measures whether a NEW connection reaches the API server, which is neither proof that the informer caches are advancing (a blackholed established watch probes healthy) nor proof that they stopped (one failed probe may be a blip). Set to `0` to turn the steady-state list off entirely; reachable from the chart via `extraArgs` |
| `-servicemonitors` | `false` | serve targets for `monitoring.coreos.com/v1` ServiceMonitors selecting pod-backed Services — plus **PodMonitors** (endpoints name container ports) when the cluster serves that CRD. Which fields are honored, and how the rest are reported: [Scrape annotations](#scrape-annotations). Self-disables with a warning when the CRD is absent |
| `-monitor-namespaces` | — | comma-separated namespaces whose ServiceMonitors/PodMonitors are honoured (empty = all, the historical default). **This is the gate**: a monitor is an instruction to every agent to issue a GET, so without it anyone who can create a ServiceMonitor in their own namespace can point `selector: {}` + `namespaceSelector.any: true` at an arbitrary path cluster-wide. It applies at INDEXING time, so a refused monitor never widens the `-scrape-auth-secrets` allowlist either. Reachable from the chart via `extraArgs`, which must be QUOTED for a multi-namespace value: `extraArgs: ["-monitor-namespaces=monitoring,platform"]` — a plain scalar in a YAML flow sequence ends at the comma, and the resulting stray positional both is ignored and terminates `flag.Parse`, so every later `extraArgs` entry is silently never parsed |
| `-scrape-auth-secrets` | `false` | serve the Secret keys monitor endpoints reference — `bearerTokenSecret`, `basicAuth` username/password, `authorization.credentials`, and `tlsConfig` `ca`/`cert`/`keySecret` (private keys included) — to agents on `GET /v1/scrape-auth/{ns}/{name}/{key}`; only keys some indexed monitor names are served. Opt-in: requires `secrets get` RBAC (commented out in the manifests), `-scrape-auth-token-file`, and ships that material over the cluster-internal HTTP channel |
| `-scrape-auth-token-file` | — | file with the shared bearer token callers must present on `/v1/scrape-auth` as `Authorization: Bearer <token>`. **Mandatory** with `-scrape-auth-secrets` — that endpoint is the only one serving Secret material, so starting without a token is refused rather than leaving it open to every pod in the cluster. Compared in constant time. The two ends re-read on DIFFERENT cadences, deliberately, because only one direction has a grace window: this service's ACCEPT SET (`bearer.Rotating`) is re-read about once a SECOND at request time (`bearer.DefaultRefreshInterval`; `DefaultReadInterval`'s minute is only the back-off once a read failure PERSISTS; the first failure is retried at the second, since a swap can produce one transient failure), while each agent re-reads the token it PRESENTS (`bearer.File`) about once a minute. So an agent whose projection updated before the service's costs one retryable 401 rather than a minute of them, and the opposite lag — an agent still presenting the old token — is what the 5-minute grace on the PREVIOUS token covers. Rotating the Secret is a non-event: both ends converge with no restarts and no 401 storm |
| `-self-metrics-interval` | `1m` | export the service's own metrics over OTLP at this interval (0 disables) |
| `-self-attributes` | `true` | add THIS pod's Kubernetes resource attributes (namespace, pod, uid, owners, labels) to those exported metrics. No API traffic and no manifest wiring: the service reads its own store, its pod name is the hostname and its namespace comes from `$POD_NAMESPACE` or the ServiceAccount projection it already mounts. Re-read once a minute (a bare in-process store lookup), so a pod or namespace relabelled after startup is picked up. Fill-if-absent — `service.name` stays `kubescrape` and `service.instance.id` stays the hostname, but `service.namespace` becomes the pod's namespace, so the job reads `<namespace>/kubescrape`. A process that is not a pod of that name simply gets none, reported by `kubescrape_self_metadata_resolved`. The agent has the same flag (resolved differently — see its section) |
| `-otlp-*` | as the agent | used by the self-metrics push: `-otlp-endpoint`, `-otlp-protocol`, `-otlp-compression`, `-otlp-compression-level`, `-otlp-insecure`, `-otlp-tls-ca-file`, `-otlp-tls-insecure-skip-verify`, `-otlp-bearer-token-file`, `-otlp-timeout` |
| `-otlp-header` | — | static `key=value` header sent on every self-metrics export (HTTP header / gRPC metadata, e.g. `X-Scope-OrgID=tenant`); repeatable — repeatable rather than comma-separated so a value may contain commas |
| `-check-config` | `false` | validate the flags, print the same startup summary a real start prints, and exit — nothing acquired: no listeners, no informers, no API-server traffic (CI / pre-rollout). The agent has had this since it grew a config file; the SERVICE half of an install was the one that could not be checked before it was rolled out, which is backwards — it is the singleton every agent in the fleet blocks on. `validateConfig` is ONE function that a real start calls too, so a dry run cannot pass a config the process then CrashLoops on. It refuses what is otherwise **silent at runtime**: a `-monitor-namespaces` entry that is a glob or not a namespace name (that flag is an EXACT list, unlike the agent's namespace globs, so such an entry indexes no monitor and says nothing), an empty `-listen` (net/http reads an empty address as `:http`, so the API binds port 80 while every probe, Service and agent addresses the configured port), an unparseable or duplicated listener address, a negative `-resync`/`-apiserver-probe-interval`/`-wait-timeout`/`-cache-ttl`/`-metadata-cache-ttl`, `-scrape-auth-secrets` without `-scrape-auth-token-file`, and — while the self-metrics push is on (`-self-metrics-interval` > 0; with it off no exporter is built and the `-otlp-*` flags are unread) — an `-otlp-*` transport the exporter would refuse at start: a protocol or compression typo, an empty endpoint, a header the transport owns. It deliberately does NOT judge the ENVIRONMENT — whether the token file is readable and whether an API server answers are both false on the laptop a pre-flight runs from, and both are already fatal at a real start; off-cluster it prints `apiServer=(unresolved)` and still reaches its verdict. Pass it the flags you intend to deploy with, since the check is over those flags. It is a CLI dry run: never render it into a manifest or values file, where it would make the Deployment exit 0 immediately |
| `-log-level` | `info` | `debug`, `info`, `warn`, `error`. The output format is **logfmt, always** — there is no format flag, so one parser reads every line of every component (client-go's klog is routed through the same handler) |

The service's own metrics (store sizes, HTTP requests per pattern/status)
are pushed over OTLP on `-self-metrics-interval` (default
1m, 0 disables) using the `-otlp-*` flags.

The process's own Go runtime and process metrics (`go_*`, `process_*`) are
served instead as Prometheus text on a DEDICATED port, `-metrics-listen`
(default `:9090`, empty disables) — they are operator-facing process
diagnostics, consumed by a scrape rather than pushed. With
`-self-metrics-interval=0` that port additionally serves the `kubescrape_*`
internal metrics, replacing the OTLP push with a scrape: one knob selects the
delivery modality, so the same series never ship over both paths.
`-pprof-listen` (empty by
default) serves `net/http/pprof` on a third port; profiles expose goroutine
stacks and heap contents, so it is separate from both.

`kubescrape_self_metrics_points_skipped_total` guards exactly that path: it
counts data points of this process's own metrics left out of the exposition
because their stored label set failed to parse back. It should never move —
these label sets come from code, not from data — and it exists because of where
the loss would land: a skipped point is simply ABSENT from the response an
operator is reading to diagnose everything else, so without the counter their
own telemetry would shrink invisibly. It covers the SCRAPE path only; the OTLP
push reads the same stored string but degrades the other way (it emits the point
with whatever labels parsed), so a nonzero value means the pushed copy of that
series is MISLABELLED rather than missing. Any nonzero value is a bug in the
label round-trip; a throttled warning beside it names the metric. Both binaries
publish it.

RBAC (cluster-wide `get`/`list`/`watch`): `pods`, `services`, `namespaces`,
`nodes`, `replicasets.apps`, `deployments.apps`, `statefulsets.apps`,
`daemonsets.apps`, `jobs.batch`,
`cronjobs.batch`, `servicemonitors.monitoring.coreos.com` (plus
`podmonitors` when that CRD should be discovered).
`-scrape-auth-secrets` needs `secrets get` (commented out in the
manifests — enable deliberately) — see
[deploy/kubernetes.yaml](../deploy/kubernetes.yaml).

Five counters make the service's own quiet failures visible; all five are the
kind that used to be diagnosable only from a client's symptoms, minutes later
and somewhere else:

* `kubescrape_container_lookup_timeouts_total` — a blocking lookup whose wait
  budget expired without the container ID appearing. A low rate is normal (the
  wait exists to cover the ~1s gap between a container starting and the kubelet
  posting its ID, and a rotated file's ID may never come back); a SUSTAINED rate
  means this replica's pod informer is not seeing the pods whose logs the agents
  are shipping. Read it beside `kubescrape_apiserver_reachable` and the pod
  informer's RBAC. Requests that never blocked (`?wait=0`) are not counted.
* `kubescrape_self_lookups_refused_total{reason}` — the `/v1/self` 404s split
  by cause: `no_pod` (the connection's source address owns no live pod —
  EXPECTED and permanent under hostNetwork and behind SNAT, where the by-name
  fallback takes over), `forwarded` (the request carried
  `Forwarded`/`Via`/`X-Forwarded-For`/`X-Real-Ip` — presence alone, an empty
  value included — so the connection's address is no longer evidence about the
  caller and the route refuses rather than guessing)
  and `unparseable_peer` (should not happen; warned).
* `kubescrape_index_name_reuse_total{kind}` — an object arrived under a
  namespace/name a DIFFERENT, still-live UID held. The guard keeps served data
  correct, but reaching it means a Delete was never delivered — a relist gap.
  Read beside `kubescrape_informer_watch_errors_total`.
* `kubescrape_pod_ip_contested_total` — the live/live pod-IP recycle race. The
  index keeps the later acquisition, which is right; this counts the window in
  which it could have been wrong. The cost lands on the agent's opt-in
  `-ingest-peer-ip-fallback`, where a resource stamped with the previous
  holder's identity is never revisited.
* `kubescrape_owner_resolve_failures_total{kind,reason}` — an owner-chain or
  namespace/node metadata read that did not yield the object. `internal/owners`
  had no signal at all until this existed, and the degradation it covers is
  invisible by construction: a failed read returns the bare owner reference, so
  the response is well-formed, nothing 500s, and only `service.name` quietly
  becomes the POD NAME instead of the workload's — changing half the Prometheus
  job of every series the fleet exports for that workload. **Read the reasons,
  not the total.** `not_found` is the only one that is ever normal (a pod
  tombstone outliving its deleted owner, a cache still filling), so a low steady
  rate is expected and a sustained one means the informer is not seeing objects
  the pods reference — read it beside `kubescrape_informer_watch_errors_total`
  and the ClusterRole. `lister_error` is the RBAC-shaped case and the one to
  alert on; `no_informer` and `wrong_type` are wiring bugs; `bad_api_version`
  and `uid_mismatch` are per-object oddities costing that one pod its owner's
  labels. `owners_capped` counts the references past the eight the resolver
  serves per object (`owners.MaxOwners`, against a legitimate maximum of two);
  the served document says so in `ownersOmitted`, and a refused reference is
  never read, so it reports this reason INSTEAD of whatever its read would have.
  `lister_error`, `no_informer` and `wrong_type` log a warning throttled per
  object; `owners_capped` logs one, naming the object's first reference, at
  most every five minutes process-wide; `not_found`, `bad_api_version` and
  `uid_mismatch` log only at debug.

And every refusal on `/v1/scrape-auth` now names its cause in
`kubescrape_scrape_auth_failures_total{reason}`: `not_found`, `upstream`,
`not_utf8`, plus `disabled` (this service does not run `-scrape-auth-secrets`),
`no_monitors` (`-servicemonitors` is off, so nothing can be allowlisted),
`unauthorized` (what a `-scrape-auth-token-file` mismatch between the agents and
this service looks like), `not_allowed` (the ref is not referenced by any
INDEXED monitor endpoint — the monitor failed to parse, was refused by
`-monitor-namespaces`, or the ref is a typo) and `bad_request`. Each logs once
per ref, or once per process for the flag-level ones, and never the token.
Every one of them becomes `up=0` on a target whose agent sees only a status
code. An agent that leaves before the Secret is read is none of these: it shows
only as code `499` in `kubescrape_http_requests_total`. The read continues
without it, so the next request finds the value cached.

## Scrape annotations

On pods, or on Services whose selector matches the pod (service ports
translate through `targetPort`; duplicates across both sources are reported
once, pod source wins). An `ExternalName` Service selects no pods, for
annotations and monitors alike: Kubernetes ignores its selector, including one
left over from before the Service changed to that type.

| Annotation | Meaning |
|---|---|
| `prometheus.io/scrape` | `"true"` to generate targets |
| `prometheus.io/port` | comma-separated port numbers and/or names; absent = every declared **TCP** port. A UDP or SCTP port is used only when this annotation names it. On a Service, the protocol that counts is the Service port's and, for a named `targetPort`, that of the container port it resolves to; a numeric `targetPort` of a TCP Service port is used even if the container declares that number as UDP, because Kubernetes publishes an endpoint for it. A NAME resolves to exactly one port, and identically on every path (this annotation, a Service's named `targetPort`, a monitor endpoint): a **TCP** declaration is preferred over a UDP or SCTP one, then a **regular container's** over an init/sidecar or ephemeral one. For a TCP Service port that matches `podutil.FindPort` and the EndpointSlice controller, which require the protocol to match and, since Kubernetes v1.32, search native sidecars after the regular containers. A name that only an ordinary init or ephemeral container declares, or that no container declares as TCP, still resolves here although Kubernetes has no answer for it. `/v1/explain` reports which case applied |
| `prometheus.io/path` | default `/metrics` |
| `prometheus.io/scheme` | `http` (default) or `https` |

With `-servicemonitors` on the metadata service, Prometheus-Operator CRDs
become additional target sources — scraping stays node-local throughout:

* **ServiceMonitors**: the monitor's `selector` picks Services by label
  (within `namespaceSelector`), each endpoint's `port` names a service port
  (or `targetPort` addresses the pod port directly), and `path` and `scheme`
  are honored.
* **PodMonitors** (watched when the cluster serves the CRD): the selector
  picks **pods** by label, and each `podMetricsEndpoints` entry's `port`
  names a **container** port (`targetPort` takes a number or container-port
  name).

On ServiceMonitor and PodMonitor endpoints, `bearerTokenSecret`,
`basicAuth` (username and password), `authorization` (type and credentials)
and `tlsConfig` — `insecureSkipVerify`, `serverName` and the secret-backed
`ca`/`cert`/`keySecret` — are honored. Every piece of Secret material, a TLS
client private key included, is fetched by agents through
`GET /v1/scrape-auth/{ns}/{name}/{key}`, served only when the service runs
`-scrape-auth-secrets` and only for a key some indexed monitor references. The
**keep/drop subset** of
`metricRelabelings` (`action`, `sourceLabels`, `regex`; `__name__` = the
metric name — the action is matched case-insensitively, so the CRD-legal
`Keep`/`Drop` spellings work) is applied per sample by the agent. Endpoint
`scheme` is matched case-insensitively too (`HTTPS` is the CRD's own spelling;
it used to fall through to plain http with the endpoint's credential attached).

A rule of that subset is either applied **exactly as written** or not at all,
and where leaving it out would change what the rest of the chain means, the
**endpoint is refused** (no targets, reported like the size ceilings below)
rather than approximated:

* a keep/drop with a custom `separator` over **two or more** `sourceLabels` is
  skipped and reported (`metricRelabelings.separator=…`) — the agent joins with
  `;`. Skipping it fails open (the series it would have filtered arrive). With
  zero or one source label no separator is ever written, so such a rule is
  applied as written;
* a keep/drop whose `regex` does not compile (in Prometheus' anchored form)
  **refuses the endpoint** (`metricRelabelings.regex(invalid)`): the agent would
  fail every scrape of it — and, since the chains of monitors resolving to one
  URL are concatenated, every scrape of the other monitors' merged target too;
* a keep/drop that READS a label an earlier, unapplied label-mutating rule
  would have written or removed **refuses the endpoint**
  (`metricRelabelings.action(dependent)`): `replace`, `hashmod`, `lowercase` and
  `uppercase` write their `targetLabel` (a rule with no `action` is Prometheus'
  default `replace`, reported as `metricRelabelings.action=replace(default)`);
  `labeldrop`/`labelkeep` remove the
  label names their regex selects; `labelmap` (and a templated `targetLabel`)
  is taken to touch every label. Applied alone, such a filter tests its regex
  against a label that was never rewritten — a `replace`-then-`keep` drops every
  series while the target reports `up=1`. An unrelated filter after a mutating
  rule (a `labeldrop` of `tmp_.*`, then a `drop` on `__name__`) is applied as
  usual.

That chain is **bounded**, in two places, because it is tenant-authored and
somebody else pays for it: it is copied into every target the monitor
resolves to (and the whole node's targets are marshalled into one response
body per agent poll), and the agent walks it per SAMPLE. One endpoint may
declare 64 rules totalling 8 KiB of regex and source labels, and a single rule
may spend that whole 8 KiB (the one shape that is legitimately large is a
metric allowlist written as one `keep` rule with a long alternation); a
**served target** may carry 128 rules totalling 16 KiB once every monitor that
resolved to its URL has merged in (chains concatenate, so N monitors on one URL
would otherwise multiply), and may cost at most 32k units, measured as described
below. The rule-count, chain-byte and chain-cost ceilings keep the
PREFIX and refuse the rest — the excess filters nothing, which **fails open**
for the refused tail: a `keep` that does not survive the cut was an allowlist,
and without it the target exports what the allowlist excluded. A single rule
that alone exceeds the whole chain budget is the exception and **refuses the
endpoint** (no targets at all, like the string ceilings below), because it fits
no chain in any order and honouring the endpoint without it is precisely that
silent inversion. Bytes do not bound what a regex COSTS, so each applied rule
is also measured by what parsing and compiling it would take (roughly one unit
per compiled instruction — counted repetition expands at compile time, and
case-folded class ranges and `\p{…}` classes expand while parsing: 8 KiB of
`a{1000}` compiles to over a million instructions) and charged the same way:
16k units per endpoint's chain, one rule over them refuses the endpoint
(`metricRelabelings.regex(oversize)`) and rules that overflow them together
keep the prefix. A served target's merged chain gets twice that, 32k units
(32,768), so a few monitors with unusually expensive regexes on one URL can lose
their last rules; plain-text chains within the rule and byte limits cost about
17k at most and are not affected. An 8 KiB metric-name allowlist measures about half that. The
parsing half is estimated from the text: a case-insensitive (`(?i)`) class
range that ends above ASCII is charged for the characters it spans, whether its
bounds are written directly or as `\x` or octal escapes, so a very wide one, or
many moderately wide ones, are refused.
After a `[`, a `(?i)` regex may also be refused for a `-` directly before a
high non-ASCII character such as a Chinese or Japanese one, even outside a class.
Neither is
reachable by an ordinary chain (kube-prometheus-stack's own monitors carry a
handful of rules; a metric allowlist is normally one keep rule with a long
alternation). The parse-time refusal is reported through
`Endpoint.Ignored`/`kubescrape_monitor_fields_ignored_total`, the merge-time
one through `kubescrape_monitor_relabel_chain_capped_total{kind}`, a
throttled warning naming the monitor and the URL, and the endpoint's note in
`GET /v1/explain/{ns}/{pod}` — a refused rule is invisible in the data, since
the series it would have dropped simply arrive.

A **third** ceiling bounds the merged target's `monitors` list at 32
contributors, against the cheaper version of the same attack: a contribution
costs a finer `interval` and nothing else, so N monitors carrying no
`metricRelabelings` at all — each `selector: {}` with `namespaceSelector.any`
— can collide on one URL without reaching either chain bound and without adding
a target for the per-pod ceiling to see (measured: 2,000 of them made a
one-pod node's targets document 124,793 bytes instead of 2,777). What that
ceiling refuses is **attribution only** — the endpoint's rules, cadence and
auth have already merged, so the scrape is unchanged and a monitor simply stops
being *named* — which is also why it needs
`kubescrape_monitor_contributors_capped_total{kind}` and a throttled warning
keyed by the URL: no consumer of the served document could otherwise tell.
`GET /v1/explain/{ns}/{pod}` gives the per-monitor answer. Real collisions are
two or three monitors; if this ever binds, reconcile the CRs.

A **fourth** ceiling holds the endpoint's own STRINGS — `path`,
`interval`/`scrapeTimeout`, `tlsConfig.serverName`, `authorization.type` and
the rendered `basicAuth`/`authorization`/`bearerTokenSecret`/`tlsConfig`
secret references — to a few hundred bytes each (a scrape path to 2 KiB),
because every one of them is copied into every target the endpoint resolves
to exactly as the relabel chain is: one endpoint with a 1 MiB `path` and no
`metricRelabelings` at all yields ONE target of 2,097,625 bytes, once per
matched pod, in a document re-derived and re-marshalled on every agent poll.
Like the oversized-single-rule case above and unlike the prefix-keeping
ceilings, this one **refuses the endpoint** — it yields no targets — rather
than keeping a prefix: a truncated path scrapes a URL the
monitor does not name, and a dropped one defaults to `/metrics`, which is
very often a URL the pod already has a target for, so the endpoint's relabel
rules and credentials would merge onto somebody else's scrape. The refusal
rides `Endpoint.Ignored` (hence `kubescrape_monitor_fields_ignored_total` and
the per-upsert warning) and names the offending fields — never their values —
in `GET /v1/explain/{ns}/{pod}`. `prometheus.io/path` is held to the same 2
KiB at the annotation door, with the same refusal and the same explain note.
The report the ignored-field machinery produces is bounded too (per endpoint,
and per monitor across endpoints), and the tenant-chosen halves it echoes
(`metricRelabelings.action=`, `.separator=`) are clipped: a bound on the
rules a monitor applies is not a bound on the report about the ones it
refuses. Both report bounds count only those tenant-valued echoes (a repeated
one counts once): the verdicts — `(oversize)`, `(invalid)`, `(dependent)`,
`(capped)`, `port(unset)` — come from a fixed set and are never cut, so a flood
of echoes cannot push the reason an endpoint yields no targets out of the
warning.

A **fifth** ceiling is the backstop under all four: one pod's targets may total
**256 KiB**, whatever they carry. Each of the four above closes one multiplier
on the node-targets response, and the largest one on that path was never a
monitor field at all — it is the **pod's own annotations and labels**, which
every `ScrapeTarget` embeds by value and the document re-marshals once per
target. Measured with all four fully respected: one pod carrying ~200 KiB of
labels (each value is at most 63 bytes, but their count is bounded only by the
object's size), `prometheus.io/scrape: "true"` and a 16-entry
`prometheus.io/port` yields 16 targets and a 3,283,798-byte body — ten such pods on a node is ~33 MB per `GET
/v1/nodes/{node}/targets`, re-derived and re-marshalled on every rebuild, in
the singleton the chart requests 128Mi for with no memory limit. The
change-token memo spares only a node whose sources are unchanged: a pod change
on that node, or a Service, monitor or owner edit anywhere in the cluster,
rebuilds it, and `writeCached` must BUILD the body to hash its ETag.
The charge is the whole target document measured once per pod, so this bounds
every per-target string there is — including the ones nobody has thought to
bound yet, which is why it is a backstop rather than a sixth field limit. (The
same shape was first measured with one 200 KiB annotation; the sixth ceiling
below now refuses that at the source, and labels are the route that remains.)
The pod's **first** target is unconditional: labels and annotations are
legitimate attribution data, so the ceiling bounds the MULTIPLIER and never the
workload, and a
fat-but-honest pod is still scraped. Refusals count into
`kubescrape_scrape_targets_capped_total` — the same counter the 16-target
ceiling moves, since either way an endpoint is not being scraped — and `GET
/v1/explain/{ns}/{pod}` tells the two apart, with `cappedTargetsBySize`,
`podDocumentBytes` and a wording naming the remedy (shrink the pod's
annotations, or split its ports across workloads — not "declare fewer ports",
which is the answer to the other ceiling). None of the four is redundant now:
the 16-target ceiling still bounds a SMALL pod's target count, the field
ceilings still give the sharper diagnostic and still bind on the unconditional
first target, and the merge-time chain and contributor bounds are the only thing
that can REFUSE on the merge arm. The merge arm is nonetheless **charged**: a
fold grows the held target by up to 16 KiB of merged chain and 32 contributor
names (~26 KiB, ~400 KiB across a pod's 16 targets — bounded and deterministic,
needing ≥32 monitors on one URL), which used to ride entirely outside a budget
whose claim is that it charges the whole target document. It now spends the
pod's budget, so the next NEW url is measured against what is really being
served; nothing is refused by the charge, because refusing a merge would drop
relabel rules a monitor asked for — changing what is *exported* in order to
bound a response. The one thing a merge or an upgrade **can** have refused is a
**Service view**: a target that takes one on from another door's declaration of
the same URL (a scrape-annotated Service behind a pod-annotated port, a
ServiceMonitor upgrading an annotation target) copies the Service's labels and
annotations, and a Service's labels are bounded by nothing but the object's
size. When that copy does not fit the pod's budget the target keeps the
Service's name, namespace and UID — `k8s.service.name` and `k8s.service.uid`
still reach every sample — and loses its labels and annotations, with a warning
naming the Service and `serviceViewsTrimmed` / `targets[].serviceViewTrimmed`
on `/v1/explain`. The pod's first target keeps the full view, like everything
else about it.

A **sixth** pair of ceilings is one level down, on the **pod document itself**,
because the fifth cannot see it: the pod's first target is unconditional by
design, and that one document was unbounded. It carries the pod's own
annotations, its **namespace's** (copied per pod — `/v1/pods/{ns}/{name}` has to
serve a self-contained document, so de-duplicating it would be a response-format
change that helps only the node-targets route), and **one annotation set per
resolved `ownerReference`** — and Kubernetes bounds neither the
`ownerReferences` count nor what an owner may annotate, while one fat owner can
be named by every pod on the node. A tenant with edit rights in ONE namespace
creates 100 fat ReplicaSets and points every pod at all of them: measured, ~25
MB per pod document and ~125 MB in a five-pod node's `targets` response.

So annotations are bounded **at the source**, in `kubemeta.CopyMeta`, for every
object this API serves (pods, owners, namespaces/nodes, Services): a single
value over **8 KiB** and an object's whole set over **16 KiB**. Real values sit
far below both once the deploy-tool copies of the applied object are dropped —
the fattest in the field are an istio sidecar status or a CNI network-status at
~1–2 KiB. Two rules matter more than the numbers:

* An oversized value is **omitted whole, never truncated**. Annotations are
  load-bearing for attribution (`resourceAttributes` templates read them), and a
  silently shortened value is the worse failure — a template that renders half a
  value looks like it worked.
* `prometheus.io/*` and `kubescrape.io/*` are admitted **first** when the total
  budget binds, so an unrelated blob on the same object can never starve the
  annotations the derivation itself reads. (A pod whose *own* `prometheus.io/*`
  annotations exceed the budget still loses some — that is self-harm on one pod,
  not a lever on anyone else. So is a `prometheus.io/port` value over the 8 KiB
  per-value ceiling: it is refused like any other blob, and the pod then reads as
  un-annotated.)

The owner **count** is bounded beside it, at **8** chain entries
(`owners.MaxOwners`) — against a legitimate maximum of two, since a pod has one
controller reference and this resolver follows at most one parent
(ReplicaSet → Deployment, Job → CronJob); the handful of extra non-controller
references some operators add fits comfortably inside 4× that.

An **owner's labels** are bounded too, at **16 KiB** of keys plus values per
owner (`kubemeta.MaxOwnerLabelBytes`), admitted in lexicographic order so a fat
owner serves the same subset on every poll. A pod's and a Service's labels stay
verbatim, because selectors match on them; nothing selects on an owner's, and
they ride every pod document once per resolved reference — eight label-fat
ReplicaSets (~1.4 MiB each, inside the API server's object ceiling) put ~11 MiB
in every pod naming them, and a handful of such pods on one node pushed its
`targets` response past the agent's 64 MiB read cap. The refused keys are named
in the owner's own `kubescrape.io/labels-omitted` annotation (reserved like
`annotations-omitted`) and counted in
`kubescrape_metadata_labels_omitted_total{kind}`. A pod's own labels remain
unbounded — see [Accepted security residuals](CONFIGURATION.md#accepted-security-residuals).

Every one of these refusals is **visible**, because a document that is short and
does not say so is worse than a big one:

* the object's own annotations carry `kubescrape.io/annotations-omitted`, naming
  the refused keys and the ceiling that refused them (a cluster-supplied copy of
  that key is stripped at the door, so only kubescrape can set it). It names
  `prometheus.io/*` and `kubescrape.io/*` keys first, in the order they are
  admitted, so a derivation's own refused key is named however many unrelated
  ones were refused beside it — which is how the agent tells an oversized
  `kubescrape.io/logs` from an absent one (see
  [Per-workload log config](CONFIGURATION-LOGS.md#per-workload-log-config-pod-annotation));
* `kubemeta.Pod.ownersOmitted` says how many `ownerReferences` were not
  described;
* `kubescrape_metadata_annotations_omitted_total{kind}` and
  `kubescrape_owner_resolve_failures_total{reason="owners_capped"}` count them.
  The owner cap also warns, at most every five minutes, naming the object's
  first reference; the annotation budget does not log, because the object's
  own `kubescrape.io/annotations-omitted` already names what went;
* `GET /v1/explain/{ns}/{pod}` lifts both onto the head of its document
  (`annotationsOmitted`, `ownersOmitted`) — without them it would answer "why is
  this pod not scraped?" with `podAnnotated: false` for a pod whose annotation
  was refused at the source.

The ceilings above bound what one endpoint, one merged target and one pod
cost. The **endpoint list** is what multiplies the per-endpoint ones, and it is
capped at **128** entries per ServiceMonitor or PodMonitor at the parse door. It was one of a monitor's two unbounded
dimensions (the selectors are the other, below), and the response could not
report it: 100,000 minimal endpoints in one 1.3 MB CR
(inside etcd's object limit, writable by any tenant with edit rights in one
namespace and the default `-monitor-namespaces`) parsed into ~38 MB retained in
the singleton for the life of the CR, multiplied into one memo entry per
(monitor, matched Service, endpoint) — 1,000,000 entries and 66 ms per rebuild
at a tenth of that scale, rebuilt on any Service or monitor change — and were
walked per pod per Service on every node-targets derivation, measured at 1.69 s
for ONE 110-pod node. The served document stays small throughout, so the only
symptoms are the singleton's RSS and every agent's targets poll timing out. Like
the rule-count and chain-byte ceilings, this one keeps the **prefix** and
refuses the tail — rejecting the CR would take every target its earlier
endpoints contribute with it — and reports the refusal through
`Endpoint.Ignored`, hence `kubescrape_monitor_fields_ignored_total` and the
per-upsert warning, naming the CRD's own field (`endpoints(capped)` /
`podMetricsEndpoints(capped)`). 128 is far above anything legitimate:
kube-prometheus-stack's largest monitors carry single digits, and one pod cannot
hold more than 16 targets however many endpoints resolve to it.

The monitor's **selectors** are the other dimension, and they are bounded at the
same door: `spec.selector` may carry at most **64** `matchLabels` +
`matchExpressions` terms and **1,024** expression values in total, and
`namespaceSelector.matchNames` at most **1,024** entries of at most 63 bytes (a
namespace name's own limit). Both are tenant-authored, neither is bounded
upstream, and both are walked on the hot paths — the selector against every
in-scope Service in the server's monitor→services rebuild and, for a PodMonitor,
against every pod of every node-targets derivation; measured at ~25,000
`DoesNotExist` terms, 744 µs per match. Over a ceiling the **monitor is
refused** — counted in `kubescrape_monitor_parse_errors_total` and
`kubescrape_monitors_rejected`, like any monitor that does not parse — rather
than trimmed to a prefix, because dropping a selector term *widens* what the
monitor selects.

**What is still not bounded, said plainly: labels** — a pod's, a Service's and
a namespace's (an owner's are bounded above, because nothing selects on them).
They are selection input — Service and PodMonitor selectors match on them — so
no filter can know which label is load-bearing, and refusing one would silently
change *what is scraped* in order to bound a response. Each label is small by
API-server validation (a value of at most 63 bytes), but their count is bounded
only by the object's ~1.5 MiB ceiling, so such an object can still carry ~1 MiB
of them. That is what the fifth ceiling binds on today, and what it cannot bind
on — the pod document on a pod's unconditional first target — is
[accepted security residual 6](CONFIGURATION.md#accepted-security-residuals).

Per-endpoint `interval`/`scrapeTimeout` **are** interpreted (each target is
scheduled on its own period), as are
`bearerTokenSecret`, `basicAuth`, `authorization` and `tlsConfig`
(`insecureSkipVerify`, `serverName` and the secret-backed `ca`/`cert`/`keySecret`;
the configMap and file-path arms and `minVersion`/`maxVersion` are not). Every
other field an endpoint or monitor sets that kubescrape does not interpret —
relabel actions other than keep/drop, target `relabelings`, other
authentication schemes (`oauth2`), proxy settings, the monitor-level guard
rails (`sampleLimit`, `scrapeProtocols`, …) — is ignored **and reported**,
never silently: they are collected into `Endpoint.Ignored`, logged once per
monitor, and counted in `kubescrape_monitor_fields_ignored_total{kind}`.
The authoritative list is `endpointSpec.ignoredFields()` +
`specLimits.ignored()` in `internal/servicemonitors`; this document
deliberately does not enumerate it (hand-kept copies drifted).
