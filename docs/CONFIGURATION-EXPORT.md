# Configuration: export, buffering, routing and transforms

[Configuration index](CONFIGURATION.md) · [Transport invariants](AGENTS-INVARIANTS.md#transport)

- [Agent: OTLP export](#agent-otlp-export)
- [Disk buffer](#disk-buffer)
- [Agent: routing](#agent-routing)
- [Agent: transforms (Starlark)](#agent-transforms-starlark)

## Agent: OTLP export

| Flag | Default | Description |
|---|---|---|
| `-otlp-endpoint` | `otel-collector.monitoring:4317` | `host:port` for gRPC, base URL for HTTP |
| `-otlp-protocol` | `grpc` | `grpc` or `http` (OTLP/HTTP protobuf on `/v1/logs`, `/v1/metrics`) |
| `-otlp-compression` | `gzip` | payload compression on either transport (`gzip` via klauspost/compress, or `none`); telemetry compresses 5–10x |
| `-otlp-compression-level` | `0` | gzip level `1` (fastest, ~2-3x less CPU for ~10% larger payloads) to `9` (smallest); `0` = library default |
| `-otlp-insecure` | `true` | plaintext gRPC (for HTTP, choose via the URL scheme) |
| `-otlp-bearer-token-file` | — | sends `Authorization: Bearer <token>` on either transport; re-read every minute, so rotated tokens work |
| `-otlp-tls-ca-file` | — | PEM CA bundle for verifying the collector. TLS material on a plaintext destination (gRPC with `-otlp-insecure`, or an `http://` endpoint) is refused at startup rather than silently ignored — the failure it otherwise produces is telemetry shipped in cleartext, which nothing surfaces |
| `-otlp-tls-insecure-skip-verify` | `false` | skip certificate verification |
| `-otlp-timeout` | `15s` | per export attempt |
| `-otlp-retry-attempts` | `3` | tries per **metrics** export ([logs](CONFIGURATION-LOGS.md#agent-log-collection) retry via the tailer's rewind) |
| `-otlp-retry-backoff` | `1s` | initial backoff, doubled per attempt up to 30s |
| `-otlp-max-send-bytes` | `0` (≈3.75 MiB) | cap on one payload's encoded protobuf size; a larger payload is split into parts each within the cap before sending, so a non-chunking producer (journald, tailer) never gets a batch rejected wholesale for exceeding the collector's gRPC receive limit. Lower it if the collector's `max_recv_msg_size` is below 4 MiB; negative disables splitting |

Every wire send is counted `kubescrape_export_requests_total{signal,outcome}`
and narrated once per TRANSITION rather than once per attempt: a Warn when the
destination goes bad (naming the endpoint, the class and the likeliest cause),
a re-warn every 5 minutes while it stays bad, an immediate re-warn if the class
CHANGES (a 401 becoming a connection refusal is a different incident), and one
Info when it recovers. An over-cap payload's extra parts count
`kubescrape_export_split_parts_total{signal}` — each is its own round trip,
auth build and gzip pass, so a sustained rate means a producer is batching past
`-otlp-max-send-bytes`.

Every mounted bearer-token file in either binary — this one, the kubelet's, the
`/v1/scrape-auth` shared token, the trace tier's internal hop — is re-read on a
timer and **keeps its last good value on a failed re-read**, by design, so a
broken Secret projection produces no immediate symptom anywhere.
`kubescrape_bearer_token_read_errors_total{role}` is therefore the only signal
it has: `client` is the token this process PRESENTS, `receiver` the set it
ACCEPTS. The receiver half has no local symptom at all — it surfaces minutes
later and elsewhere, as a fleet-wide 401 once the clients rotate past it. Alert
on it sustained past one rotation interval; the counter moves on every failure
while the log line is throttled, so the rate never depends on the throttle.

**Upgrade note:** `outcome` used to be `ok` or `error`; it is now `ok`,
`transient` or `permanent`. An alert selecting `outcome="error"` matches
nothing after this upgrade, silently. Use
`outcome=~"transient|permanent"` for the old meaning, and prefer
`outcome="permanent"` for the alert that means telemetry is being LOST — a
sustained `transient` rate means the destination is down and the payload is
being retried or spooled, which is a different page at a different hour.

Examples:

```sh
# In-cluster collector, plaintext gRPC (the default):
kubescrape-agent -otlp-endpoint=otel-collector.monitoring:4317

# SaaS backend over OTLP/HTTP with a bearer token from a mounted Secret:
kubescrape-agent \
  -otlp-endpoint=https://ingest.example.com:443 \
  -otlp-protocol=http \
  -otlp-insecure=false \
  -otlp-bearer-token-file=/etc/kubescrape/otlp-token/token
```

### Per-signal destinations (`export` section)

The flags configure ONE endpoint for every signal. The config file's `export`
section overlays per-signal destinations onto that base — which is what makes
**collectorless** deployment expressible: Mimir, Loki and Tempo all ingest
OTLP natively, but on three different hosts/paths. Each override rides the
existing per-signal disk-buffer queue, so durability is unchanged; the base
part adds what the flags cannot express — static headers (tenancy) on the
default **buffered** chain (the `routing` section's headers are deliberately
unbuffered) and an mTLS client certificate:

```yaml
export:
  headers: {X-Scope-OrgID: platform}      # every signal, buffered chain included
  clientCertFile: /etc/certs/client.crt   # mTLS towards the backends (both or neither)
  clientKeyFile: /etc/certs/client.key
  logs:
    endpoint: https://loki.example.com/otlp
    protocol: http
  metrics:
    endpoint: https://mimir.example.com/otlp
    protocol: http
    headers: {X-Scope-OrgID: metrics-tenant}  # merges over the base, override wins
  traces:
    endpoint: tempo.example.com:4317
    insecure: false   # gRPC TLS — required here: a client cert on a plaintext
                      # connection is refused at startup rather than silently unused
```

Every field is overridable per signal (`endpoint`, `protocol`, `headers`,
`bearerTokenFile`, `caFile`, `insecure`, `insecureSkipVerify`, `compression`,
`clientCertFile`/`clientKeyFile`), and what an omitted one inherits depends on
whether the override **names its own endpoint**:

- **No endpoint of its own** (or the flag base's own endpoint repeated) — the
  signal still goes to the flag base destination, so it inherits the flag base
  wholesale, credentials included.
- **Its own endpoint** — a **different host**, so the flag base's *collector*
  credentials are **not** carried: `-otlp-bearer-token-file`,
  `-otlp-tls-ca-file` and `-otlp-tls-insecure-skip-verify` are dropped, and
  each is taken from the override or left unset. Presenting the in-cluster
  collector's bearer token (or its CA/trust decision) to a third-party backend
  is a credential crossing a trust boundary because a field was left empty —
  the same three flags the `routing` section drops for a route naming its own
  endpoint. A start (and `-check-config`) **warns**, naming the signal, the
  endpoint and which flags were dropped. What the own-endpoint case *does*
  keep is the `export` section's own base additions — `export.headers` and
  `export.clientCertFile`/`clientKeyFile`, both declared in this block at
  every-signal scope and neither reachable from a flag — plus `insecure`
  (plaintext-ness is transport to the named host, not a credential). Here a
  route differs, deliberately: it keeps `export.headers` but **not** the
  section's client certificate, because a route is declared under `routing:`
  for another tenant and presents only its own `clientCertFile`/`clientKeyFile`.

Header names match **case-insensitively** at every layer (`export.headers`,
a per-signal override, a route), because both transports
fold them: an override spelled `x-scope-orgid` replaces a base
`X-Scope-OrgID`. One map holding two spellings of the same header is refused
at startup and by `-check-config`, as is a header neither transport can send —
a name outside `[0-9A-Za-z-_.]`, a value outside printable ASCII (a YAML `|`
block's trailing newline is the usual culprit) — and a static `Host`, which
net/http would silently ignore.

The flag endpoint remains the **fallback** for any signal without an
override; when all three are overridden it is unreachable and no client is
built for it, so a collectorless deployment need not point `-otlp-endpoint`
at anything real. TLS material (a CA bundle or client certificate) on a
destination that turns out to be plaintext is a startup error, never a
silent no-op.
`-check-config` validates the section's shape without touching any files.
OAuth2 and AWS SigV4 export auth are deliberately not implemented — each
drags a heavyweight SDK dependency; front such endpoints with a collector
hop or an authenticating proxy.

## Disk buffer

Without `-buffer-dir`, durability is checkpoint-and-rewind: during a collector
outage the tailer stops advancing (the source files are the buffer) and scraped
metrics are dropped and re-scraped. A long outage can lose logs if the source
files rotate away first.

With `-buffer-dir` set, every export goes through a disk-backed write-ahead
buffer instead — one durable FIFO queue per signal, backed by
[JohanLindvall/diskqueue](https://github.com/JohanLindvall/diskqueue). A batch
is serialized, `fsync`'d, and acknowledged to the producer immediately (so the
tailer commits its offsets and source logs may rotate away), then a background
sender drains it to the collector with retries; a batch is removed only after
the collector accepts it. Delivery stays at-least-once and survives agent
restarts (per-record checksums; corruption degrades to reported loss, never a
wedged queue). The undelivered backlog is capped per signal by
`-buffer-max-bytes`; when full, enqueues fail and the tailer back-pressures
(rewinds), so disk stays bounded — a single batch larger than the whole cap is
refused outright. A latched I/O failure (diskqueue treats a failed fsync as
non-retriable) recovers by automatic close-and-reopen, at the cost of
redelivering the affected batch.

Point `-buffer-dir` at a node-local persistent path (e.g. under the agent's
state hostPath) so the buffer survives pod restarts. Note that delivered-but-
not-yet-reclaimed records linger until their whole segment is retired, so
physical disk use can exceed the backlog cap by up to one segment (8 MiB).

A full spool and a spool that cannot be WRITTEN TO look the same from the
collector's side and are opposite problems, so they are counted apart and each
produces a throttled line naming the directory and the filesystem's own error:
`kubescrape_buffer_full_total` is the cap binding (the collector is behind),
while `kubescrape_buffer_enqueue_errors_total` climbing with no `_full_total`
movement means the DISK — ENOSPC on segment preallocation, a latched fsync
failure, a read-only remount. Those refusals used to return bare, so a full
disk made a node go dark with every buffer metric flat. Watch
`kubescrape_buffer_backlog_bytes / kubescrape_buffer_max_bytes` to see a
degrading collector before anything is lost; every other buffer counter moves
only once data is already being refused or dropped.

**Traces are not buffered — with one exception.** A forwarded trace is still
held by the application that pushed it, and its SDK's retry is a better
durability story than a queue that would ack that sender and remove the only
other copy; so `ExportTraces` passes straight through. The exception is a
**tail-sampling decision** on the trace tier
([details](CONFIGURATION-TRACES.md#agent-tail-sampling)): those spans were acked when they were buffered
for the decision window, so nothing else holds them by the time a verdict ships.
Such a payload marks itself as owned and is spooled like any log batch, into a
third queue (`traces/`) that is opened only where tail sampling runs. Its
occupancy shows up as `kubescrape_buffer_backlog_bytes{signal="traces"}`,
alongside the `_max_bytes` and `_segments` gauges the other signals publish.

## Agent: routing

The `routing` section fans exported payloads out **by Kubernetes namespace**
to extra destinations or tenants; unmatched resources use the default chain:

```yaml
routing:
  routes:
    - name: team-a                      # required; labels metrics/logs
      namespaces: ["team-a-*"]          # required; path.Match globs on k8s.namespace.name
      headers: {X-Scope-OrgID: team-a}  # extra headers (header-only tenant routing)
    - name: audit
      namespaces: ["payments"]
      endpoint: audit-collector.security:4317   # overrides the default endpoint
```

First-matching route wins; a payload whose every resource goes to one
destination — the default, or a single route — is forwarded untouched (no
copy), and only a payload spanning destinations is split. An endpoint-less route inherits the whole
merged `-otlp-*`/`export:` base (it IS the default destination, reached with
extra headers). So does a route whose `endpoint` merely **repeats**
`-otlp-endpoint` — the same host, so its credentials apply. In both cases any
of the route's own `bearerTokenFile`/`caFile`/`clientCertFile`/`insecure`/
`insecureSkipVerify` wins where set: the rule an `export.<signal>` override
without an endpoint of its own follows, and the same derivation computes both
(an endpoint-less route's own credentials used to be ignored). Half a client
pair (`clientKeyFile` without `clientCertFile`, or the reverse) is refused at
startup and by `-check-config`, wherever the route points. A route naming its **own** endpoint inherits only the
transport settings (protocol, compression, retries, timeout, send-size cap),
the merged headers and — unless the route sets its own `insecure` — the
base's plaintext-vs-TLS choice; it does **not** inherit the base credentials
(`-otlp-bearer-token-file`, the mTLS client pair, the CA bundle) nor
`-otlp-tls-insecure-skip-verify`, because those authenticate (and trust) this
deployment's *own* collector and a route is a different destination — set the
route's own `bearerTokenFile`/`clientCertFile`/`clientKeyFile`/`caFile`/
`insecureSkipVerify` instead. Carrying skip-verify over used to send the
route's own token and client certificate to a peer whose certificate was never
checked. A start (and `-check-config`) **warns** for each own-endpoint route
that drops a flag the base had set, naming the route and the flags — the same
report the `export` section gives a per-signal override.
Delivery is at-least-once per destination: a failed
destination fails the whole export and the producer's retry re-splits
deterministically (already-succeeded destinations receive duplicates, which
OTLP consumers must tolerate anyway). **With `-buffer-dir`** the default
destination "succeeds" by being spooled, which it does while the collector is
down, so a retry that re-sent the default-destined share would spool another
copy of it per attempt. The producers that re-offer the same records until they
land — the log tailer, journald, the events reader and Azure diagnostics — mark
their exports, and for those the router sends the route shares first and, while
a route fails transiently, **holds the default share back** for the retry
instead of spooling a duplicate: the default tenant's records from that batch
are delayed with the route, not copied. (A first run that restarts before its
first successful export cannot re-read what it held for events and Azure
diagnostics: events save no position before that export, and Azure diagnostics
only lack one while the commit of the starting position fails.) The
scrape, ingest and self-metrics paths never re-send a failed payload, so their
default share still goes out on every attempt. Per-route destinations are **direct
(unbuffered) by design** — only the default chain keeps the `-buffer-dir`
durability; routes are for tenancy/fan-out, not for doubling the durability
machinery. Routed parts count into
`kubescrape_routed_payload_parts_total{route,signal}`.

`kubescrape_routed_failures_total{route,signal}` is the missing half of that:
parts a destination REFUSED. Without it a route that never worked was
indistinguishable from a route nothing matched, and those need opposite
responses. A route outage produces ONE throttled line per transition (fail,
re-warn, recover), from the route's own client, naming the route, the endpoint
and the likeliest remedy (`exports to a routing destination are failing …
route=<name> endpoint=<url>`). The router used to narrate the same failure a
second time, so every transition was said twice. A third counter,
`kubescrape_routed_unknown_total`, catches a transform script calling
`route("name")` for a name no route defines: the payload falls back to the
default chain, so the effect is silent mis-tenanting rather than loss, and the
route the script asked for rides the throttled log line (the name is
script-chosen and unbounded, so it must not become a label).

**The agent's own self-metrics, span metrics and service-graph edge metrics
BYPASS the router** (and the
`/debug/otlp` tap, which sits beside it) and always go to the default
(buffered) chain — with or without a `routing` section configured. `-self-attributes` stamps this pod's
`k8s.namespace.name` on those resources, so without the bypass a route globbing
the namespace the agent runs in would silently move the fleet's own health
signal onto an unbuffered per-tenant destination — filed under whatever
`X-Scope-OrgID` that route sets, or rejected by it outright, and dropped either
way (a failed self-metrics export is logged and discarded, not retried and not
spooled), and only from the moment the self-lookup resolved. Transforms still
apply to the bypassed chain
(it forks the same reloaded program), so the two chains can never run different
scripts. Nothing needs configuring for this; it just means a route matching your
`monitoring` namespace does not capture `kubescrape_*`.

## Agent: transforms (Starlark)

`-transforms-file` points at a separate YAML file holding one optional
[Starlark](https://github.com/google/starlark-go) script per signal, each
defining `transform(batch)`:

```yaml
logs: |
  def transform(batch):
      for r in batch:
          if r.attributes["level"] == "debug":
              r.drop()
          r.resource["env"] = "prod"
metrics: |
  def transform(batch):
      for m in batch:
          if m.name.startswith("go_"):
              m.drop()
          elif m.type == "sum":
              for p in m.datapoints:
                  p.attributes["pod_name"] = None    # strip a high-cardinality label
traces: |
  def transform(batch):
      for s in batch:
          s.attributes["region"] = "eu"
```

* **Where it runs**: once per exported batch, at the exporter seam **above**
  the disk buffer — spooled bytes are final, and a reload never
  re-interprets a durable backlog. A transformed-to-empty batch is acked
  without a send.
* **Host objects are lazy** views over the OTLP data: log records expose
  `body`, `severity_text`, `severity_number`, `attributes`, `resource`,
  `drop()`; spans expose `name`, `status_code`, `attributes`, `resource`,
  `drop()`; metrics expose `name`, `type` (`gauge`/`sum`/`histogram`/
  `exponential_histogram`/`summary`), `unit`, `description`, `resource`,
  `datapoints` and `drop()`. Each data point exposes `attributes`, `value`
  (`None` for the bucketed kinds, whose value is a distribution) and `drop()`
  — that is where a metric's cardinality lives, so dropping one label or one
  point does not cost the whole metric. Mutations are in place; a script pays
  only for the fields it touches (~1µs per touched record); dropped elements
  and emptied groups are pruned after the run (a metric whose points are all
  dropped goes with them).
* **Attributes** are a dict-like view: `attrs["k"]` reads (missing keys are
  `None`), `attrs["k"] = v` writes, and `attrs["k"] = None` deletes.
* **Hot reload**: the file is watched (fsnotify on its directory — mount the
  ConfigMap **as a directory, not `subPath`**, or updates never arrive) with
  a 30s poll fallback. Reloads compile-then-commit: a broken edit keeps the
  last good program running (`kubescrape_transform_reloads_total{outcome}`,
  one `failed` per distinct broken edit), while a compile failure at startup
  is fatal — so `kubescrape_transform_reload_failing`, 1 for as long as the
  file on disk is broken, is the one to alert on: a node restarted while it
  is 1 CrashLoops. The active program's content hash is on
  `GET /debug/transforms`, so per-node convergence after a reload is
  checkable.
* **Safety**: Starlark is hermetic (no I/O, no imports, no clock) and every
  run is bounded four ways, so a pathological script errors out
  (`kubescrape_transform_errors_total{signal}`, the batch is not exported
  and the producer's usual retry applies) instead of wedging an export
  goroutine or killing the process. A batch script that errors also warns
  throttled, naming the signal and the failing script position
  (`script=logs.star:7:14`): without it the only line was the producer's own
  "exporting logs failed", which reads as a collector problem when the
  collector was never asked. The bounds are a **step limit**
  (10,000,000 instructions, ~130 ms of pure looping), a **wall clock** (2s),
  **per-value caps** (1Mi elements per sequence, 16 MiB per string, 1Mi bits
  per integer) and a **cumulative allocation budget** (128 MiB per
  invocation). The last three exist because the step limit counts *bytecode
  instructions*, and a Go-implemented builtin does unbounded work for one
  step: `list(range(1<<26))` is eleven steps and a gigabyte, and
  `[0] * ((1<<30)-1)` is fifteen steps and seventeen. So the amplifying
  builtins are shadowed by bounded wrappers (`range`, `list`, `tuple`,
  `sorted`, `reversed`, `set`, `dict`, `enumerate`, `zip`, `str`, `repr`,
  `bytes`, and `print` and `fail`, which render their arguments exactly as
  `str()` does, plus `re.findall`/`re.replace`), and `*` and `+` — operators, with
  no builtin to shadow — are rewritten into guarded calls between parse and
  resolve. So are slices: one that copies (any list slice, and a string, bytes
  or tuple slice with a step) is charged to the allocation budget. `list`,
  `tuple`, `sorted`, `reversed`, `enumerate` and `zip` are
  refused before they allocate, `zip` at rows × columns; an iterable with no
  known length (`codepoints()`, `codepoint_ords()`, `bytes.elems()`) is read
  only up to the limit. Not bounded: methods such as `l.extend(…)`, and
  unpacking such an iterable into a call, `f(*s.codepoints())`, which builds
  the whole argument list first. `int` is shadowed as well, for CPU rather than memory: it refuses a
  string argument over 4096 characters (positional or `x=`), because Go's
  decimal parse is quadratic and runs inside one uninterruptible step, so
  neither the step limit nor the clock could stop an `int()` over a long log
  body. **All of it applies to the compile-time evaluation of module-level
  code too**, which is the path that mattered: a module-level allocation used
  to OOM-kill every agent in the fleet from one ConfigMap edit and then
  CrashLoop them permanently, because startup re-evaluates the module and
  dies again before the last-good-program machinery can help. A refusal is
  now an ordinary config error, which that machinery already handles.

### Builtins

Every script (batch transforms and hooks alike) compiles against a tiny
predeclared environment:

* **`re`** — RE2 with a bounded compiled-pattern cache:
  `re.match(pat, s)` (bool, unanchored — anchor with `^$` yourself),
  `re.find(pat, s)` (first match or `None`), `re.findall(pat, s)`,
  `re.groups(pat, s)` (`[whole, group1, …]` or `None`) and
  `re.replace(pat, repl, s)` (Go `$1`/`${name}` references). A bad pattern
  is a script error like any other, and so is one too costly to cache for the
  life of the process — which matters only when a script builds patterns from
  data: over 8 KiB of text, over 64 capture groups (use `(?:…)` for groups
  nothing reads), slow to parse (many `\p` classes, or several class ranges
  tens of thousands of characters wide under `(?i)`), or compiling to more than
  16Ki instructions (a counted repeat multiplies what it repeats: `\w{1000}` is
  a thousand of them, and a class such as `\pL` counts for its Unicode table).
* **`log(msg)`** — a throttled (1/s per script) line into the agent log, for
  debugging a predicate without flooding the agent's own stream. The text
  arrives as `output=` on a `msg="transform script log"` line — it used to be
  `msg=`, which collided with slog's own key for the record's message — so
  `grep 'transform script log'` finds every one of them. `print()` takes the
  same path and the same throttle. The text is clipped to 4 KiB (marked `…`),
  as is a script error's message wherever it is logged or returned: a
  debugging `log(r.body)` must not write whole bodies into the agent's own,
  collected, log stream.

### Extended fields and verbs

Beyond the fields above: log records also expose `time_unix_nano` and
`observed_time_unix_nano` (read/write), `trace_id`/`span_id` (read-only hex,
`None` when zero) and `scope_name`; spans also expose `kind`
(`server`/`client`/…), `duration_ms`, `status_message` and
`trace_id`/`span_id`. Two verbs exist on every item:

* **`r.route("name")`** — send this item's whole RESOURCE group to the named
  `routing` route instead of matching namespaces (a reserved attribute the
  router honors first and strips before anything is sent; an unknown name
  warns and falls to the default chain). Scripts could always steer routing
  by rewriting `k8s.namespace.name`; this is the sanctioned spelling. The
  marker is reserved to scripts: a copy arriving on the wire is stripped at
  first receipt on the application-facing ingest listeners — as is the
  transform drop marker, whose presence would otherwise read as an
  operator-intended drop — counted
  `kubescrape_ingest_reserved_stripped_total{key}`.
* **`r.emit_metric(name, value, labels={})`** — one observation into a
  metric **declared in `logMetrics`** (declaration is where the type,
  buckets and cardinality cap live), grouped under the item's resource.
  `name` is the metric's name AS WRITTEN in `logMetrics`, without the
  `-logs-metrics-name-prefix` the exported series carries (the prefixed
  name is accepted too, when no rule declares that name itself). A NaN or
  Inf `value`, or a negative one on a counter or summary, is refused and
  counted exactly as a rule's extracted value is — not a script error. An
  undeclared name is a script error, and so is a label named `le` on a
  histogram — a script's label names are the only ones not known before the
  agent starts, so this is where that refusal has to live (see the `le`
  callout under [Agent: log metrics](CONFIGURATION-LOGS.md#agent-log-metrics)). More than **64 labels** in one call
  is a script error too (building the label set is quadratic in the count,
  inside one call nothing can interrupt, and 64 is twice what Mimir admits by
  default). An item whose resource carries more than **1024 attributes** is
  NOT observed — a counted skip
  (`kubescrape_transform_emit_skipped_total`, with a throttled warning naming
  the metric), not a script error, because that width is usually a pushing
  sender's choice and a script error would stop the whole signal; the item
  itself is still exported. **The unit is one script RUN, not one record**,
  and a run repeats whenever a retry brings the same records back: every
  export attempt of a producer that re-offers its payload (journald, events,
  Azure diagnostics and tail-sampling decisions transform a fresh copy per
  attempt), every re-read after the tailer rewinds a file, and every
  retransmission by a pushing sender. So an `emit_metric` counter grows with
  the number of retries an outage spanned. A `logMetrics` rule over the same
  records does not: the tailer, journald, events and Azure diagnostics each
  observe a record once however often it is retried (only the ingest path
  counts per receive attempt, for rules and scripts alike). When a count must
  stay exact across collector outages, declare it as a `logMetrics` rule
  rather than emitting it from a script.
  **A graceful shutdown** exports the log metrics after the cgroup, span and
  service-graph metrics and before the agent's own `kubescrape_*` metrics, so
  two losses remain. A script that emits on self-metrics loses what it emits
  during their last export. One that emits on the log metrics themselves always
  leaves a residue, because each export of them adds observations that only the
  next one can send.

### Hooks

Four more optional sections in the same hot-reloaded file put scripts at
other decision points. Each defines its own function, and each **fails
open** — a script error degrades to "the hook did nothing" (counted in
`kubescrape_transform_errors_total{signal}`, warned throttled, the warning
naming the failing script position as `script=targets.star:3:9`), never to
data loss:

```yaml
ingest: |                  # per pushed RESOURCE, after the identity strip and
  def admit(resource):     # before enrichment. False removes it (counted in
      return resource["team"] != "banned"   # kubescrape_ingest_admission_rejected_total)
targets: |                 # per fetched scrape target, once per cycle
  def target(t):           # t.url/.path/.namespace/.pod/.labels/.source/.monitor
      if t.labels["scrape-tier"] == "none":
          t.drop()         # counted in kubescrape_transform_dropped_total{signal="targets"};
                           # the dropped URL is named at -log-level=debug
sample: |                  # the tailSampling `type: script` policy body
  def decide(trace):       # True samples, False drops, None abstains
      for s in trace.spans:
          if s.attributes["retain"] == "always": return True
      return None
parse: |                   # per line of plain sources flagged parseScript
  def parse(line):         # None = leave the line alone
      if line.startswith("<log>"):
          return {"body": line[5:], "severity_text": "warn"}
```

The admission hook is the operator's **per-sender policy** on listeners
nothing authenticates — the honest mitigation for a sender minting resources
to latch a cardinality cap, which built-in bounds can only slow. **What the
resource holds when the hook runs** is worth stating, because it is neither
the whole of what the sender wrote nor the whole of what the collector will
see. The receipt-time strip has already run, so the sender's own Kubernetes
[identity claim](CONFIGURATION-INGEST.md#agent-otlp-ingest) —
`k8s.namespace.name` and its siblings — is **gone**: a policy cannot be steered by a value
any pod may write, which is the point, since routing keys tenancy on the
first of those. Enrichment has **not** run, so the resolved identity is not
there either. A hook keyed on a namespace therefore matches nothing at all,
on purpose; key it on the lookup attribute the sender was going to be
attributed by (`container.id`, `k8s.pod.uid`), on its OTLP service triple, or
on its own descriptive attributes, as the `team` example above does. The
resource is **read-only** in `admit` — the hook judges it and nothing more — so
an assignment (`resource["k"] = v`) is a script error, which fails open: the
resource is admitted exactly as it arrived. The target
hook is full relabel-power (drop, rewrite `path`) without growing the
declarative config. A dropped target has no other symptom — it is never
fetched, so no `up` series falls to 0 — which is why the drop is counted. The sample policy plugs into the `tailSampling` policy
list as `type: script` (refused at config time if this section is missing).
`decide(trace)` sees `trace.trace_id`, `trace.span_count` and `trace.spans`,
each span exposing every field a traces-batch span reads (`name`, `kind`,
`status_code`, `status_message`, `duration_ms`, `trace_id`/`span_id`,
`attributes`, `resource`) — read-only, and without the verbs.
A later hot reload that REMOVES the section cannot be refused the same way —
the reload sees only the transforms file, never `tailSampling` — so the
policy abstains on every decision from then on (traces fall through to the
next policy, or to the default drop). That is not silent: each abstaining
decision counts `kubescrape_transform_errors_total{signal="sample"}` and a
throttled warning names the remedy (restore the section, or drop the
`type: script` policy).
The parse hook runs **only** on plain sources that opt in with
`parseScript: true` — one Starlark call per line on those sources alone.
Returning anything OTHER than a dict or `None` leaves the line unparsed too,
but it is a script bug rather than a decision: it counts
`kubescrape_transform_errors_total{signal="parse"}` and warns throttled,
naming the type that came back.

### Deliberate refusals

The following were considered and refused; they are recorded here so the next
person to want one finds the reasoning rather than an accident:

* **No per-line hook on the containerd tail path, and no per-sample hook in
  the Prometheus scraper.** Both paths are allocation-pinned (0 allocs/op,
  enforced by build-failing tests) and sized for 100k+ series and full-node
  log volume; a ~1µs Starlark call per line/sample is 5-50x the entire
  current per-item cost. Everything those hooks could do is expressible at
  the batch seam, in `logs.rules`/`metrics.pipelines`, or — for exotic plain
  files — in the opt-in per-source `parse` hook, which is per-source
  precisely so the containerd hot path never pays it.
* **No mutable cross-batch script state.** Producers re-run scripts on
  retry (that is why unmarked payloads are transformed on a copy), so
  persistent state would make every retry a correctness question. Counters
  belong in `emit_metric`, whose series live in the agent's own log-metrics
  store — but it observes once per script RUN, so it re-emits on every retry
  that re-runs the script (see `emit_metric` above); a count that must stay
  exact across outages belongs in a `logMetrics` rule, which the producers
  observe once per record.
* **No I/O, network, or clock builtins.** Hermeticity is what makes a
  hot-reloaded, operator-edited script safe to run inside the export path;
  a script that could block on the network would hold the tailer's single
  sweep goroutine.
* **`+=`/`*=` on a target that contains a call.** Bounding the `+` and `*`
  operators (they are the only amplifiers with no builtin to shadow) rewrites
  `t += x` into `t = <guard>(t, x)`, so the target appears twice and is
  evaluated twice. That is free of consequence for a name, a field
  (`r.body += " tag"`) and an index (`r.attributes["n"] += 1`, `a[i] *= 2`) —
  every read a script can perform on a host object is a pure read — but not
  for `d[f()] += 1`, where `f()` would run twice. Assign the call's result to
  a name first: `k = f()`, then `d[k] += 1`. The refusal is a config error
  naming the call's position and that spelling. Everything else about
  augmented assignment is unchanged, including the in-place list extend:
  `d["l"] += [2]` extends the list the dict already holds, exactly as starlark
  does. One difference from plain starlark, reachable only when the right-hand
  side MUTATES a container the target reads its key from: `d[a[0]] += f()`
  where `f` writes `a[0]` stores under the NEW key, because the bounded form is
  exactly the hand-written `d[a[0]] = d[a[0]] + f()` rather than starlark's
  evaluate-the-address-once `+=`.
* **The three guard identifiers (dunder-prefixed `kubescrape` names ending in
  `add`, `iadd` and `mul`) are reserved as NAMES.** The rewritten operators
  call them, and a global, def, parameter or loop variable of such a name
  resolves before the predeclared guard and would quietly unbound every `*`
  and `+` in the file. Only as a name: the same spelling used as an attribute
  selector, as a keyword-argument label, as a string literal or as a dict key
  can neither bind nor shadow, and is left alone — a fatal compile error over
  an incidental spelling would CrashLoop a fleet for nothing.
