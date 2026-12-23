# Configuration: container and file logs

[Configuration index](CONFIGURATION.md) · [Logs guide](AGENTS-LOGS.md)

- [Agent: log collection](#agent-log-collection)
- [Agent: log sources](#agent-log-sources)
- [Agent: log attributes](#agent-log-attributes)
- [Agent: log metrics](#agent-log-metrics)
- [Agent: log scrubbing (PII)](#agent-log-scrubbing)

## Agent: log collection

| Flag | Default | Description |
|---|---|---|
| `-config` | — | single YAML file holding all sections: `resourceAttributes`, `logs`, `logAttributes`, `logMetrics`, `logScrubbing`, `metrics`, `traceMetrics`, `traceSampling`, `tailSampling`, `serviceGraph`, `serviceGraphShards`, `routing`, `export` ([below](CONFIGURATION.md#unified-config-file)) |
| `-log-dir` | `/var/log/containers` | containerd log directory; the default source when the `logs` section is unset |
| `-positions-file` | — | single JSON file persisting BOTH log offsets and the journald cursor across restarts (mount a hostPath); empty disables persistence |
| `-logs-watch` | `true` | fsnotify events trigger reads and discovery; polling remains the fallback |
| `-logs-poll-interval` | `500ms` | fallback sweep interval |
| `-logs-fingerprint-bytes` | `1024` | file-head hash length used with the inode as file identity (guards against inode reuse and in-place rewrites); negative = inode only |
| `-logs-batch-size` | `1024` | flush after this many entries |
| `-logs-flush-interval` | `2s` | flush at least this often |
| `-logs-max-entry-bytes` | `1MiB` | truncate assembled entries beyond this: a line the runtime split into fragments (measured with their CRI prefixes) and a joined multi-line entry. A record that was cut, or that contains a cut line, carries `log.truncated` |
| `-logs-multiline` | `true` | join stack traces (Go, Java, .NET, Node.js, Python, Ruby, Rust, PHP, Elixir) via [multiline](https://github.com/JohanLindvall/multiline) |
| `-logs-multiline-timeout` | `1s` | flush incomplete multi-line groups after this long |
| `-enrich` | `true` | one switch for every log-producing pipeline (container logs, journald, Kubernetes events, Azure diagnostics, pushed OTLP log bodies): parse per-line metadata via [enrich](https://github.com/JohanLindvall/enrich): a timestamp in the line replaces the CRI time, an explicit level sets the severity, trace/span IDs fill the OTLP trace fields, exception/template/source-context details become record attributes. JSON, logfmt and common plain-text formats are recognized; the body is never modified, and plain-text stack traces are not duplicated into `exception.stacktrace`. Hit rates: `kubescrape_log_enriched_total{format}` in the self-metrics |
| `-logs-file-attributes` | `false` | stamp `log.file.name` (basename) and `log.file.position` (record start offset) on every record, for each file source |
| `-buffer-dir` | — | directory for a disk-backed export buffer (logs, metrics, and tail-sampled traces on the `-service-graph` tier); a collector outage spools here instead of pinning the tailer to old offsets / dropping metrics ([below](CONFIGURATION-EXPORT.md#disk-buffer)). Empty disables |
| `-buffer-max-bytes` | `1GiB` | per-signal cap on the undelivered on-disk backlog; producers back-pressure (the tailer rewinds) when full |
| `-logs-exclude-namespaces` | — | comma-separated namespaces not tailed — **always exclude the namespace of your collector** to avoid feedback loops. **Exact names, not globs**: `monitoring-*` matches nothing (a log source's `namespaces`/`excludeNamespaces` are the glob-capable settings) |
| `-logs-rate-limit` | `0` | per-file line rate limit (lines/second, token bucket; 0 disables). An exhausted file is **paused** — reading stops until tokens refill, the backlog stays on disk, nothing is lost (rotation drains bypass the limiter) |
| `-logs-rate-burst` | `0` | token bucket size (`0` = 2× the rate). A line spends one **whole** token and the bucket never holds more than the burst, so a burst you pass below 1 could never admit a line — it is **refused at startup**, `-check-config` included. A bucket *derived* below 1 (a rate under 0.5 lines/s) is not refused: the rate you passed is delivered exactly, the tailer floors only the bucket at 1 (refill unchanged), and startup warns that it did |
| `-logs-rate-drop` | `false` | discard lines over the limit instead of pausing (lossy; counted in `kubescrape_log_rate_limited_total{action="drop"}`) |
| `-logs-unknown-files` | `auto` | where a file with no checkpoint entry starts at startup: `end` (skip as pre-existing history), `start` (read whole), `auto` (start when the checkpoint store already has entries — the file appeared while the agent was down; end on a first-ever run). `auto`/`start` mean adding a new log source ingests those files' existing content |
| `-logs-idle-close` | `0` | close a fully-caught-up file's fd after this much inactivity (`0` = never). Bounds steady-state fds at one per *active* file rather than one per tracked file — but the open fd is the only handle to a rotated-away or deleted file's remaining bytes, so enabling this **forfeits the zero-loss guarantee** for the tail of a dying file. Set it only where a node tracks thousands of log files |
| `-logs-metrics-interval` | `30s` | export interval for the `logMetrics` metrics ([below](#agent-log-metrics)); must be positive (a non-positive one would observe every line and never export — removing the section is off) |
| `-logs-metrics-max-bytes` | `3145728` (3 MiB) | export log-derived metrics in chunks below this many bytes (0 = one payload). Integer bytes only — human-format sizes like `3MiB` are not parsed (and the chart's `agent.logsMetrics.maxBytes` refuses them at template time) |
| `-logs-metrics-name-prefix` | — | prefix prepended to every log-derived metric name |

Delivery is at-least-once: offsets are committed only after the collector
acknowledged the batch and never past lines still buffered in the multiline
pipeline; on a transient export failure the files rewind to the committed
offset. Rotation handling (rename, copytruncate — including same-size rewrites
— deletion) is automatic.

There is exactly one path where the tailer gives up on data. A batch the
collector rejects **definitively** — a malformed payload, an unimplemented
endpoint, a body over the receiver's limit — cannot be fixed by retrying, and
one sweep goroutine serves every file on the node, so retrying it forever would
freeze all log shipping there, pin the file descriptor against logrotate, and
lose the whole backlog when the file eventually rotates away. Instead the batch
is dropped, the offsets advance, and the loss is counted in
`kubescrape_log_permanent_dropped_total` alongside an `ERROR` log line.
**Any nonzero rate on that counter is dropped logs and is worth an alert**; it
is the only loss the tailer decides on itself (`kubescrape_log_export_failures_total`
counts rewinds, which lose nothing). With `-buffer-dir` set the tailer's export
returns the *enqueue* verdict rather than the collector's, so this counter then
moves only for a batch larger than the whole buffer cap and the collector's own
permanent rejections land on `kubescrape_buffer_dropped_batches_total{signal="logs"}`
instead — alert on that one for the buffered chain, and read
`kubescrape_buffer_dropped_records_total{signal="logs"}` beside it for the size
of the loss. The paths that drop WHOLE BATCHES — the disk buffer, journald,
events and Azure diagnostics — each publish that pair, a
`…_dropped_batches_total` beside a `…_dropped_records_total` (for example
`kubescrape_journal_dropped_batches_total` and
`kubescrape_journal_dropped_records_total`): the batch counter says a loss
happened, the records counter says how much, and a batch is anywhere from one
record to a thousand. `kubescrape_log_permanent_dropped_total` has no batch
sibling because it already counts records, and the drop counters that count
single items (rule drops, oversized lines, span and sample caps) need none.

A file whose container metadata cannot be resolved is retried on an
exponential backoff (2s doubling to a 1m cap, each delay jittered up to +25%)
rather than on a flat interval: the lookup blocks server-side for the whole
`-metadata-wait` on the single sweep goroutine, so a short flat retry lets a
handful of unresolvable files starve every other file on the node, and an
unjittered one puts every agent in the fleet on the same schedule — turning a
metadata-service rollout into a synchronised recovery burst. Nothing is read
from a file until it resolves, so nothing is lost meanwhile.

Backlog is observable per node — `kubescrape_log_lag_bytes` (the total across
tracked files) and `kubescrape_log_lag_max_bytes` (the largest single file's) in
the self-metrics — and per file on
`GET /debug/tailer` (path, container, read/committed offsets, lag,
rate-limited flag, and — for a pod whose `kubescrape.io/logs` annotation
failed to parse — the error as `podConfigError`, with the aggregate on
`kubescrape_log_pod_config_invalid_total`; refreshed ~10s, largest lag
first).

## Agent: log sources

By default the agent tails containerd container logs under `-log-dir`. The
`logs` section instead declares **sources** — arbitrary files selected by
globs, each either containerd (CRI parsing + pod metadata) or plain (static
resource attributes). All sources use the identical rotation, offset-checkpoint
and cross-rotation multi-line machinery.

```yaml
logs:
  sources:
    - name: containers          # keep tailing container logs
      include: ["/var/log/containers/*.log"]
      containerd: true
    - name: host                # plus arbitrary host logs
      include: ["/var/log/**/*.log"]     # ** matches any depth (doublestar)
      # /var/log/pods/** is REQUIRED beside a ** include over /var/log: the
      # /var/log/containers symlinks point into it and discovery de-duplicates
      # by path, not inode, so without it every container is tailed twice, as
      # raw unattributed CRI lines, past -logs-exclude-namespaces (which, like
      # excludeNamespaces, applies to containerd sources only).
      exclude: ["/var/log/containers/*.log", "/var/log/pods/**", "/var/log/azure/*.log"]
      multiline: true           # optional per-source override
      attributes:               # resource attributes for these (non-containerd) files
        service.name: host-syslog
        log.source: host
```

Per source: `include`/`exclude` are doublestar globs (`**` supported);
`containerd` selects CRI handling (filename → container ID → metadata → CRI
format) versus plain files; `attributes` are static resource attributes stamped
on plain-file records (node attributes from the resource-attribute builder are
added too, and `service.name` defaults to the source `name`); `multiline`
overrides `-logs-multiline` for that source. A file is claimed by the first
source that matches it. Container logs keep working because the default
(no-config) behavior is exactly one containerd source over `-log-dir`.

Per-source options:

- `namespaces` / `excludeNamespaces` (containerd sources) restrict collection
  by the pod's namespace, as `path.Match` globs; the denylist wins. They are
  read from the **CRI filename at discovery**, so a non-matching file is never
  opened, tracked or read:

  ```yaml
  logs:
    sources:
      - name: containers
        include: ["/var/log/containers/*.log"]
        containerd: true
        namespaces: ["team-*", "prod"]      # empty = all
        excludeNamespaces: ["team-scratch"]
  ```

- `selector` (containerd sources) restricts collection to pods whose **labels**
  match every `key: value`. Labels are only known once metadata resolves, so
  this is applied there — the file is tracked, but no data is ever read from it:

  ```yaml
        selector: {logging: "true"}
  ```

  Prefer both over a `logs.rules` drop for cost control: a rule saves egress
  but only after paying the read, parse and enrich; these skip the work.

- `ignoreOlder` skips files whose **mtime** is older than a Go duration, so a
  source pointed at a directory of retained history reads only what is recent.
  Like the namespace filters it applies at discovery — an ignored file is never
  opened, tracked or read:

  ```yaml
        ignoreOlder: 24h                    # unset/0 = read every matched file
  ```

  A file already being tailed, or one carrying a stored offset, is **never**
  ignored however stale it looks: dropping it would abandon the bytes it has
  not shipped and re-ingest the whole file if it were appended to again.

**Every discovery-time selection is reported**, which is what turns "logs are
missing from namespace X" from a guess into a query:
`kubescrape_log_files_skipped_total{reason}` counts a declined file ONCE per
file (never once per discovery pass — the decisions are re-taken every ~2s and
on every fsnotify event), with a Debug line naming the path. The reasons are
`source_exclude`, `excluded_namespace`, `namespace_not_selected`,
`unparseable_name`, `too_old`, `non_regular` and `stat_error` — the last being
a genuine collection failure (an EACCES or EIO on a listed path) rather than a
selection. A file a LATER source claims is not counted at all, so `namespaces`
routing stays silent.

Its sibling is `kubescrape_log_files_unresolved`, the one state in the tailer
where a file is tracked, nothing is read from it, and nothing is lost: its
container metadata has not resolved yet. It is counted by
`kubescrape_log_files`, moves no byte counter, and returns to 0 on resolve — so
any nonzero value is a CURRENT condition. After two minutes the agent warns
naming the oldest waiting file, re-stating every five minutes. If the sweep ran
out of its shared resolve budget it did not even ISSUE the lookups, which
`kubescrape_metadata_requests_total` therefore cannot show:
`kubescrape_log_metadata_budget_exhausted_total` (once per sweep) is the only
signal for that.

- `compressed` reads matched files as gzip, decompressing on the fly (files
  ending in `.gz` are detected automatically). Compressed files are treated as
  **archives** — read once to completion, not tailed — so, unlike plain
  tailing, pre-existing ones *are* ingested; scope `include` to avoid re-reading
  unwanted history. A partially-read archive resumes correctly across a restart.
  One that is still being written is read as it grows; if it stops growing
  unfinished for two minutes, or is deleted or replaced first, its missing
  remainder is counted in `kubescrape_log_archive_errors_total`. An
  abandoned one is counted again after an agent restart.

- `pathAttributes` (plain sources) derives **per-file** resource attributes
  from the file's path — a build agent's diagnostic tree encodes job identity
  in directory names, and nothing on the line carries it (Promtail's `regex`
  stage over `filename`). Rules are evaluated once per file at resolve time,
  in order; each rule's regexp matches unanchored against the full path, a
  non-matching rule contributes nothing, and captures win over the source's
  static `attributes`:

  ```yaml
  logs:
    sources:
      - name: azdo-diag
        include: ["/var/log/host/azdo-diag/**/*.log"]
        pathAttributes:
          # Named capture groups become attributes keyed by their own name…
          - regexp: '/azdo-diag/(?P<azdo_agent>[^/]+)/'
          # …or map captures explicitly (dotted keys, numbered groups):
          - regexp: '/buildlogs/(?P<tl>[^/]+)/(.+)\.log$'
            attributes:
              azdo.timeline.id: tl
              azdo.display.name: "2"
  ```

  A bad regexp, a reference to a capture group that does not exist, or a rule
  that can produce nothing fails startup (`-check-config` catches it), and the
  section is **refused on containerd sources** — their path encodes pod
  identity that already arrives as metadata.

- `parseScript: true` (plain sources) runs the transforms file's `parse:`
  [hook](CONFIGURATION-EXPORT.md#hooks) on every line of the source, before scrubbing and the rest
  of the chain — for exotic formats no declarative rule can read. Like
  `pathAttributes` it is **refused on containerd sources**, whose per-line
  budget is allocation-pinned; the hook costs one Starlark call per line on
  the sources that opt in, and only there. With no hook loaded — no
  `-transforms-file`, or one without a `parse:` section — the source ships
  every line unparsed, and `-check-config` and every start with `-logs` warn,
  naming the source (a warning rather than a refusal: the section hot-reloads).

Caveat: a blank line inside a plain file is dropped, so multi-line formats that
rely on a blank separator (Go panics) do not join for plain files;
indentation-based traces (Python, Java, .NET) join normally.

### Log rules (drop / keep / sample)

The `logs` section's `rules` list filters exported records: ordered
first-match-wins, no match keeps. Selectors use the **same DSL and key
resolution as the `logMetrics` `match`/`matchRegexp`** — keys resolve against
the record's attributes (line-derived + enriched) and the file's resource
attributes, with the line's own JSON/logfmt fields as fallback; `__line__`
matches the whole raw body and `__severity__` the enriched severity text
(lowercased) — so "drop debug logs" needs no per-app parsing config.

Both synthetic keys are resolved BEFORE the line-field fallback and are never
looked for as line fields themselves. That matters for `__severity__`: a
record can legitimately have no severity at all (a plain, non-containerd
source, or a `-ingest` push that sets neither `severityText` nor a
severity number), and if the key fell through to the line, a workload writing
`{"__severity__":"error"}` in its own JSON could satisfy — or dodge — an
operator's rule from data it controls.

Selector escaping: `matchRegexp` values are **RE2 patterns passed to the
engine verbatim** — backslash is the regex escape, so `\d` is a digit class
and `\\` a literal backslash, exactly as in any Go regex. `match` values are
compared literally; a literal backslash or double quote may be spelled `\\`
or `\"` (one left-to-right pass; any other character after a backslash is
taken verbatim). The label half of a selector must be non-empty, and the
negated form is spelled `label!=value`:

```yaml
logs:
  rules:
    - action: keep                       # exceptions go before the drop they pierce
      matchRegexp: ["__line__=(ERROR|FATAL)"]
    - action: drop
      match: ["__severity__=debug"]
    - action: drop                       # noisy access logs from one namespace
      match: ["k8s.namespace.name=ingress"]
      matchRegexp: ["__line__=GET /healthz"]
    - action: keep                       # keep 10% of a chatty matcher
      matchRegexp: ["__line__=cache (hit|miss)"]
      sample: 0.1                        # deterministic: the first matching line, then every 10th
```

Rules run **after** enrichment (so severity is matchable) and **after**
`logMetrics` (so metrics still count every line — e.g. count errors while
dropping them). Dropped records advance offsets exactly like exported ones and
are counted in `kubescrape_log_rules_dropped_total`. `sample` is only valid on
keep rules; a matching line beyond the sampled fraction is dropped. The
fraction is kept **exactly** and spread evenly (`0.75` keeps three of every four
matching lines, `0.4` two of every five), deterministically, counting the
lines each rule matched. **Upgrade note:** it used to mean "every `round(1/sample)`-th line",
which is exact only for reciprocals — `0.75` and `0.9` kept everything, `0.6`
kept half, `0.4` a third. Reciprocals (`0.5`, `0.25`, `0.1`, …) keep the same
lines as before; any other value now keeps the fraction it names.

The same chain applies to **journald** entries (as does `logMetrics`), with the
same ordering: metrics observe every entry, the rules run after enrichment, and
a dropped entry still advances the journal cursor.

> **Known limitation — `__severity__` on journald entries spans two
> vocabularies.** journald stamps the *syslog* word (priority 4 is `warning`,
> 3 `err`, 2 `crit`), while enrichment overwrites the severity text with its own
> word (`warn`, `error`, `fatal`) whenever it parses a level out of the **body**.
> So one priority reaches the rules under either spelling depending on whether
> that particular line happened to be parseable, and `drop __severity__=warn`
> applies to only the parseable half of priority 4. Verified on a live journal:
> with `__severity__=warning` a plain priority-4 line is dropped while one whose
> body says `level=warn` is delivered, and with `__severity__=warn` it is the
> other way round.
>
> **Spell around it with a regex selector**, which selects both halves:
> `{action: drop, matchRegexp: ["__severity__=^(warn|warning)$"]}`. The selector
> language has no `=~` operator — a regex is `key=re` placed in the
> `matchRegexp` list — so a Prometheus-style `__severity__=~^(warn|warning)$`
> loads without an error and matches nothing (in `match` it is a literal value,
> in `matchRegexp` a regex that must begin with `~`). The exported
> `severityNumber` is unaffected and is the reliable thing to alert on (both
> spellings export 13).
>
> This is not fixed by canonicalising the key onto one vocabulary, and that is
> a deliberate decision rather than an oversight: canonicalising un-matches
> every other spelling silently, and the **negated** form inverts —
> `{action: drop, match: ["__severity__!=err"]}`, meaning "ship only priority-3
> entries", would stop matching on any record and drop the node's whole journal.
> Fixing it honestly means canonicalising *both* sides of the comparison, which
> the exact-selector DSL does not do and a regex selector could not do at all.

### Per-workload log config (pod annotation)

A workload can declare its own log handling in the `kubescrape.io/logs` pod
annotation — one JSON object, no agent config change or restart needed:

```yaml
metadata:
  annotations:
    kubescrape.io/logs: |
      {"exclude": false, "multiline": true, "serviceName": "checkout",
       "attributes": {"team": "payments"},
       "rules": [{"action": "drop", "matchRegexp": ["level=debug"]}]}
```

| Key | Meaning |
|---|---|
| `exclude` | skip this pod's log files entirely (like an excluded namespace, but self-service) |
| `multiline` | override the source's stack-trace joining for this pod |
| `serviceName` | override the derived `service.name` resource attribute (still subject to `resourceAttributes` `enable`/`disable`) |
| `attributes` | extra resource attributes (overwriting — the workload is authoritative about itself — but still subject to `resourceAttributes` `enable`/`disable`: the operator's filter has the last word over what a tenant annotates). The workload is authoritative about its own *description*, never its *identity*: a key naming resolved Kubernetes identity (`k8s.namespace.name`, `k8s.pod.name`/`uid`/`ip`, `k8s.container.name`, `k8s.node.name`, `container.id`/`name`, `service.namespace`, `service.instance.id`) or one of kubescrape's own plumbing markers (`kubescrape.route`, the transform drop marker) is **refused** — the rest of the map still applies — with a warning naming the file and key, counted in `kubescrape_log_pod_attrs_refused_total{key}`. Routing keys tenancy on `k8s.namespace.name` and honours `kubescrape.route` ahead of its namespace globs, so either would let anyone who can annotate a pod send its logs to another tenant's destination. `serviceName` is not vetted: `service.name` is descriptive, and renaming the workload's own series is what this key is for |
| `rules` | keep/drop/sample rules (same shape as `logs.rules`), evaluated **before** the global chain: a pod-rule drop is final, a pod-rule keep still passes through the global rules |

The annotation arrives through the metadata resolution every container log
file already performs and is parsed once per file. A malformed annotation is
warned about and ignored — it must never lose logs.

**Keep the value under 8 KiB.** The metadata service serves no annotation value
over 8 KiB (`kubemeta.MaxAnnotationValueBytes` — see the pod-document ceilings
under [Scrape annotations](CONFIGURATION-METADATA.md#scrape-annotations)), and it omits such a value
**whole**, so the agent receives the pod with no `kubescrape.io/logs` at all.
The agent treats that exactly like a malformed annotation rather than as "no
config": logs keep flowing under the source defaults — so an `exclude` or a drop
rule in an oversized annotation is **not** applied — and the refusal is warned,
counted in `kubescrape_log_pod_config_invalid_total` and shown as
`podConfigError` on the agent's `GET /debug/tailer`. The pod's own
`kubescrape.io/annotations-omitted` annotation names the key too. The bounds on
the annotation's contents (16 rules, 16 selectors per rule, 512-byte patterns)
are the agent's; the 8 KiB is the transport's, and it binds first on an
annotation carrying many attributes or long patterns.

## Agent: log attributes

The `logAttributes` section lifts configured keys out of each structured log
line (JSON or logfmt) onto the exported record. It applies to every log
producer — `-logs`, `-journald`, `-events`, `-azure-diagnostics` — and, for the
`target: log` half, to logs pushed to `-ingest` as well.

The ingest exception is deliberate rather than an omission. A producer applies
a `target: resource`/`scope` lift by GROUPING records into a `ResourceLogs` (or
a `ScopeLogs`) that carries the lifted value; an ingested record already lives
in the SENDER's grouping, so writing there would stamp one record's value onto
every other record beside it.

The two unwritten halves then part ways, and the difference is worth knowing
before you configure one. A `target: resource` lift still RESOLVES on the ingest
path — a `logs.rules` key or a `logMetrics` label naming it selects identically
whether the line was tailed or pushed, which is where the divergence was
actually visible — it is simply not written onto the shared resource (nor,
therefore, onto the resource of a log-derived metric). The one exception is a
lift into a resolved-identity attribute (`k8s.namespace.name` and friends, which
`-check-config` warns about): those keys answer from the resource first, and on
a tailed line the lift has overwritten the resource while on a pushed one it has
not. So a rule on `k8s.namespace.name` sees the LIFTED value for a tailed line
and the namespace the sender was RESOLVED to for a pushed one; the lifted value
answers there only when the sender could not be resolved. A
`target: scope` lift is DROPPED on the ingest path: it is neither written nor
resolvable, so on a pushed line it has no effect at all. (Scope lifts resolve
for rules and metric labels on NO path — no producer offers them to the
resolver either — so what ingest loses is the stamping a tailed line gets.)

```yaml
logAttributes:
  rules:
    - key: tenant             # JSON/logfmt key; dotted keys descend into JSON
      attribute: tenant.id    # exported name (defaults to key)
      target: resource        # resource | scope | log (default log)
    - key: http.status_code   # nested JSON path a.b.c
      target: log
```

`-check-config` warns when a rule lifts a line value into one of kubescrape's
own keys, and the warning follows where each key is HONOURED rather than
naming a fixed target. A `target: resource` lift of a resolved-identity
attribute (`k8s.namespace.name` and friends) is reported because the resource
is what keys tenancy routing and series identity — the same keys the
pod-annotation path refuses and the ingest receivers strip. The plumbing
markers split the other way: `kubescrape.route` is honoured on a RESOURCE (the
router reads it ahead of the namespace globs, so the line would choose its own
destination and that route's tenant headers), while the transform **drop
marker** (`transform.DropMarker`) is
honoured on the log RECORD — `logAttributes`' default target — where an active
`logs:` script's post-script prune deletes every record carrying it and charges
it to `kubescrape_transform_dropped_total{signal="logs"}` as an
operator-intended drop. On the other placement each is inert, and the warning
says so rather than asserting a consequence that does not exist there.

JSON is scanned once for all rule paths with the
[lightning](https://github.com/JohanLindvall/lightning) toolkit; logfmt uses
the [logfmt](https://github.com/JohanLindvall/logfmt) reader. Values keep their
JSON type (integers → int, fractional → double, booleans → bool). Because
resource and scope attributes decide an OTLP record's grouping, records whose
line-derived resource/scope attributes differ are split into separate
`ResourceLogs`/`ScopeLogs`.

## Agent: log metrics

The `logMetrics` section distills log lines into metrics exported over OTLP,
instead of (or alongside) shipping the lines. Only the configured metrics are
exported. Runtime knobs are the `-logs-metrics-interval`,
`-logs-metrics-max-bytes` and `-logs-metrics-name-prefix` flags.

```yaml
logMetrics:
  metrics:
    - name: http_requests_total
      type: counter                 # counter (default) | gauge | histogram | summary
      value: "1"                    # numeric field to observe, or "1" to count lines
      match: ["level=info"]         # exact selectors (key=value / key!=value)
      matchRegexp: ["msg=^request"] # regex selectors on the value
      labels:                       # → data-point attributes (label DSL, see below)
        - status=$http_status       # passthrough: label status = field http_status
        - class=$http_status(_xx)   # mask: 503 → 5xx (keep chars where pattern is _)
        - path=$path/[0-9]+/:id/    # regex replace: /pattern/replacement/
        - method                    # bare key: label method = field method
        - env=prod                  # literal value
      resourceLabels:               # → resource attributes (same DSL)
        - tenant=$tenant
      maxCardinality: 5000          # cap on unique SERIES — (resource, label-set) pairs, not label sets
                                    # alone (unset = default 10000, also the hard cap). The log line's
                                    # resource attributes are part of a series' identity, and ONE set is
                                    # shared by every pod on the node, so a rule matching N pods divides
                                    # this pool among them. A histogram is one stored sample per series
                                    # (its buckets ride along), and maxCardinality x buckets > 150000 is
                                    # refused at startup.
      maxAge: 1h                    # expire idle series (default/cap 24h)
      labelPrefix: ""               # optional prefix on every label name
    - name: request_duration_seconds
      type: histogram
      value: duration_s
      buckets: [0.1, 0.5, 1, 5]      # a histogram may NOT set a label named `le`
      match: ["msg=request completed"]
    - name: goroutine_panics_total  # __line__ = the whole raw line
      type: counter
      value: "1"
      matchRegexp: ["__line__=^panic:"]
    - name: slow_request_seconds_total
      type: counter
      valueRegexp: 'took ([0-9.]+)s' # capture the value from an unstructured line
      matchRegexp: ["__line__=slow request"]
    - name: open_connections
      type: gauge
      action: inc                   # set (default) | inc | dec | add | sub | min | max | avg | sum | count
      match: ["event=connect"]
```

Value, selector and label keys resolve against the record's enriched and
resource attributes (k8s metadata) first, then straight from the log line's own
JSON/logfmt fields (dotted keys descend into nested JSON) — so a metric can read
any field of the line without a separate `logAttributes` rule. Additional knobs:

- **Resource vs data-point attributes** — the log line's own resource attributes
  (the pod's k8s identity, plus the derived `service.namespace` /
  `service.instance.id`) become the metric's OTLP **resource**, so metrics group
  per-pod like scraped metrics (Mimir `job`/`instance`/`target_info`). The
  metric's `labels` are **data-point** attributes. `resourceLabels` lifts a
  log-derived label onto the resource instead (same DSL as `labels`).
- **`__line__`** is a synthetic selector/label key holding the whole raw line,
  for filtering on line contents (e.g. `matchRegexp: ["__line__=^panic:"]`).
- **`valueRegexp`** extracts the observed value from the raw line via a regex
  capture group (group 1, or the whole match); mutually exclusive with `value`.
  A line that does not match is skipped.
- **`action`** (gauge only): `set` (default, last value wins), `inc`/`dec`
  (±1 per matching line, no value needed), `add`/`sub` (±the observed value),
  or a windowed aggregation over the values seen in a window: `min`, `max`,
  `avg`, `sum`, `count` (matching lines, no value needed). An
  aggregation emits its value on every export and keeps emitting it while no new
  value arrives; the first value after an export starts a fresh window (so `avg`
  is a per-window mean). The action set is deliberately closed: statistics
  derivable from these (stddev, range, …) belong in backend recording rules,
  which re-aggregate freely across windows.

`histogram` exports cumulative OTLP histograms; `summary` carries a running
count and sum (no quantiles); `counter` emits a monotonic sum (with synthetic
zero baseline points). Rules sharing a `name` share one underlying series (and
must agree on type/action).

> **A NEGATIVE value is refused on `counter` and `summary`.** Those two export a
> monotonic cumulative stream — a counter is an OTLP Sum with
> `IsMonotonic(true)`, and a summary's sum reaches Prometheus as the
> counter-typed `<name>_sum` — whose `StartTimestamp` only moves when the stream
> is (re)admitted. Folding a decrease in would ship a drop on an unchanged start
> stamp, which is a counter reset kubescrape never declared: `rate()` and
> `increase()` read it as one and add the whole new value on top of everything
> already counted, permanently inflating the rate. The value comes from a
> `value`/`valueRegexp` over log content the workload writes, so this is a
> misconfiguration a tenant can trigger at will; it is refused rather than
> admitted, counted on
> `kubescrape_log_metrics_dropped_negative_total`, and named by a
> throttled WARN carrying the metric and the offending value. A signed quantity
> belongs on `gauge` (with an `add`/`sub` action, or a `min`/`max`/`avg`/`sum`
> window) or on a `histogram` whose `buckets` cover it — neither is monotonic,
> and both take negatives unchanged. A non-finite value (`NaN`, `Inf`) is
> refused on every type, and counted separately on
> `kubescrape_log_metrics_dropped_nan_total`.

> **A histogram may not set a label named `le`, through `labels` OR
> `resourceLabels`.** It is refused at startup, naming the rule AND which of the
> two lists carried it. `le` is the bucket-bound label a Prometheus consumer
> generates from the histogram's own buckets, so setting it as a dimension
> would split one distribution into a separate series per value — each still
> rendering a full set of buckets — and collide with the generated label
> downstream. Both lists, because both fold into the identical series key: a
> `resourceLabels` `le` splits the distribution exactly the same way, and being
> a resource attribute it is the one that most surely meets the generated label
> downstream, since promoting resource attributes onto data points is the whole
> reason to lift a label onto the resource. The same refusal applies to a
> `labelPrefix` that composes to `le` in either list, and to `emit_metric()` in
> a transform script (an error there, since a script's label names are only
> known at runtime). On any other metric type `le` is an ordinary label and
> stays legal.

## Agent: log scrubbing

The `logScrubbing` section redacts sensitive values from log **bodies** on
the agent, so secrets never leave the node. It applies to every log
producer — the tailer, journald, Kubernetes events and Azure diagnostics
(whose `resultDescription` attribute, the one copied from free text, is
scrubbed too) — and to OTLP-ingest log bodies, and runs **before** anything
copies from the body — enrichment, `logAttributes`, log metrics and the
export itself all see the redacted line.

```yaml
logScrubbing:
  builtin: [defaults, email]     # named built-ins; "defaults" expands to the
                                 # low-false-positive set
  rules:                         # user regexes, applied after the built-ins
    - name: session-id
      regexp: 'session=[0-9a-f]{32}'
      replacement: 'session=[REDACTED]'   # $1-style refs work; default [REDACTED]
```

Built-in patterns: `bearer`, `basic-auth`, `secret-kv` (api_key / secret /
password / passwd / pwd / token / access_key key-value pairs), `aws-key`,
`private-key`, `url-userinfo` (the password half of a `scheme://user:password@host`
connection string, which reaches logs through dial-failure messages and
config dumps where no key=value shape exists) — all six = `defaults` — plus
the opt-in-by-name `email` and `credit-card` (they redact legitimate content
too often to be defaults).

Built-ins run in the order listed, except that `private-key`, when selected,
always runs first: another pattern could otherwise redact part of the PEM
header and leave the key body in the line. An unquoted `SECRET_KEY=<PEM>`
therefore counts under both `private-key`
and `secret-kv`.

`secret-kv` keeps the key and separator so the line stays readable, and
redacts a QUOTED value to its closing quote, so a passphrase containing
spaces or commas does not survive as a tail. That includes a quote ESCAPED
inside it (`{"password":"he said \"hi\" ok"}` goes whole) and the
escaped-quote spelling a payload stringified into a JSON field takes
(`{"msg":"password=\"hunter2\" tail"}`). The separators are `:`, `=`, `:=`, `=>` and `==`. A quoted
value may also stand inside `(` or `Some(`, and a list of strings collapses to
one element, so `{"X-Auth-Token":["a","b"]}` becomes
`{"X-Auth-Token":["[REDACTED]"]}` and stays valid JSON. Inside a JSON string the
list may be pretty-printed, with its line breaks written as `\n`. A list of
numbers or bare words goes whole, like a bare number: `{"token":[1234,5678]}`
becomes `{"token":[REDACTED]}`, and so does an empty list.

These shapes are **not** fully redacted in text lines. The line can say
`[REDACTED]` and still carry the rest of the secret:

| Shape | Example | What you can do |
|---|---|---|
| Unquoted value with a space, a quote or one of `&` `,` `;` `}` `]` `)` | `password=correct horse`, `password={noop}hunter2` | Quote the value |
| Nested object, object in a list, or nested list | `{"secret":{"data":"hunter2"}}`, `{"token":[{"v":"hunter2"}]}`, `{"token":[[1,2],[3]]}` | Add a rule, or do not log it |
| List that mixes strings with other values or quote kinds | `["a", b]`, `['a', "b"]` | Add a rule, or quote every element the same way |
| Quoted value after any other prefix | `password=b'hunter2'`, `password: Ok("hunter2")` | Add a rule, or log the plain string |
| YAML block value | `password: \|` with the value on the next line | Write the value quoted on the key's line; the next line is usually a separate record |
| More than one level of escaping | `{\\\"password\\\":\\\"hunter2\\\"}` | Add a rule, or stringify once |

A rule runs after the built-ins, so write it for the line they leave behind. The
shapes are pinned by `TestKnownPartialRedactions`.

`url-userinfo` redacts to the LAST `@` in the token, so a DSN password
containing one (`svc:p@ss@db-1`) goes whole.

In a **structured** OTLP log body (a map or a list) the key decides. With
`secret-kv` enabled, a key the pattern recognises replaces its whole value with
`[REDACTED]`: a string with whatever spaces or delimiters it holds, a number, a
boolean, bytes, and each such element of a list. The redaction counts under
`secret-kv`, also when another pattern would have matched the value. Harmless
text goes too (`token: expired for user bob`), while keys such as `secretName`
and `token_count` are left alone. Not covered:

* **Nested maps under a secret key**, in a list or not. A map is judged by its
  own keys, so `secret: {value: hunter2}` is forwarded unchanged and
  `secret: {password: hunter2}` is redacted.
* **OTLP attributes** — resource, scope and log record attributes that a sender
  pushes. Scrubbing covers bodies only.

The opposite direction is accepted, deliberately — over-redaction is far safer
than under-redaction in a compliance control, though it is not free, since
scrubbing runs before every downstream extraction. Five shapes lose more than
the secret:

* **A quoted keyword followed by `:` or `=`** is, to RE2, indistinguishable
  from an assignment, so prose written that way loses its next token:
  `{"msg":"unknown field \"token\": ignoring"}` redacts `ignoring`. The damage
  is bounded to one token (the unquoted value class stops at the first
  delimiter), and a quoted keyword with NO assignment after it
  (`missing key \"api_key\" in config`) is untouched.
* **An unpaired backslash immediately before a closing quote** (malformed
  JSON) reads as an escape, so the quoted value runs on to the next quote and
  takes the field separator with it: `{"password":"a\","user":"bob"}` becomes
  `{"password":"[REDACTED]"user":"bob"}`.
* **A `value` suffix after a keyword** is a credential spelling
  (`secretValue=`, `TOKEN_VALUE=`), so an AWS SDK line naming the call
  `GetSecretValue: arn=…` loses the ARN — which names a secret rather than
  containing one.
* **A PEM private-key header with no END marker** is redacted to the end of the
  record, so with `private-key` running first the fields after a truncated key
  in a quoted value are lost:
  `{"password":"-----BEGIN PRIVATE KEY----- bad header","msg":"kept"}` becomes
  `{"password":"[REDACTED]`.
* **An assignment that ends its string**, with or without an opening `(` or
  `[`, runs into the next field: `{"msg":"parse token: (","user":"bob"}` becomes
  `{"msg":"parse token: ("[REDACTED]"user":"bob"}`.

Each is pinned by a test (`TestKnownOverRedactionsAreAccepted`,
`TestSecretValueSuffixOverReachesOnSDKCallNames`), so a future change to the
pattern re-opens the decision instead of silently widening it.

Every built-in carries a cheap prefilter, so the no-match hot path is a scan or
two and zero allocations — and `secret-kv`'s checks the assignment SHAPE, not
just the keyword, because a line admitted to the regex pays for the whole record
(100 ms for a 1 MiB line, on the single goroutine that tails every file on the
node). Redactions count into `kubescrape_log_scrubbed_total{pattern}`. An unknown builtin name, an
invalid regex, or a config with no patterns at all fails startup — a
scrubber that silently skips a pattern is a compliance bug.
