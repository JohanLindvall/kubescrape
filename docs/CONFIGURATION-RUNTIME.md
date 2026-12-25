# Configuration: build, runtime and logging

[Configuration index](CONFIGURATION.md) · [Development guide](AGENTS-DEVELOPMENT.md)

- [Toolchain and build floor](#toolchain-and-build-floor)
- [Build variants (optional pipelines)](#build-variants-optional-pipelines)
- [Runtime memory and CPU (GOMEMLIMIT, GOMAXPROCS)](#runtime-memory-and-cpu-gomemlimit-gomaxprocs)
- [Agent shutdown and the termination grace period](#agent-shutdown-and-the-termination-grace-period)
- [Logging](#logging)

## Toolchain and build floor

**Building kubescrape needs the Go version in [go.mod](../go.mod) or newer.**
Nothing in the source needs that language version — it is a **security
and CI-parity floor**. It was first raised (to 1.26.6) because `govulncheck` at
`go 1.26.3` reported ten reachable standard-library advisories, six of them
with no earlier fix:

| Advisory | Package | Reached from |
|---|---|---|
| [GO-2026-6218](https://pkg.go.dev/vuln/GO-2026-6218) | `net/url` — quadratic path resolution | every `metaclient` fetch (`http.Client.Do`) |
| [GO-2026-6090](https://pkg.go.dev/vuln/GO-2026-6090) | `crypto/tls` — unbounded post-handshake messages | every TLS listener and dialer, including the unauthenticated ingest ports |
| [GO-2026-6089](https://pkg.go.dev/vuln/GO-2026-6089) | `net/http` — `ReadHeaderTimeout` not applied on the h2c check | every `http.Server` this repo starts |
| [GO-2026-5972](https://pkg.go.dev/vuln/GO-2026-5972) | `encoding/asn1` — recursion depth | `otlpexport`'s mTLS `LoadX509KeyPair` |
| [GO-2026-5026](https://pkg.go.dev/vuln/GO-2026-5026) | `x/net/idna` vendored into `net/http` — Punycode acceptance | `metaclient`, the scraper's per-target clients |
| [GO-2026-6091](https://pkg.go.dev/vuln/GO-2026-6091) | `html/template` | only `hack/nhexporter`, the e2e fixture — not a shipped binary |

The other four (`GO-2026-5856`, `GO-2026-5039`, `GO-2026-5038`,
`GO-2026-5037`) were fixed in 1.26.4/1.26.5. Go 1.27.0 carried all ten fixes.
The 2026-10-23 scan found twelve subsequent reachable advisories on 1.27.1:

| Advisory | Package | Reached from |
|---|---|---|
| [GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809) | `crypto/x509` — compromised intermediate certificates | TLS certificate verification |
| [GO-2026-6617](https://pkg.go.dev/vuln/GO-2026-6617), [GO-2026-6612](https://pkg.go.dev/vuln/GO-2026-6612), [GO-2026-6611](https://pkg.go.dev/vuln/GO-2026-6611), [GO-2026-6610](https://pkg.go.dev/vuln/GO-2026-6610), [GO-2026-6603](https://pkg.go.dev/vuln/GO-2026-6603) | HTTP/2 races, flow control, framing and memory bounds | `net/http` clients and servers, plus gRPC's `golang.org/x/net/http2` dependency |
| [GO-2026-6613](https://pkg.go.dev/vuln/GO-2026-6613), [GO-2026-6605](https://pkg.go.dev/vuln/GO-2026-6605) | `net/http` — CONNECT connection desynchronization | HTTP clients and servers |
| [GO-2026-6608](https://pkg.go.dev/vuln/GO-2026-6608) | `net/textproto` — MIME header memory bounds | HTTP header parsing |
| [GO-2026-6607](https://pkg.go.dev/vuln/GO-2026-6607) | `crypto/tls` — ECH extension validation | TLS listeners and dialers |
| [GO-2026-6600](https://pkg.go.dev/vuln/GO-2026-6600), [GO-2026-6599](https://pkg.go.dev/vuln/GO-2026-6599) | `html/template` — JavaScript context tracking | `hack/nhexporter`, the e2e fixture |

These are static reachability results; protocol-specific exposure also depends
on the listener and transport configuration. Go 1.27.3 fixed the standard-library
findings, and `golang.org/x/net` v0.60.0 fixed the separate HTTP/2 dependency.
The 2026-12-23 scan found eight more on 1.27.3 and the modules pinned with it:

| Advisory | Package | Fixed in |
|---|---|---|
| [GO-2026-6859](https://pkg.go.dev/vuln/GO-2026-6859) | `net/http` — server crash on a `MaxBytesReader` header race | Go 1.27.4 |
| [GO-2026-7049](https://pkg.go.dev/vuln/GO-2026-7049) | `net/http` — HTTPS-proxy HTTP/2 connection pooled under the target authority | Go 1.27.5 |
| [GO-2026-7037](https://pkg.go.dev/vuln/GO-2026-7037) | `net/http`, `mime/multipart` — media type parsing allocations | Go 1.27.5 |
| [GO-2026-7039](https://pkg.go.dev/vuln/GO-2026-7039) | `mime/multipart` — Content-Disposition headers pinned in memory | Go 1.27.5 |
| [GO-2026-7038](https://pkg.go.dev/vuln/GO-2026-7038) | `encoding/json` — memory held by unused decoding errors | Go 1.27.5 |
| [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052), [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) | `net/http` and `golang.org/x/net` — trailer and IDNA CPU use | Go 1.27.5, `golang.org/x/net` v0.64.0 |
| [GO-2026-6865](https://pkg.go.dev/vuln/GO-2026-6865) | `github.com/klauspost/compress` — panic on two-block zstd frames | v1.20.2 |

`actions/setup-go` installs exactly the version the directive names, and both
images build from the `golang:` tag of that same version, so CI tests the toolchain that ships.
Re-run `govulncheck` (`make vulncheck` runs
exactly that, over the build's `TAGS`) rather than trusting the directive.
`go.mod` is the one statement of the floor; the Dockerfiles' `golang:` tags have
to match it, and a test in `hack/` fails when they do not.

**Moving the directive changes runtime defaults, not only the toolchain.** The
`go` line selects the binaries' default `GODEBUG` settings. The move from 1.26
to 1.27 flips one, `tracebacklabels=1`: a crash traceback prints goroutine
labels. Nothing kubescrape links sets one by default (gRPC's `grpc.method` label
is opt-in via `GRPC_GO_SERVER_GOROUTINE_LABELS`). Read the release's `GODEBUG`
history (`$(go env GOROOT)/doc/godebug.md`) whenever the minor version moves.

**The directive is enforced, and it fails loudly rather than silently.** Under
the default `GOTOOLCHAIN=auto` a machine holding an older Go downloads that one
and re-execs into it; with `GOTOOLCHAIN=local` the build is refused outright
(`go.mod requires go >= …`). There is no configuration in which an older
toolchain quietly produces a binary carrying those standard-library issues. What the directive does
**not** govern is everything that is not Go — see
[Accepted security residuals](CONFIGURATION.md#accepted-security-residuals) for the floating
base-image tags, which are how a stale glibc or libsystemd can still reach a
shipped image whose Go binary is current.

## Build variants (optional pipelines)

Three agent pipelines are compiled in through Go **build tags**, and the default
set lives in the Makefile — so a stock `make build` / `make image` contains all
three and nothing about the shipped artifacts has changed:

```sh
TAGS ?= journald,azure,events   # Makefile; passed to build, test, vet, lint and image
```

| Build | journald | azure | events | Stripped agent |
|---|---|---|---|---|
| `make build` | ✔ | ✔ | ✔ | 59.1 MB — the default: agent is `CGO_ENABLED=1`, dynamically linked |
| `make build TAGS=azure,events` | — | ✔ | ✔ | 58.9 MB, and **cgo-free and static**; no libsystemd needed |
| `make build TAGS=journald,events` | ✔ | — | ✔ | 54.1 MB — **11 franz-go packages** (≈5 MB) gone |
| `make build TAGS=journald,azure` | ✔ | ✔ | — | **26.3 MB** — 926 → 470 dependency packages (`k8s.io/`+`sigs.k8s.io/` **412 → 8**), −31.4 MiB / −55.6% |
| `make build TAGS=` | — | — | — | 21.0 MB |

The first column names the tag set; the sizes are **not** what that command
writes to `bin/`. `make build` is deliberately unstripped (so delve and gdb
work) and its binaries are larger; the column is the
`-trimpath -ldflags="-s -w"` build the Dockerfiles ship (see the measurement
note below).

* **`journald`** compiles in [the systemd journal reader](CONFIGURATION-OPTIONAL.md#agent-journald). It
  is the *only* reason the agent needs cgo — it links libsystemd through
  `coreos/go-systemd/sdjournal`, which is why the default image is
  `distroless/base` plus seven copied `.so` files. Without the tag the agent
  links statically, which is what `make image-static`
  ([Dockerfile.static](../Dockerfile.static)) puts on `distroless/static` — as
  does `make image` with any `TAGS` lacking `journald`.
* **`azure`** compiles in [the Azure diagnostics consumer](CONFIGURATION-OPTIONAL.md#agent-azure-diagnostics).
  Its Kafka client rides in every DaemonSet image for a pipeline that only ever
  runs in the one-replica singleton Deployment.
* **`events`** compiles in [the Kubernetes events reader](CONFIGURATION-OPTIONAL.md#agent-kubernetes-events) and its
  leader election. This is the same argument as `azure` at six times the size:
  they are the *only* reason the agent links `k8s.io/client-go` — the binary is
  otherwise documented, correctly, as talking to no Kubernetes API — and that is
  412 packages and **half the stripped binary**, carried on every node for a
  pipeline that only ever runs in the singleton Deployment. `KubeConfig` lives in
  its own `internal/cli/kubecfg` package for the same reason: `internal/cli` is
  imported by *every* build, so a `clientcmd` import there would have pinned
  client-go into the very variant the tag exists to slim.

`make verify-tags` asserts the exclusions really happen (no cgo without
`journald`, no franz-go without `azure`, no `k8s.io/client-go` without `events`)
— which is what makes "the agent talks to no Kubernetes API" a property a build
can fail on rather than a claim in a document.

> **What the table does NOT say: the shipped image is unchanged.** `TAGS`
> defaults to all three, so `make image` builds exactly what it always did.
> The image also carries *both* binaries, and the metadata service links
> client-go legitimately, so dropping `events` takes the image's binary
> payload from **112.98 MB to 80.09 MB (−29.1%)** — a real saving on every
> node's pull, but not the −55.6% the agent column shows. Every figure in
> this section was re-measured 2026-08-29 on go1.26.6 with
> `-trimpath -ldflags="-s -w"` (`CGO_ENABLED=1` for the `journald` rows,
> `0` otherwise), two byte-identical builds per arm.

> **A bare `go build ./cmd/kubescrape-agent/` passes no tags and builds an agent
> with NONE of the three.** `make` is the supported path; otherwise pass `-tags`
> yourself. The same applies to `go test` and `go vet` — `make test` passes
> `$(TAGS)` so the real code, not the stubs, is what gets tested.

**The flags never disappear.** `-journald`, `-azure-diagnostics` and `-events`
are defined in every build (the shipped manifests pass them, and a missing flag would make
the process exit 2 with `flag provided but not defined`). Enabling a pipeline
the binary does not contain is instead a **startup error naming the tag**:

```
-journald is set, but this kubescrape-agent was built WITHOUT the "journald"
build tag, so the systemd journal reader is not compiled into it: either drop
-journald, or use an agent built with the tag (`make build` / `make image`
default to TAGS=journald,azure,events and contain every pipeline; a bare `go
build` contains none of them)
```

`-check-config` raises the same error, so a rollout fails the dry run rather
than the DaemonSet. Every start (and `-check-config`) also reports which binary
it is — `optionalPipelines=journald,azure,events`, or `(none)`.

**The `-config` file is not affected by any of this.** No section belongs to any
of the three, so one ConfigMap stays decodable by every variant; only *enabling*
an absent pipeline fails.

## Runtime memory and CPU (GOMEMLIMIT, GOMAXPROCS)

**Both binaries set a Go soft memory limit from their own container's cgroup
limit at startup. There is no flag; it is on, and the way to change it is the
container's `resources.limits.memory` or the `GOMEMLIMIT` environment
variable.** It has no flag and no chart value, so it appears in no table in
this guide — which is exactly why it gets a section.

Go's garbage collector sizes the next collection at `GOGC` percent above the
*live* heap and knows nothing about the cgroup it runs in. The agent's scrape
cycle takes `heap_alloc` from about 9 MB to about 58 MB every `-scrape-interval`
and the heap goal follows it; nothing in that loop knows the DaemonSet ships
`limits.memory: 512Mi`. A cycle that needs more than the limit is therefore not
collected harder — it is **OOMKilled**, losing the tailer's unflushed batch and
every buffered span on whichever node the fat target happened to land on.

A soft limit makes the heap goal `min(GOGC goal, limit goal)`, so it can only
ever make the GC run *earlier*:

* **When it does not bind it costs nothing.** A workload whose peak sat far
  below the limit measured 19.70 GC cycles per GB allocated both with the limit
  and without it (10 interleaved rounds).
* **When it binds it costs GC and buys survival.** A burst at the boundary of a
  384 MiB cgroup was OOMKilled 3 times in 16 runs without the limit and 0 times
  in 16 with it, at 10.7 → 17.2 cycles per GB.

  > That pair is the campaign's single most operator-visible claim and it rests
  > on **one** harness run; it has not been independently reproduced. Treat the
  > direction as established and the exact counts as one measurement.

**What it reads.** 90% of *this container's own* cgroup memory limit —
`/sys/fs/cgroup/…/memory.max` (v2) or `memory.limit_in_bytes` (v1), named by
`/proc/self/cgroup`, with the mount root as the fallback for the cgroup v1
bind-mount layout. It never reads an **ancestor's**: with the kubelet's default
`--enforce-node-allocatable=pods`, `kubepods.slice` carries a limit of the
node's whole allocatable memory, so walking up and taking the minimum would hand
an *uncapped* container ~0.9× the **node's** RAM as its heap goal. The remaining
10% is for everything the Go runtime cannot see — the binary's mapped text, the
C heap of libsystemd under the `journald` tag, and anything else the kernel
charges to the cgroup.

**It is read once, at container start.** Any change that recreates the
container is picked up — a template edit, or a VPA in `Recreate` mode. An
**in-place** resize (`InPlacePodVerticalScaling`, VPA's `InPlaceOrRecreate`)
is not: it rewrites the cgroup limit under the running process, and the soft
limit stays at 90% of the *old* value until the container restarts — after a
shrink that can be above the new cgroup limit, which is the OOMKill insurance
gone. If you resize in place, give the container
`resizePolicy: [{resourceName: memory, restartPolicy: RestartContainer}]` so a
memory resize restarts it (the tail-sampling buffer's `maxSpans` sizing reads
the same limit once, too).

**When it does nothing, by design.** An uncapped workload gets no limit and no
warning: the metadata service ships with **no** `limits.memory` on purpose (its
footprint scales with the cluster, and a number picked in a values file is a
number picked without knowing the cluster). If you want the insurance there,
set a memory limit or `GOMEMLIMIT` — and note that `GOMEMLIMIT` in the
environment always wins, `GOMEMLIMIT=off` included. The variable is checked
directly (any non-empty value still set was accepted by the runtime, which
refuses to start on a malformed one); checking only the runtime's value could
not tell `off` from unset, since the runtime reports both as "no limit". A
limit set in code (`debug.SetMemoryLimit`) is left alone too.

**When it cannot read the limit.** The node's cgroup hierarchy mounted *over*
the container's own `/sys/fs/cgroup` (a hostPath at that exact path — the
cgroup-stats pipeline's mount, whenever it targets `/sys/fs/cgroup` itself)
hides the
container's own cgroup: inside a cgroup namespace `/proc/self/cgroup` then names
the node's root, so a capped container reads as uncapped. That shape is
detected from `/proc/self/mountinfo` and logged at **Warn**, not Debug — mount
the host hierarchy elsewhere (for example `/host/sys/fs/cgroup`, with
`-cgroup-stats-root` pointing at it) or set `GOMEMLIMIT`.

**`GOGC` is left alone.** A soft limit can only lower the heap goal, so it is
pure tail insurance; raising `GOGC` would trade memory for CPU, which is not a
trade this code can make on an operator's behalf.

**`GOMAXPROCS` needs nothing.** Go has derived it from a cgroup CPU limit since
1.25 and `go.mod` pins 1.27 (verified: `CPUQuota=50%` yields `GOMAXPROCS=2`), so
an operator adding `resources.limits.cpu` is already handled and
`automaxprocs` would be a dependency for a fixed bug.

**What you see.** One Info line per process, right after the build-identity
line:

```
level=INFO msg="Go soft memory limit set from the cgroup memory limit" limitBytes=482344960 cgroupLimitBytes=536870912 share=0.9 path=/sys/fs/cgroup/memory.max note="a heap excursion now costs GC instead of an OOMKill; set GOMEMLIMIT to override"
```

An already-set `GOMEMLIMIT` logs that it is being left alone. A limit hidden by
a shadowing cgroup mount (above) is a Warn. An uncapped
workload logs nothing at Info — it is a Debug line, because an uncapped
workload is a legitimate documented shape here and a fleet-wide warning about a
deliberate choice is noise on every start.

## Agent shutdown and the termination grace period

**Give every `kubescrape-agent` pod at least 60 seconds**
(`terminationGracePeriodSeconds`, which is 60 in the chart and in
[deploy/](../deploy)). The shutdown takes at most 55 seconds. When the grace period
ends earlier, the kubelet kills the process and whatever had not been exported is
lost, or stays in the disk buffer if there is one.

A shutdown takes well under a second when the collector answers. It uses the budget
only when a dependency hangs. The steps run in this order:

| Step | Limit |
|---|---|
| Stop the producers (log readers, receivers, scrapers, the `-listen` server) and wait for them | 15 s |
| Decide the traces still in the tail-sampling buffer and export the keeps | 10 s |
| Export the cgroup, span and service-graph metrics, in parallel | 10 s |
| Export the log metrics | 10 s |
| Export the agent's own `kubescrape_*` metrics | 10 s |
| Drain the disk buffer (`-buffer-dir`) | 10 s |
| Close the exporters and the disk buffers | 5 s |
| Stop the `-metrics-listen` and `-pprof-listen` servers | 5 s |

The first six steps share 45 seconds, so a step gets less than its limit when the
ones before it used up theirs. A step that fails or runs out of time is logged and
the next one still runs. If the disk buffer could not be emptied, the line for that step
says how many batches and bytes of each signal wait for the next start on this node.
`shutdown complete` at the end reports `elapsed` and
`deadlineExceeded`.

A start that fails takes the same way out, because its receivers may already have
accepted data. With a collector that does not answer, such a start can therefore take
up to 55 seconds to exit. The line `the start failed; shutting down` reports the
error at once.

## Logging

Both binaries log **logfmt on stderr, always**. There is no format flag — a
`-log-format` existed once and was removed — so one parser reads every line
every component emits. The one exception is a command line Go's `flag`
package refuses (an undefined flag, an unparseable value): it prints its own
plain-text message plus the usage and exits 2 before any logger runs. Both binaries route every OTHER logger linked into
the process through the same handler rather than interleaving a second
format into the same stream: client-go's klog (leader election, reflector
backoffs, watch errors) and grpc-go's grpclog (the OTLP exporter's client,
the ingest listeners, the trace tier) — the latter matters because grpc's
default logger writes its connection failures straight to stderr in its own
format, at its default severity, needing no environment variable. Only grpc's
ERROR class (the one its own default logger prints) keeps a level the default
prints: its INFO chatter (channel and resolver state transitions) and its
WARNING class are mapped to `debug`, and its verbose `V(n)` sites are gated off
unless `-log-level=debug`, so the routing changes the format without changing
the volume. WARNING is at `debug` because part of that class is **peer-driven**
— grpc renders a rejected metadata header's name and value verbatim for any
header any client sends, on ingest listeners that are unauthenticated by design
— so at a printed level an unauthenticated sender would choose both the rate
and the size of lines in your log. Every grpc-rendered message is clipped into
the record whatever the level, for the same reason. `-log-level=debug` shows
the whole class, including the `addrConn.createTransport failed to connect`
line that says why nothing reaches the collector.

Two more things arrive through the routing and are normalised on the way. A
klog record's error is keyed `err` by the logr bridge underneath it, and is
renamed `error` so the vocabulary's `error=` finds client-go's watch and
leader-election failures too. And the Go standard library's `log` package —
which carries net/http's own reports, among them `http: panic serving …` with
its stack (the only record of a handler panic the HTTP server recovered) and a
scrape target's `Unsolicited response received on idle HTTP channel` — logs at
`WARN`, not the bridge's default `INFO`: each is something unexpected that was
handled, and none is steady-state lifecycle.

```
time=2026-08-29T11:23:14.731+02:00 level=INFO msg="effective listeners" listen=:8081 debugAccess=local-only metricsListen=:9090 pprofListen=""
```

**Upgrade note:** the flag is *gone*, not ignored. Go's `flag` package uses
`ExitOnError`, so a leftover `-log-format=json` in `agent.extraArgs`,
`service.extraArgs` or a hand-edited manifest is
`flag provided but not defined: -log-format` and exit 2 — a CrashLoop on
exactly the deployments most likely to have set it. Grep your values files
before upgrading. The shipped chart and `deploy/` manifests no longer pass it.

### Levels

`-log-level` takes `debug`, `info`, `warn` or `error` (default `info`) on both
binaries. The levels mean specific things, and the meanings are what make the
default safe to run:

| Level | Means | Steady state |
|---|---|---|
| `error` | a pipeline is dead or data was lost, and a human must act | silent |
| `warn` | something unexpected that the code HANDLED — a fallback, a refusal, a truncation, a drop, a retry that eventually succeeded | silent |
| `info` | lifecycle an operator wants without asking: startup, effective configuration, listeners, readiness, leadership, shutdown | **quiet** — a few lines at startup and then nothing |
| `debug` | the per-object decisions that answer "why did it do THAT?": which file was skipped and why, which target was dropped by a hook, which cadvisor row could not be attributed, which attribute a template omitted | one line per object per cycle |

`info` staying quiet in steady state is a property, not an accident: every
condition that can PERSIST is throttled (see below), so a healthy agent
produces no log volume at all after startup. That is what makes a nonzero rate
of `level=WARN` a usable alerting signal on its own.

**Raising the level in production.** `debug` is per-object and per-cycle, so on
a busy node it is genuinely loud — a line per tracked log file per discovery
pass, a line per unresolved cadvisor row per scrape. It is safe (the hot paths
carry no per-item logging at any level; see below), but budget for the volume:
raise it on ONE pod, not the fleet. On the agent the level is a flag, so
raising it is a restart — `kubectl -n <ns> set env` will not do it. Two
alternatives that need no restart at all and usually answer the question
faster:

* the **debug endpoints** — `GET /debug` on either binary indexes what that
  process serves; `/v1/explain/{namespace}/{pod}` answers "why is this pod (not)
  scraped?" against the same code path that derives the targets;
  `/debug/tailer` and `/debug/targets` are the agent's per-file and per-target
  state; `/debug/otlp` streams what the agent is actually exporting.
* the **metrics** — most of what `debug` explains has a counter with a `reason`
  or `outcome` label carrying the same classification, and the counter is
  fleet-wide where the log line is one pod's.

### Reading the output

It is logfmt, so `key=value` pairs with Go-style quoting for values containing
spaces, `=` or quotes. Anything that reads logfmt reads it:
[`logfmt`](https://github.com/JohanLindvall/logfmt) (this repo's own parser —
the format guarantee is a round-trip test against it, not an assumption),
`lnav`, Grafana Loki's `| logfmt` stage, Vector's `parse_logfmt`, or
`hcat`/`humanlog` for reading it by eye. In a pinch, `grep` works, which is the
point of the vocabulary below.

Values round-trip exactly — spaces, `=`, embedded and escaped quotes,
newlines, backslashes, Windows paths, durations, empty strings, `<nil>`,
non-ASCII. KEYS are sanitized before they are written (an unsafe byte becomes
`_`), because a key holding a space or `=` would be quoted and then re-read as
two wrong pairs, silently. The one known non-round-trip is a control byte other
than `\n`/`\r`/`\t` inside a value, which is written as Go's `\x00` — byte for
byte what the reference logfmt encoder writes, and pinned by test as a known
property of the format.

### The key vocabulary

A logfmt line is only greppable if the same concept is spelled the same way
everywhere: `error=` must find every failure and `path=` every file. The
authoritative list is the package documentation of `internal/cli`; new log
calls take a key from it rather than inventing a synonym beside one. What an
operator needs to know is what to grep for:

| Key | Carries | Never spelled |
|---|---|---|
| `error` | the error | `err`, `cause`, `msg` |
| `path` / `dir` | a filesystem path / a directory (a credential file's path is `tokenFile`) | `file` |
| `url` / `endpoint` / `addr` | a URL requested / a configured destination / a LISTEN address of this process | |
| `peer` | the remote address of the connection a line is about, as the bare canonical IP (no port; the raw address only when it does not parse) | `remoteAddr` |
| `namespace` / `pod` / `node` / `container` / `uid` / `id` | Kubernetes identity (`namespace` travels beside `pod`, never inside it) | `ns`, `podName` |
| `target` / `monitor` / `kind` | a scrape target / a ServiceMonitor or PodMonitor as `namespace/name` / the object kind, matching the metric label | |
| `signal` / `pipeline` / `route` / `unit` | `logs`/`metrics`/`traces` / a kubescrape pipeline name / a routing route / a systemd unit | |
| `reason` / `outcome` | a classification that **matches the metric label of the same name**, so a log line and a counter can be joined by eye | |
| `flag` / `note` | the flag an operator would change, spelled with its dash / a remediation hint | |
| `interval` / `timeout` / `backoff` / `wait` / `grace` / `budget` | durations, rendered as `15s` / `1m0s`, never as a bare number | |
| `failures` / `outage` | on a failure-run line: how many failures the current run has had / how long it has lasted | |
| `attempts` / `bytes` / plural count nouns | quantities (`records`, `targets`, `entries`, `dropped`, …) | |
| `version` / `built` / `hash` | build identity / a content hash | |
| `tokenFile` / `key` | the PATH a credential is read from / a config or secret KEY NAME | |

Keys are lowercase single words where possible and lowerCamelCase for
multiword, never snake_case. `reason` and `outcome` matching the metric label
is the load-bearing one: `kubescrape_scrape_failures_total{reason}` and the
`scrape failed … reason=tls` line classify identically by construction, so the
counter tells you the rate and the line tells you which URL.

### What is deliberately NOT logged

* **Secrets.** No bearer tokens, passwords, connection strings, `Authorization`
  headers, secret VALUES or full request/response bodies — ever, at any level.
  What is logged instead is the REFERENCE: `tokenFile=` is a path,
  `key=` is a key name, a secret ref appears as `namespace/name/key`. A first
  live run is exactly when a leaked token reaches a log aggregator and stays
  there, so this is a boundary rather than a preference.
* **Per-item lines on the hot paths.** The tailer's per-line and per-flush
  path, the Prometheus parser's per-sample path, the ingest per-record chain,
  the per-span service-graph and span-metrics paths, log-metrics observation,
  scrubbing's no-match path and the tail sampler's decision path are all
  allocation-pinned by build-failing tests (`TestXxxAllocationBudget`), and a
  log call on any of them would be several times the entire per-item budget.
  What those paths produce instead is a **counter** — plus, at most, one
  throttled aggregate line from the sweep or flush that owns them ("N lines
  dropped in the last minute"), never one line per item.
* **The same condition, over and over.** A condition that PERSISTS — a target
  that keeps failing, a file that cannot be attributed, a monitor field that
  cannot be honoured — is noticed once per object per cycle per node, so an
  unthrottled line is a flood proportional to fleet size. Those go through
  `internal/logdedupe`, which is why a five-minute outage produces a first
  Error, a re-statement each minute carrying `failures=` and `outage=`, and one
  recovery Info — rather than one line every two seconds ending in a silence
  indistinguishable from a stopped pipeline. **The corollary for tooling:** a
  log-based assertion about a repeating condition must not use a fixed short
  window, because a legitimately throttled line can be absent from it while the
  condition is still true.

### What a healthy start looks like

Both binaries describe themselves at startup: a build-identity line, then five
`effective …` lines naming every pipeline, destination, listener, identity and
cap that this process will actually use. Credentials appear only as the paths
they are read from. This is real output from `kubescrape-agent -check-config`,
which emits the SAME lines from the SAME function as a real start — so a dry
run and a rollout cannot describe different agents:

```
level=INFO msg="kubescrape-agent starting" version=v1.2.3 built=2026-08-19T01:10:59Z optionalPipelines=journald,azure,events
level=INFO msg="effective configuration" role=node-agent sections=logs,logMetrics optionalPipelines=journald,azure,events pipelines="logs=on metrics=on cadvisor=on cgroupStats=off node=on summary=off journald=off ingest=off events=off azure=off serviceGraph=off" positionsFile=/var/lib/kubescrape/positions.json transformsFile="" enrich=true selfAttributes=true logLevel=info
level=INFO msg="effective destinations" metadataEndpoint=http://kubescrape.monitoring otlpEndpoint=otel-collector.monitoring:4317 otlpProtocol=grpc otlpCompression=gzip otlpCompressionLevel=0 otlpInsecure=true otlpTLSSkipVerify=false otlpCAFile="" otlpBearerTokenFile="" otlpTimeout=15s kubeletEndpoint=https://10.0.0.5:10250 bufferDir="" bufferMaxBytes=1073741824
level=INFO msg="effective listeners" listen=:8081 debugAccess=local-only metricsListen=:9090 pprofListen=""
level=INFO msg="effective identity" node=node-1 namespace=monitoring serviceName=kubescrape-agent instance=node-1 selfAttributesRefresh=1m0s selfMetricsInterval=1m0s
level=INFO msg="effective limits" scrapeInterval=30s scrapeTimeout=15s scrapeConcurrency=4 metadataWait=5s logsExcludeNamespaces=monitoring logsUnknownFiles=auto logsBatchSize=1024 logsFlushInterval=2s logsMaxEntryBytes=1048576 logsRateLimit=0 logsMetricsInterval=30s
```

`optionalPipelines` is the one that catches a build surprise: a bare
`go build` produces an agent with none of the three optional pipelines, and
`-journald`/`-azure-diagnostics`/`-events` on such a binary is a startup error
naming the tag and the rebuild rather than a flag that silently does nothing.

The metadata service emits the same five messages with its own keys
(`apiServer`, `kubeconfig`, `servicemonitors`, `monitorNamespaces`,
`waitTimeout`, `cacheTTL`, …), followed by `informer caches synced` with the
pod and container counts. Warnings on this path are worth reading rather than
scrolling past — they are the legal-but-surprising combinations, and each one
names the flag to change:

```
level=WARN msg="-kubelet-endpoint is empty, so the kubelet scrapes that depend on it are never scheduled: -cadvisor, -node-metrics. Nothing is attempted and nothing fails — no scrape counter moves and no error is logged — so the only symptom is the missing metrics. Set -kubelet-endpoint=https://$(NODE_IP):10250 (the shipped manifests and the chart do), or turn those flags off so the startup log describes what is actually collected."
```

### When a rollout will not advance

Both binaries publish `kubescrape_readiness_gate{gate}` — 1 when that startup
gate is satisfied, 0 while it is pending — and both warn after a 30-second
grace naming the gates still pending, re-warning every two minutes:

```
level=WARN msg="not ready: /readyz is 503, so a rolling update will not advance past this pod" gates=metadata-service elapsed=30s
level=WARN msg="not ready: informer caches have not synced, so /readyz is 503 and this replica has no Service endpoints" gates=pods,services elapsed=30s note="a cache that never syncs is usually a missing RBAC rule for that resource; the reflector retries it forever"
```

The metric exists because the probe body only reaches whoever can curl the pod,
and a replica stuck unready has no Service endpoints — i.e. nobody can. The
self-metrics push runs from startup regardless of readiness, so an unready
process still reports it. The agent's gates are the pipelines it actually
wired (`metadata-service`, `otlp-ingest`, `service-graph-receiver`,
`service-graph-ingest`, `azure-eventhub…`); the service's are one per informer
cache (`pods`, `services`, `replicasets`, `deployments`, `statefulsets`,
`daemonsets`, `jobs`, `cronjobs`, `namespaces`, `nodes`, plus
`servicemonitor`/`podmonitor` when watched). An ABSENT gate means that
pipeline is off, never that it is healthy.
