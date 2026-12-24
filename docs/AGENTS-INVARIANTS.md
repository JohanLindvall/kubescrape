# Invariants

[Repository guidance](../AGENTS.md)

Rules that span packages or have no single code site. Every other constraint is a comment
at the code it governs, so read those too, and add new ones there.

## Shared primitives

Use these instead of adding another implementation of the same decision. Limits and
refusal policies stay with the caller.

| Concern | Implementation |
|---|---|
| Mounted bearer tokens | `internal/bearer`: `File` for clients, `Rotating` for receivers, `Authorized` |
| Config durations and globs | `internal/config`: `Duration`, `Glob` |
| prometheus-operator durations | `internal/promdur` |
| Shared CLI flags | `cli.RegisterOTLPFlags`, `cli.RegisterObsFlags`, `otlpexport.ConfigFromFlags` |
| Startup and shutdown | `cli.CheckListeners`, `cli.WatchGates`, `cli.ShutdownContext`; `internal/agent/lifecycle` in the agent, `cli.Shutdown` and `cli.WaitFor` in the metadata service |
| Retry delays | `internal/agent/backoff` |
| Repeated complaints | `internal/logdedupe`: `Throttle`, `Table` per key, `Outage` for a run of failures |
| Clipping text | `internal/clip` |
| Regexes from untrusted sources | `pkg/regexcost` |
| Peer addresses, forwarding headers | `internal/peerip` |
| Resource attributes | `internal/agent/attrs`: `Builder`, `Identity`, `Merge` |
| Per-record log processing | `internal/agent/logchain` |
| Permanent or transient export error | `otlpexport`: `IsPermanent`, `JoinErrs` for several destinations, `MarkPartlyDelivered` when one accepted its share; `logchain.SettlePermanent` |
| Start time of a cumulative point | `metrics.StartBefore` |
| OTLP receive and relay | `otlpingest`: `Server` for applications, `InternalReceiver` for the internal hop; `newPushGRPCServer`, `newPushHTTPServer` and `bodyReader` hold the guards both need |
| Cumulative trace-derived series | `internal/agent/cumagg.Store` |
| Trace-id sampling, rate buckets | `internal/agent/tracehash` |
| Test polling, free listen address, log buffer and record handler | `internal/testsupport`; tests of public packages keep their own |
| Monitor secret references | `servicemonitors.Endpoint.secretRefs`, for parsing and allowlisting |

## Shared contracts

- **Attribution.** When a lookup fails or is ambiguous, export the data under the identity
  it arrived with and count it. Never borrow another object's identity.
- **Resources.** Build the attributes of every resource that kubescrape creates or enriches with
  `attrs.Builder.Build`, and call `FilterResource` if you add attributes afterwards.
  Otherwise it lacks the operator's static attributes or escapes the global filter.
- **Hashes.** Where a collision would merge or drop data, use 128-bit `xxh3`. Where it only
  disperses (sampling, memo keys, body proofs), use 64-bit `rapidhash`. FNV
  stays where a value must keep matching: the trace ring hashes trace ids with Tempo's
  FNV-1 and seeds its tokens with FNV-1a, on which all shards must agree, and tailer
  file fingerprints in existing positions files are FNV-1a.
- **Config.** All agent workloads mount one ConfigMap. Refuse a malformed section on every
  workload, but report a valid section that only another workload uses as a notice. A
  check that needs one workload's flags or files runs only there (`serviceGraphShards`,
  `type: script` policies).
- **Gauges.** Register an optional feature's gauge only when the feature runs, so that 0 means
  "running and empty" and an absent series means "off".
- **Agent shutdown.** `internal/agent/lifecycle` owns the order, the budget and both exit
  paths. Add every new part to the stage it stops in. Anything started outside it is not
  waited for, so it must hold no data and use nothing the lifecycle closes. A `Run` loop
  does not export when it is cancelled: the part's `Final` does, once.
- **Shutdown.** Give a final flush `context.WithTimeout(context.WithoutCancel(ctx), ...)`, not
  `context.Background()`: the export markers below travel as context values.
- **Log levels.** Error: a pipeline is dead and needs action. Warn: unexpected but handled.
  Info: lifecycle. Debug: why one object was treated as it was. Hot paths count, and log
  throttled aggregates; guard a Debug call whose arguments cost something with
  `log.Enabled`. Keys come from the vocabulary in `internal/cli`'s package comment.
- **Error helpers.** A helper that adds a prefix forwards its format verbatim, which keeps
  both `go vet`'s check and the wrapped cause:
  `fmt.Errorf("%s: %w", where, fmt.Errorf(format, args...))`.

## Metadata service

- Requests are answered from informer caches. The only request that may reach the API
  server is `/v1/scrape-auth`, for the Secrets behind its cache.
- Node-target responses are memoized. Anything new that changes a served target must
  publish a generation after its mutation, as the store, Services, monitors and owners do.
- Apply a bound where the data accumulates, merge paths included, and cut in a
  deterministic order, or ETags change on every request.

## Logs

- Tailer offsets, the journal cursor, the events position and Event Hubs offsets are all
  lower bounds on what was delivered. Advance them only after an acknowledged export or a
  counted loss; a record dropped by a rule advances them too. One exception: an Event Hubs
  partition without a usable commit gets its exact starting offset committed first.
- Every producer scrubs a body before anything copies from it.
- Retry an export without running the per-record chain again, or prove the records were
  already observed (`logchain.Input.Observed`); otherwise log metrics count twice.
- With `-buffer-dir`, an acknowledged export means "enqueued". Losses at the collector
  then appear in the buffer's counters, not in the producer's.

## Metrics

- The cadvisor scrape, `/stats/summary` and the cgroup sampler must build the same
  resource for the same container, because queries join them. Build it through
  `promscrape.Resolver` and the cadvisor attribute pipeline.
- Mount the node's cgroup hierarchy beside the container's `/sys/fs/cgroup`, never over
  it: the sampler reads the node's, and the Go memory limit reads the container's own.

## Transport

- `newExportChain` in `cmd/kubescrape-agent` fixes the order of the export chain. A new producer must
  decide which markers its payloads carry, and add itself to the roster at each one it uses:
  `route.Reoffer`, `transform.Handoff`, `transform.Consumed` and `otlpexport.Own`.
- Enrichment, the stripping of sender-supplied identity and markers, and the peer-IP
  fallback happen only where an application's push first arrives. The trace tier's
  internal hop must do none of them.
- Every OTLP listener, the internal hop included, needs the nesting guard, a header bound
  and a body cap, on gRPC and on HTTP.
- A new internal marker attribute must be added to `attrs.ReservedPlumbing`, to
  `ingestReservedAttrs` and to the reserved-key cases in `configWarnings`.

## Optional pipelines

- Outside their own packages, only the tag-gated files in `cmd/kubescrape-agent` may import
  `journald`, `azurediag`, `events` and `leader`. An import from an untagged file links the
  dependency into every variant.
- Positions and retries follow the rules under [Logs](#logs).

## Traces

- Pairing and tail sampling need every span of a trace on one shard. All shards must
  compute the same ring, so shard count and token count come from configuration that
  the StatefulSet shares.
- The internal hop keeps no copy, so an error must travel back to the application, which
  is the only one that can retry.
- The internal hop's admission budget must stay separate from the application receiver's,
  and refuse rather than wait: otherwise two full shards block each other.
- Derive metrics above the samplers and only after a successful forward. Otherwise
  sampling lowers the request counts, and a retried push counts twice.

## Helm chart

- Render integer values through `int64`: Helm holds numbers as floats, and prints a large
  one as `4.194304e+06`.
- Flags that several workloads pass belong in one argument block in `_helpers.tpl`; its
  header has the conventions the manifest tests rely on.
