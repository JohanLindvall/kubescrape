# Code audit, 2026-12-23

A point-in-time review of every production package at commit `f5f4264`, for
correctness and for opportunities to simplify. It is a snapshot, not a guide:
line numbers refer to that commit.

A row that starts with **Fixed** has been fixed since, and **Partly fixed** rows
say what remains. **Rejected** rows were considered and not taken, and say why.
**Open** names the issue that tracks a row. The original text is kept, and line
numbers still refer to `f5f4264`.

Every row still open was checked again at `02c2399`, and all of them hold. Where
that check corrected a claim or a suggested fix, the row ends with **Recheck**.
Rows D21-D24 and B8 were found by it. The counts below are the original ones.

## Method

Sixteen reviewers (Claude Opus 5.6 subagents) each read one slice of the tree
and reported suspicious functions. Every claim was then checked a second time,
independently, before it was written here. The "Evidence" column says how:

- **test**: a throwaway test in a scratch copy of the tree reproduced it. The
  observed output is quoted.
- **read**: confirmed by reading the cited code (and, where named, the
  dependency's source). Not executed.

Nothing in the repository was changed. Severity is my judgement, not the
reviewer's. Line counts in section 5 are the reviewers' estimates.

| Outcome | Count |
|---|---|
| Defects confirmed by test | 28 |
| Defects confirmed by reading | 16 |
| Diagnostics-only and comment errors confirmed | 13 |
| Claims rejected | 2 |
| Claims not verified | 2 |

## 1. Confirmed defects

### 1.1 Security and attribution

| # | Where | Defect | Evidence |
|---|---|---|---|
| **Fixed** S1 | `internal/agent/otlpingest/decodedsize.go:211` `wireFields.next`, `:252` `wireField.is` | The decoded-memory estimator keeps the field number as `key >> 3` (64 bits). pdata's `ConsumeTag` truncates it to `int32`. A tag numbered 2^32+1 is field 1 to the decoder and an unknown field to the estimator, so the memory budget on the unauthenticated listener is bypassed. Fix: compare `int32(key >> 3)`. | test: honest payload estimated 272,768 bytes; the same payload with the rewritten tag estimated 0, decoded without error into 1,000 records |
| **Fixed** S2 | `internal/agent/logscrub/logscrub.go:163` `defaultSet` order | `secret-kv` runs before `private-key`. In `SECRET_KEY=-----BEGIN RSA PRIVATE KEY-----…` it redacts only `-----BEGIN`, after which `private-key` no longer matches and the key body ships. Fix: run `private-key` first. | test: output was `SECRET_KEY=[REDACTED] RSA PRIVATE KEY-----\nMIIE…` with the whole body intact. The bare PEM, and `private_key: <PEM>`, are redacted whole |
| **Fixed** S3 | `internal/agent/promscrape/targetauth.go:345-356` `clientFor` | The TLS client cache is keyed on the resolved bytes and consulted before `tlsConfigFromPEM`, which holds the "ref set but resolved empty" refusal. A target whose cert/key refs resolve empty reuses the client another target cached for the same CA and server name, and is scraped without the client certificate its monitor declares. | test: cold cache refused with `scrape tls cert ns/tls/tls.crt: empty`; after a plain target warmed the cache the same target scraped successfully, presenting no certificate |
| **Fixed** S4 | `internal/agent/otlpingest/automode.go:114-121` `metricPointsHaveForeignID` | The auto-mode walk uses `idValue` (container id first, no lookup) where the split path uses `resolvableToken`. A point with a stale container id and a resolvable `k8s.pod.uid` of another pod is judged "not foreign", so auto mode keeps the resource path and exports that pod's point under the sender's identity. | test: datapoint mode attributed the point to `web-2`; auto mode attributed it to `web-1` |
| **Fixed** S5 | `internal/agent/otlpingest/scrub.go:51-85` `scrubValue` | A structured body's string value is probed as unquoted `key=value`, so `secret-kv` stops at the first whitespace or delimiter and the rest is written back in clear. The documented remedy (quote the value) is not available to a sender of structured bodies. A value that matches a pattern on its own returns before the keyed probe. | test: `password` = `correct horse battery staple` became `[REDACTED] horse battery staple`; `token` = `abc,def` became `[REDACTED],def`. **Recheck:** Numbers, bytes and nested objects under a secret key are not redacted at all, and `password` = `&hunter2` is unchanged. Nested maps under a secret key stay unredacted, documented and pinned by test. |
| **Fixed** S6 | `internal/agent/logscrub/secretkv.go:186-189` `secretKVRegexp` | The unquoted branch accepts `[`, `{`, `=`, `>` and a `b` prefix, then stops at the next quote. The line claims a redaction and still carries the secret. `docs/CONFIGURATION.md` documents "an unquoted value containing … a quote", but its remedy (quote the value) does not apply: these values are quoted. | test: `{"X-Auth-Token":["hunter2"]}` → `[REDACTED]"hunter2"]`; same for `{"secret":{"value":"hunter2"}}`, `{"password"=>"hunter2"}`, `password := "hunter2"`, `password=b'hunter2'`. **Recheck:** Also `:=` with an unquoted value, and `Some("…")`. Widening the pattern cannot cover nested objects fully; that needs a scanner. **Fixed** for the separators `:=`, `=>` and `==`, the openers `(` and `Some(`, and quoted lists, also when pretty-printed inside a JSON string, and for lists of numbers or bare words. Nested objects, the `b'` prefix and the other shapes listed in `docs/CONFIGURATION.md` are accepted and pinned by `TestKnownPartialRedactions`; the scanner is #36. |

### 1.2 Data loss and delivery

| # | Where | Defect | Evidence |
|---|---|---|---|
| **Fixed** D1 | `internal/agent/servicegraph/reshard.go:746` `sendShares` | Returns `errors.Join` of the per-shard errors. `otlpexport.IsPermanent` reads the first matching leaf, so a push that failed permanently on one shard and transiently on another can be refused as permanent, and the sender drops spans a retry would deliver. `route.joinExportErrs` already solves this for the router. | test: `IsPermanent(Join(400, connection refused))` is true in either order; `Join(InvalidArgument, Unavailable)` is true, the reverse false |
| **Fixed** D2 | `internal/agent/otlpexport/classify.go:99-101` `grpcHTTP404` | Matches grpc-go's synthesized 404 with `HasPrefix` on the status message. For a wrapped error `status.FromError` puts the whole wrapped text in the message, so the prefix never matches and the 404 is permanent. `reshard.go:758` wraps with `%w` before `forwardstatus.go` classifies. | test: bare error transient, the same error wrapped as `service-graph shard sg-1: %w` permanent |
| **Fixed** D3 | `internal/agent/tailer/discover.go:535-650` `initFile`, `read.go:419` | A file with no checkpoint has `inode == 0` until its first open, and `identityChanged` requires a non-zero inode. A rotation between discovery and first open (the wait for metadata) is not recognised: the first incarnation is never read, with no segment, counter or log line. | test: `first-incarnation` never exported, `after-rotation` exported, `LogPrefixLost` and `LogRotations` unchanged |
| **Fixed** D4 | `internal/agent/tailer/archive.go:96-110` `readArchive` | A `.gz` read while still being written ends in a decode error mid-line. `archiveEOF` is set with `pending` non-empty, so the fd is never released and every later sweep returns before the "changed on disk" check. The rest is never read. | test: 1,501 of 3,000 records after the archive was completed and swept 30 more times |
| **Fixed** D5 | `internal/agent/tailer/pipeline.go:101, 162` CRI stage | The CRI stage is capped with `WithMaxBytes(MaxEntryBytes)` and the library truncates an over-limit partial run without telling the callback. The record is cut with no `log.truncated`, no counter and no log line. | test: an 8,003-byte line split into P/F fragments exported as 4,004 bytes; attributes were `log.iostream` only; `LogOversizedDropped` unchanged |
| **Fixed** D6 | `internal/agent/tailer/gone.go:165-186` `drainGone`, `archive.go:381` | `drainArchive` returns on `archiveEOF` without consuming `pending`; `drainGone` then feeds `pending` as one line. A rate-limit-paused archive that is deleted ships its remaining lines as one record. | test: one record `line-2\nline-3\nline-4\nline-5\nline-6\n` |
| **Fixed** D7 | `internal/agent/tailer/archive.go:245-290` `openArchive` | The identity-changed arm resets `committed` but keeps the old stream's fed boundary. An archive replaced by one that feeds no line, then deleted, never settles: a false loss is counted and warned every sweep. | test: still tracked after 10 sweeps, `LogArchiveErrors` +9, nine "remainder lost" warnings |
| **Fixed** D8 | `internal/agent/tailer/replay.go:429-462` `findRotated` | Any `ReadDir`, `Stat` or `Open` error is reported as "not found", which `openSegmentSource` treats as permanent: it counts `LogPrefixLost` and retires the segment. Its own comment says EACCES/EMFILE/EIO keep the segment. | read |
| **Fixed** D9 | `internal/agent/tailer/read.go:162-165` `readFile` | A non-EOF read error returns before the path stat and rotation check, so a persistent EIO on the old inode hides a rotation to a healthy file. The error is counted and warned. | read |
| **Fixed** D10 | `internal/agent/tailer/tailer.go` sweep, `gone.go` | A new file deleted before its first open is dropped with nothing counted. Its data is unrecoverable either way; the defect is the silence. | test: nothing exported, entry gone, `LogUnresolvedLost` and `LogPrefixLost` unchanged |
| **Fixed** D11 | `internal/agent/journald/source_sdjournal.go:66-76` `openJournal` | `SeekTail` then `Previous` with the count discarded. When nothing matches yet (a unit that has not logged, an empty journal) the journal stays at the tail location. libsystemd 252 (the image's) then returns the newest match on the first `Next`, skipping the start of the first burst; 255 returns nothing until restart. Fix: `SeekHead` when `Previous` returns 0. | test on this host (255): the normally anchored reader read 3 new entries, the empty-anchored one 0. 252 behaviour read in its source. **Recheck:** In containers, 252 lost 2 of 4 new entries and 255 delivered none; with `SeekHead` both delivered all 4. **Fixed** that way: behind the newest match, or from the head when nothing matches. |
| **Fixed** D12 | `internal/agent/azurediag/kafka.go:250-254` | `-azure-start` is passed through `kgo.ConsumeResetOffset`, which also governs OFFSET_OUT_OF_RANGE. With the default `end`, a committed offset that aged out sends the group to the log end and the retained backlog is skipped. The flag is documented as applying only to groups with no commit. Fix: `ConsumeStartOffset` plus a reset to the start. | read (franz-go v1.22.5 `source.go`, `config.go`). **Recheck:** Narrower: a consumer that has already read resumes at the log start whatever the option. It takes a restart or rebalance onto an aged-out commit, or a truncated hub. Run against kfake: 0 of 5 retained records exported. Nothing is logged by default. **Fixed** with a reset to the log start before anything is read and to one minute back afterwards, not always to the start. A commit past the log end resumes at the start too, because a recreated hub cannot be told from a truncated one. Each reset is logged once and counted, also one of a reader that has received nothing yet. |
| **Fixed** D13 | `internal/agent/azurediag/azurediag.go:167-185` `consume` | Readiness clears on "the first healthy poll (even empty)", but `PollFetches` does not return for empty broker responses. A correctly configured quiet hub never reports ready. | read (franz-go buffers a fetch only if it has records or errors). Not run against a broker. **Recheck:** Run against kfake: still not ready after 12 s. An assignment, a successful fetch or an error-free poll is no substitute, because a client without read permission gets those too; a successful offset commit is. **Fixed:** ready after a received record, or a commit accepted for every assigned partition (an existing one is committed again unchanged, a refused one is retried), or 15 s in the group without a partition. A client that finds no hub never joins the group and stays not ready. |
| **Fixed** D14 | `internal/agent/azurediag/kafka.go:253` | In `end` mode a partition with no commit yet starts at the new log end after every restart, so records that arrive while the pod is down are skipped. The package doc says "duplicates, never loss"; `route/reoffer.go:41-46` accepts a first-run window only. | read. **Recheck:** Run against kfake: 0 of 4 records produced while stopped were exported. A hub created while the agent runs also loses what it received before discovery. **Fixed:** the starting offset is committed on assignment. If that commit or its lookup fails, a warning and `kubescrape_azure_commit_errors_total` report it, and it is retried until it is committed or a record arrives; until then the gap remains. A hub created but not yet discovered when the agent restarts still loses its earlier records in `end` mode, because the process start decides; this is documented. |
| **Fixed** D15 | `internal/agent/events/convert.go:289` `buildResource` | A plain `obj.UID != pod.UID` check. Kubelet events about static pods carry the manifest UID, the API server holds the mirror pod under another, so they are always refused as `uid_mismatch`. `promscrape/metaresolve.go` `isMirrorOf` already handles this. | read. Not run against a cluster. **Recheck:** Reproduced with a fabricated static pod, not a cluster. `isMirrorOf` accepts `config.mirror` or `config.hash`. **Fixed** by one rule for both, `kubemeta.Pod.AnswersFor`; checked with a real static pod on a kind cluster. |
| **Partly fixed** D16 | `internal/agent/promscrape/otlppoint.go:321, 389` | "Keep the last occurrence" dedupe follows `slices.SortFunc`, which is unstable past 12 elements. A histogram family repeated in one exposition exports a mix of both occurrences. Fix: `slices.SortStableFunc`. | test: 21 buckets listed twice gave `[1001 1 1 1 1 1 0 0 0 0 5 1 0 0 0 4 1 …]` where keep-last is `[1001 1 1 … 1]`. **Recheck:** The summary quantiles have the same sort. **Partly fixed:** both sorts are stable, so a bound or quantile listed in both occurrences takes the last value. One listed only in the first occurrence survives, because the deduplication is per bound. |
| **Fixed** D17 | `internal/agent/cumagg/render.go:268` `SpanSeconds` | Guards only `end <= start`. A span with no start time and a real end records the epoch offset as its duration. `tracesample` and `tailsample` guard `start == 0`; `transform/hostobj.go:537` has the same gap. | test: 1.798e9 seconds **Fixed:** in `SpanSeconds` and in the transform's `duration_ms`. |
| **Fixed** D18 | `pkg/promparse/parser.go:1477-1540` | Label values, names and HELP text are never checked for UTF-8. Invalid bytes become OTLP string attributes, which a strict receiver may reject for the whole payload. | test: `m{path="/caf\xe9"} 1` emitted, `malformed=0`. **Recheck:** Quoted names and the protobuf format are affected too. Prometheus aborts the scrape at such a line. |
| **Fixed** D19 | `pkg/promparse/parser.go:1105-1118, 1404-1465` | Malformed names and label blocks are emitted as samples. | test: `m{a="1",,b="2"} 3` gives a label named `,b`; `m{a="1"b="2"} 3` accepted; `<p>Error 404` gives a gauge named `<p>Error`; all `malformed=0`. **Recheck:** Partly wrong: Prometheus' classic parser also accepts `m{a="1"b="2"}`, and its labels come out right, so that case is not a defect. The others are errors in Prometheus. |
| **Fixed** D20 | `internal/agent/promscrape/otlppoint.go:227-269` | Cumulative points take the agent's start as `StartTimestamp` and the exposition's own timestamp as `Timestamp`, with no clamp. A sample stamped before the agent started ships with start after time. `cumagg.ClampStart` exists for this and promscrape does not call it. | read. **Recheck:** Reproduced for sums, histograms and summaries. Omit the start instead of clamping it: a start equal to the time on every point reads as a reset on every scrape. **Fixed:** `metrics.StartBefore` replaces `cumagg.ClampStart` and omits the start. The scrape point constructors, span metrics, the service graph, log-derived metrics and self-metrics all use it; in the last two, a clock stepped back also put the start at the time of every point. Accepted limit: a counter whose first export omits the start gets no baseline zeros, then or later, so `increase()` misses its first ramp. Zeros sent later would follow values already accepted and read as a reset. |
| **Fixed** D21 | `internal/agent/journald` cursor | The cursor is saved only after an export, so a unit that matches but stays quiet seeks the tail again on every restart and entries written in between are skipped. Same cause as D14. | read **Recheck:** **Fixed:** the starting position is saved as soon as the journal is open: the cursor of the newest match or, when nothing matches, the start time. If the clock is then set back and the agent restarts before its first export, entries stamped before that time are skipped. A write that fails is retried while the journal is quiet. |
| D22 | `internal/agent/events/events.go:541-568` | When the resume revision has expired, the retained batch is cleared and the re-list holds only each Event's latest state, so undelivered updates are lost. Moved here from section 2. | read |
| D23 | `internal/agent/events/events.go` `startResourceVersion` | The first start's revision is deliberately not saved, so events that arrive during a restart before the first successful export are skipped. | read |
| **Fixed** D24 | `internal/metrics/series.go:770-775` `streamStart` | After an outage longer than the series' maximum age, a counter deleted with an unexported value and then seen again emits baseline zeros before the old stream's last point. Moved here from section 4. | test: final value at T, zeros at T-120 s and T-60 s **Recheck:** The final point can also come from an export just before the deletion, when the outage ends inside the grace period. That case is fixed too. |

### 1.3 Resource bounds

| # | Where | Defect | Evidence |
|---|---|---|---|
| **Fixed** B1 | `internal/agent/transform/limits.go:968-1006` `boundedMaterialiser` | `zip()` is charged after it allocates and the pre-check looks at each argument alone, never rows × columns. | test: `zip(*([range(1<<20)] * 16))` allocated 296 MiB before the 128 MiB refusal; the cost scales with the column count. **Recheck:** `enumerate` is also charged afterwards. |
| **Fixed** B2 | same, `:979-987` | The element cap applies only to values with a `Len`. `string.codepoints()` and `bytes.elems()` have none. | test: `list(("x" * (4<<20)).codepoints())` allocated 390 MiB with no error, against a 1,048,576-element limit. **Recheck:** `sorted`, one-column `zip` and keyword arguments pass too. `l.extend(…)` and `f(*…)` stay unbounded. `reversed` had the same gap and is fixed with it; `string.elems()` has a `Len` and was always capped. `l.extend(…)` and `f(*…)` are documented residuals. |
| **Fixed** B3 | `internal/agent/transform/limits.go:24-55`, `rewrite.go` | List slicing copies uncharged, and the header says every growing construct is bounded. | test: 40 × `x[:]` of a 1Mi list allocated 656 MiB with no error; the same loop with `list(x)` was refused at 144 MiB. **Recheck:** A slice with a step also copies strings, bytes and tuples; without one those share memory and stay free. |
| **Fixed** B4 | `internal/regexcost/regexcost.go:41-64` `Insts` | A character class counts as one instruction but retains its whole rune table. Both regex caches (transform, attrs) are sized from this count. | test: `x` + `\pL` × 2700 (8.1 KiB) estimated at 2,701 instructions, retained 21.2 MiB |
| **Fixed** B5 | `pkg/kubemeta/relabel.go:153-199` `progCost` | Class ranges are charged once per class node. `regexp.Compile` also builds a one-pass program for an anchored pattern under 1,000 instructions, copying the ranges per instruction. | test: a 7.9 KiB `[…]{980}` costed 7,913 (limit 16,384) and retained 34.6 MiB; `\pL{980}` costed 2,062 and retained 8.7 MiB. **Recheck:** Charging the one-pass copies would refuse valid rules such as `[\p{L}\p{N}_]{1,63}`. Compiling with a leading `(?:)` avoids the one-pass program: 31 MiB retained becomes 69 KiB. The spec adds it to every anchored pattern and calls that no slower beyond noise, which was wrong: class-heavy patterns match faster, but an anchored alternation of 20 metric names went from 129 to 261 ns per hit, since the one-pass program served it. `regexcost.Compile` therefore adds it only when the one-pass program would hold more than 8,192 rune ranges, estimated from the parse tree. Plain patterns match as before, and the worst pattern measured just under that limit retains 210 KiB. |
| **Fixed** B6 | `pkg/kubemeta/relabel.go:113-132` `parseCost` (written earlier today) | Under `(?i)`, an octal upper bound (`[A-\777…]`) is not charged; only `\x` and non-ASCII runes are. | test: an 8 KiB pattern costed 8,010 and took 58 ms to cost, against 0.5 ms for plain text of that size. The equivalent `\x{1ff}` form is refused. **Recheck:** 24 ms on another run. At 128 endpoints per monitor that is an estimated 3-7 s per upsert. Ranges ending in ASCII, in any notation, stay uncharged so that no valid rule is refused; 8 KiB of them takes 2 to 7 ms to cost, depending on the notation (`A-\177` 1.7-2.8 ms, `A-~` 2.5-6.5 ms). |
| **Fixed** B7 | `internal/scrape/merge.go:298` `appendRelabelChain` | The merged chain is bounded by rule count and bytes only. The instruction-cost budget is per endpoint, at parse. The agent guide of the time (`docs/AGENTS-METADATA.md`, since removed) says cost has a merged-chain budget; `docs/CONFIGURATION.md` lists only rules and bytes. | read. **Recheck:** Run: 140 colliding monitors merged to 128 rules costing 2.05M against a per-endpoint limit of 16,384. |
| **Fixed** B8 | `internal/agent/transform/builtins.go`, `internal/agent/attrs/builder.go` regex caches | Neither bounds the time to parse a pattern. | test: `(?i)` + `[B-\x{1E942}]` × 500 (6.5 KB) took 2.3-3.3 s in one uninterruptible step, over the 2 s limit for a script |
| **Fixed** B9 | `internal/agent/promscrape/metabudget.go` `metaLookup` | Added while fixing B1-B8, from a CI failure. The lookup's deadline was set before its clock started, so a lookup that ran into the deadline could be charged slightly less than it used, and one more lookup was issued past the allowance. | test: `TestASpentAllowanceIsNotNegativeCached` failed 1 run in 2,000, and none in 6,400 with the clock started first. |

### 1.4 Behaviour and configuration

| # | Where | Defect | Evidence |
|---|---|---|---|
| **Fixed** C1 | `internal/agent/attrs/builder.go:449-481` `validateTemplate` | Any regex syntax error in the dry run is treated as a configuration error. A pattern composed around a value that is empty in the dry run does not compile, so a template that works in production is refused at startup. | test: `printf "^[%s]+$" (index .Pod.Annotations "chars")` refused with "missing closing ]"; `printf "%s{2}"` likewise. **Recheck:** The reverse also holds: a bad literal pattern in a branch the dry run does not take is accepted. |
| **Fixed** C2 | `cmd/kubescrape-agent/servicegraph.go:619-623` | `-service-graph-endpoint` with no shard count is refused even when the section names explicit endpoints, which the other arms exempt. | test: refused with "has no shard count"; the section alone validates and is enabled. **Recheck:** Exempt explicit endpoints; do not delete the check (section 5.2), because a test requires its message. |
| **Fixed** C3 | `internal/agent/promscrape/failures.go:109-120` `failureReason` | For a plaintext HTTP server net/http replaces the `RecordHeaderError` with `http.ErrSchemeMismatch`, which no arm matches. The scrape is counted `other` and gets no hint. | test: reason `other`, note empty, through a real `http.Client` |
| **Fixed** C4 | `internal/server/scrapeauth.go:215-249` | The secret lookup runs on the request context and every error other than not-found becomes a 502 with a counter and a warning, including the caller's own cancellation. | read. **Recheck:** Reproduced. Ignoring cancellations would hide a hung API server, where the caller's give-up is what ends the read. The read needs its own timeout. **Fixed:** The read runs apart from the request with a 5 s timeout, one at a time per ref, and shutdown cancels it. A timeout is counted, warned about and cached, also when every caller left first; a caller that leaves is recorded only as status 499. |
| **Fixed** C5 | `internal/services/services.go` | A Service's selector is honoured whatever its type. Kubernetes ignores the selector of an ExternalName Service. | read (no reference to the Service type in `services` or `scrape`). **Recheck:** Reproduced. Kubernetes' endpoint controllers return early for ExternalName. |
| **Fixed** C6 | `internal/scrape/targets.go:512` `containerPortByName` | Matches a named port without its protocol. The doc claims `FindPort`'s answer, and `FindPort` requires the protocol to match. | read; `FindPort` from memory. **Recheck:** Reproduced, and `FindPort` read: it requires the protocol, and since v1.32 it also searches native sidecars, which our docs and `/v1/explain` deny. Without a port annotation, declared UDP ports become targets too. |
| **Fixed** C7 | `internal/metrics/export.go:198-226` | The permanent-rejection branch never calls `series.rearm`, which only `retain` does. A counter first exported in a permanently rejected chunk loses its baseline zeros. `Registry.Export` re-arms on every error. | read. **Recheck:** Reproduced. Fix it together with D24, which it would make more frequent. **Fixed:** the chunk is re-armed after every failure. The baseline zeros are sent again only if nothing of the export was delivered: with routing, or with a payload split by size, one part can be refused after another was accepted, and zeros after an accepted value read as a counter reset. `Registry.Export` and transient failures had that defect already. A counter whose own part was refused then gets no zeros, and neither does one that shares a payload with an accepted part during a transient failure. An export that timed out after the collector stored it still counts as undelivered. |
| **Fixed** C8 | `internal/agent/promscrape/scraper.go:544`, `schedule.go:149-181` | A new target's `due` is set from a clock read after the first fetch, and the slack is a tenth of the interval. A slow first fetch makes the next tick "not due": one doubled gap. | read. **Recheck:** Reproduced: scrapes at 0.4, 4, 6 and 8 s for a 2 s interval. **Fixed** for a fetch shorter than the interval; one that outlasts it by more than the slack still costs a tick. |
| **Fixed** C9 | `internal/agent/servicegraph/reshard.go:717-719, 753` | `failing[name]` is set on any error, permanent ones included. The next push probes that shard first and returns before the healthy shares are sent. | read |
| **Fixed** C10 | `pkg/otlpsplit/otlpsplit.go:124-140` `abandonUnless` | The give-up latch never clears within a resource, so one scope with over-cap framing makes the remaining scopes of that resource accumulate into one over-cap part. | read. **Recheck:** Reproduced, and worse: scopes before the bad one are lost too. Clearing the latch per scope is unsafe (401 parts from one push). Send the good scopes first, then the bad ones. **Fixed** that way: the bad scopes of a resource share one part over the cap, which is counted. |
| **Fixed** C11 | `internal/cli/listen.go:41-47` `CheckListeners` | Trims the address before checking it; the bind uses the raw flag value. `-metrics-listen=" :9090"` passes `-check-config` and fails at bind. | read. **Recheck:** Reproduced. Ports such as `:99999` and `:abc` pass as well. |

## 2. Diagnostics only

Confirmed by reading. None changes what is collected or delivered, except where a
**Recheck** says so.

| Where | What |
|---|---|
| **Fixed** `internal/agent/promscrape/scraper.go:350`, `report.go:60` | `reportTargetSet` runs after the transform hook, so a hook that drops every target logs "the metadata service returned NO scrape targets". |
| **Fixed** `cmd/kubescrape-agent/summary.go:197-199` | Logs `shards` from `Replicas`, which is 0 for an explicit-endpoints ring. |
| **Fixed** `cmd/kubescrape-agent/main.go:1353` `startNodeInfo` | Omits `PollConfig.What`, so the warning names the Go type. |
| **Fixed** `internal/agent/promscrape/failures.go:262` `failureNote` | The `tls` note ignores the pipeline and names a monitor's `tlsConfig` for a kubelet scrape. |
| **Fixed** `internal/agent/otlpingest/lookup.go:237` `noteLookupFailed` | A sender's own cancellation is reported as a metadata-service outage. **Fixed:** Still reported, worded separately with the time since the push's enrichment began and with its own throttle, because the sender may have given up on a hung service. |
| **Fixed** `internal/scrape/targets.go:216-240` `ServiceDoor.podPorts` | Tests the ceiling before the duplicate check, unlike `podPorts`, so `/v1/explain` calls a duplicate 17th port "capped". |
| **Fixed** `internal/agent/debugtap/http.go:90-92` | No ticked signal box means no `signal` parameter, which the server reads as all three. |
| **Fixed** `internal/agent/journald/convert.go:131` | `SYSLOG_IDENTIFIER` is exported without the UTF-8 repair `sanitize` gives MESSAGE. **Recheck:** it also becomes `service.name` for entries without a unit. |
| **Fixed** `internal/agent/events/events.go:541-568` | The comment says clearing the retained batch "loses nothing". After the resume revision is compacted the re-list holds only each Event's latest state. **Recheck:** the loss itself is D22. **Fixed** in the comment only; D22 stays open. |
| **Fixed** `internal/agent/azurediag/azurediag.go:195` | The commit runs on the cancelled context at shutdown; the failure is suppressed and the successor re-reads the poll. Duplicates only. |
| **Fixed** `internal/agent/azurediag/kafka.go:434`, `kgolog.go:25` | Comments call v1.22.0 "the go.mod pin". `go.mod` pins v1.22.5. **Recheck:** `kgolog.go` says only "re-checked on v1.22.0". Check both claims against v1.22.5 before changing them. **Fixed:** the SASL logging claim holds. The other was wrong: v1.22.5 reports a rejected SASL credential as an unscoped fetch error after about 5 s of refusals, so the consumer is rebuilt. `docs/CONFIGURATION.md` said it never was. |
| **Fixed** `internal/cli/gates.go:36-40` | The comment says the warning carries `waited`; the code logs `elapsed`. **Fixed** by the comment sweep in #68, which removed that comment. |
| **Fixed** `internal/obs/metrics_tier.go:82` | Says every struct-shaped hook is sampled once through `PerPass`; `RegisterServiceGraphResharder` is not. **Fixed:** the hook is now sampled once per pass. |

## 3. Rejected claims

| Claim | Why it does not hold |
|---|---|
| `internal/server/targetwarn.go:248` `reportableUnresolved` reports a refused endpoint as "names a port the pod does not declare" | `servicemonitors.enforceFieldBounds` (`bounds.go:157`) clears `Port` and `TargetPort` on every refused endpoint, so the precondition is false for them. |
| `pkg/logattrs/logfmtvalue.go:67-73` `quotedValue` computes a wrong offset when the caller's buffer has spare capacity | `logfmt.Iterate` re-slices its input to `data[:len:len]` before handing out values. A test with 64 bytes of spare capacity decoded identically to one with none. |

## 4. Not verified

| Claim | Status |
|---|---|
| **Fixed** `internal/metrics/series.go:770-775` `streamStart`: a counter grace-deleted with an unexported value and re-observed can emit baseline zeros at or before the old stream's final point | Needs an outage longer than the series' maximum age. I did not build that scenario. **Recheck:** confirmed, see D24. |
| `internal/agent/tailer/read.go:150-213`: a copytruncate during a slow but successful mid-read flush goes unnoticed | A narrow interleaving; not reproduced, not disproved. |
| `internal/agent/otlpingest/lookup.go:383` `PodByUID`: a sender in a static pod that reports the manifest UID is not found, because the store is keyed by the API server's UID | Found while rechecking D15. Read, not run. |

## 5. Simplification opportunities

The facts behind each entry were checked (who calls it, whether the two sites
really match). Whether to act is a judgement, and the trade-off is stated
where there is one. `CODING_STANDARDS.md` asks for the simplest code above
all on cold paths.

### 5.1 Code with no production caller

Each has callers in tests only, or none.

| Where | What |
|---|---|
| **Fixed** `internal/agent/servicegraph/ring.go` | `Ring.Ownership`; `OwnerForTenant`'s tenant parameter (the sole caller passes `""`). **Fixed** in #79: `Ownership` moved to a test file, and `OwnerForTenant` folded into `Owner`. `TokenFor` keeps its tenant parameter, because a test checks it against the standard library |
| **Fixed** `internal/agent/servicegraph/processor.go:376, 386` | `Sweep` and `SweepAll` have identical bodies; `SweepAll` has one caller. **Fixed** in #79: `SweepAll` is removed |
| **Fixed** `cmd/kubescrape-agent/buildtags.go:101-141` | `optionalPipelineFlags`. **Fixed** in #79: moved to a test file, not deleted, because it guards the flags of every build variant |
| **Fixed** `pkg/logattrs/logfmtvalue.go` | `DecodeLogfmtValue`. **Fixed** in #79: removed; `LogfmtValueView` replaces it |
| **Rejected** `pkg/otlpsplit/otlpsplit.go:230, 397, 701` | The report-less `Logs`, `Metrics` and `Traces` wrappers. **Rejected** in #79: they are a reasonable public API for callers that do not need the report |
| **Fixed** `internal/logline/selector.go:95, 114` | `MatchContext.Cached` and `Store`. **Fixed** in #79: removed; the test uses `slot` and `claim`, as `Match` does |
| **Fixed** `internal/agent/promscrape/summarybatch.go:205` | The `summaryMetrics` table. **Fixed** in #79: moved to a test file |
| **Fixed** `internal/agent/promscrape/split.go:132` | The field `groupMapping.attr`: written, never read. **Fixed** in #79: removed |
| **Fixed** `internal/agent/attrs/attrs.go:539` | `ReservedPlumbingKeys`. **Fixed** in #79: moved to `export_test.go`, so that the external test keeps checking the exact set |
| **Fixed** `internal/agent/positions/positions.go:233` | `SetLogs` (production uses `SetLogsOwned`). **Fixed** in #79: removed |
| **Fixed** `pkg/cgroupid/cgroupid.go:23` | `Identity` (public package, so removal is an API change). **Fixed** in #79: removed; `Parse` replaces it |
| **Fixed** `internal/scrape/targets.go:137` | `ServiceTargets`. **Fixed** in #79: moved to a test file |
| **Partly fixed** `internal/servicemonitors` | `Index.Upsert`, `Index.UpsertPodMonitor`, `Index.Endpoints`, `AuthRefs.Len`. **Partly fixed** in #79: `Endpoints` and `AuthRefs.Len` are removed. **Rejected** for `Upsert` and `UpsertPodMonitor`: they are three-line wrappers with about 90 test uses across packages |
| **Fixed** `internal/agent/otlpexport/buffer.go:107`, `route/route.go:145` | `Buffer.Bytes`, `partialFailure.Errors` (the latter was named in the transport guide, since removed). `partialFailure.Errors` is removed; `Buffer.Bytes` remains. **Fixed** in #79: `Buffer.Bytes` is removed too |
| **Fixed** `internal/leader/leader.go:79` | `Namespace` is a one-line pass-through to `selfmeta.Namespace` with one caller. **Fixed** in #79: inlined into its caller, with the warning that a wrong namespace elects a second leader |
| **Fixed** `internal/agent/otlpingest/forwardstatus.go:23` | `GRPCForwardStatus` wraps its unexported twin. **Fixed** in #79: the twin is removed and the exported name stays, because the invariants page lists it |

### 5.2 Simplifications that also fix a defect above

| Where | Change | Fixes |
|---|---|---|
| **Fixed** `internal/agent/promscrape/targetauth.go` | One `resolveTLSRef` helper that resolves and refuses an empty value, run before the cache lookup | S3 |
| **Fixed** `internal/agent/otlpingest/automode.go:144-172` | Drop `foreignPointID`/`tokenIs` and call `resolvableToken` + `foreignID`, the path the split already takes | S4 |
| **Fixed** `internal/agent/servicegraph/reshard.go:746` | Use the router's `joinExportErrs` | D1 |
| **Fixed** `internal/agent/tailer/replay.go:144-180, 429-462` | `findRotated` returns the open, verified file and an error that separates "absent" from "could not look"; the file is no longer opened twice | D8 |
| **Fixed** `internal/agent/tailer/archive.go:40-62, 245-290` | One `restartArchive` helper for the two hand-written "archive replaced" resets | D7 |
| **Rejected** `cmd/kubescrape-agent/servicegraph.go:619-624` | Delete the flag-level refusal that `ReshardConfig.Validate` repeats. Loses the message that names the flag. **Recheck:** rejected, see C2. **Rejected** in #79: a test requires the message that names the flag. C2 is fixed by exempting explicit endpoints | C2 |
| **Partly fixed** `internal/agent/promscrape` batchers | One point writer per kind in `otlppoint.go`, giving the start-time rule a single home. **Recheck:** the constructors in `otlppoint.go` can hold it without this change. The rule is there now; one writer per kind is not done. **Open:** the writers are tracked in #80 | D20 |
| **Fixed** `internal/regexcost` | One shared bounded regex cache for transform and attrs (`transform/builtins.go:92-215`, `attrs/builder.go:276-357`). **Recheck:** share only the estimate and the compile step; in one cache, scripts could evict template patterns. Both callers and relabelling now share `pkg/regexcost`, moved there so that `pkg/kubemeta` may import it | B4, B5, B8 |

### 5.3 Duplicates

| Where | What |
|---|---|
| **Fixed** `internal/agent/spanmetrics/spanmetrics.go:553-583`, `servicegraph/processor.go:260-284` | `tap` and `pairTap` are the same type over a different consumer. **Fixed** in #79: both use `cumagg.Tap` |
| **Fixed** `internal/agent/servicegraph/reshard.go:479`, `internal/obs/metrics_tier.go:142` | `ReshardStats` and `obs.ServiceGraphReshardStat` have the same fields and are copied one by one; a conversion suffices. **Fixed** in #79: converted. Both types stay, because of the import direction |
| **Fixed** `cmd/kubescrape-agent/main.go:981-992` | `transform.Parsed` and `tailer.ParsedLine` are identical structs copied field by field; a conversion suffices. **Fixed** in #79: converted. Both types stay, because of the import direction |
| `internal/agent/promscrape/batch.go`, `splitbatch.go`, `cadvisorbatch.go`, `summarybatch.go` | The same `reset`/`take`/`count`/`size` lifecycle and near-identical `addNumber`/`addHistogram`/`addExponential`/`addSummary` bodies. **Open:** tracked in #80 |
| **Rejected** `internal/agent/promscrape/convert.go:139-181, 340-464` | `histAcc`/`summAcc`, `hist()`/`summ()` and their flush arms are parallel copies. **Rejected** in #79: they differ in exemplars, sizing and memos, and merging them needs generics on a per-sample path |
| **Fixed** `internal/agent/promscrape/kubelet.go:151-186`, `failures.go:243-252` | A kubelet 401/403 is explained twice, by `reportKubeletRefusal` and by `failureNote`. **Fixed** in #79: only the repeating `scrape failed` line remains, with the remedy for its status |
| **Rejected** `internal/agent/promscrape/metaresolve.go:167-181, 234-250` | `resolveContext` and `fillIdentityResource` only forward to their `…Created` versions. **Rejected** in #79: without the wrappers, an already long positional call gets longer |
| **Rejected** `internal/server/targetdedup.go:337-392` | `offerServiceMonitor` and `offerPodMonitor` share their tail. **Rejected** in #79: they already share `offerNew`. Sharing the rest needs a closure to save about 3 lines |
| **Rejected** `internal/scrape/targets.go:243-280, 381-400` | Each endpoint is resolved twice (`MonitorTargetURL`, then `MonitorTargets`) and a slice is returned for at most one target. **Rejected** in #79: resolving the URL first is deliberate, so that a repeated endpoint costs no target with its pod document. Returning a single target would change about 45 test calls to save about 10 lines |
| **Rejected** `internal/scrape/targets.go:353`, `servicemonitors/endpoint.go:434` | `monitorScheme` repeats `canonicalScheme`, which parse has already applied. **Rejected** in #79: it is unreachable today, but keeps a future caller that skips the parser from sending credentials in cleartext |
| **Partly fixed** `internal/servicemonitors/index.go`, `podmonitors.go`, `parse.go:154` | The two monitor kinds are mirrored method by method, with a five-method `monitorSpec` interface bridging two near-identical spec structs. **Partly fixed** in #79: the two spec structs embed `specCommon`, and `monitorSpec` has three methods. The endpoint lists stay apart, because a struct with both would decode the other list without its cap. The index methods are still mirrored |
| `internal/agent/otlpingest/split.go:246-264`, `pkg/otlpsplit/otlpsplit.go:604` | A second copy of `copyMetricShell`. **Open:** tracked in #80 |
| `internal/agent/otlpingest/depth.go`, `decodedsize.go` | `nestingOver` repeats `wireFields.next`'s wire walk. **Open:** tracked in #80 |
| **Rejected** `internal/agent/route/route.go:456-567` | `ExportLogs`, `ExportMetrics` and `ExportTraces` differ only in pdata accessors (a generic helper must keep the uncopied fast path allocation-free). **Rejected** in #79: `ExportTraces` also has errors for exporters without trace support, and a generic form needs about six accessors |
| **Rejected** `internal/agent/otlpexport/otlpexport.go:658-870`, `rawsend.go:128-192` | Two send implementations per signal (benchmark before merging: hot path). **Rejected** in #79: they differ in codec check, splitting and buffering, on a hot path |
| **Rejected** route, transform, otlpingest, servicegraph, spanmetrics | The exporter interfaces are declared again in each package. **Rejected** in #79: interfaces declared by their consumers are idiomatic Go |
| **Partly fixed** `internal/agent/otlpexport/report.go:98-203`, `azurediag/auth.go:169-256`, `promscrape/scraper.go:318-446` | Three hand-written copies of the first-loud, throttled, recovery-line shape `logdedupe.Outage` provides. **Partly fixed** in #68: `report.go` uses it; `auth.go` and `scraper.go` remain. **Partly fixed** in #79: `scraper.go` uses it too. **Rejected** for `auth.go`: it saves nothing there, and one throttle could hide the change from a stale token to no authentication |
| **Rejected** `internal/metrics/registry.go:640-660`, `internal/agent/cumagg/cumagg.go:507-523` | Outage narration around `logdedupe.Outage` written twice. **Rejected** in #79: the messages and the shutdown behaviour differ, and sharing saves about 5 lines |
| `internal/metrics/labels.go:45-89`, `internal/agent/cumagg/render.go:62-130` | Label truncation written twice. **Open:** tracked in #80 |
| **Rejected** `cmd/kubescrape-agent/main.go:108-150`, `cmd/kubescrape/main.go:83-104` | The self resource is built twice. **Rejected** in #79: the two differ on purpose in node name and instance |
| **Fixed** `cmd/kubescrape-agent/azure_enabled.go:37-53`, `azurediag/sources.go:69-72`, `kafka.go:99` | The namespace/connection-string rule and its message are written twice. **Fixed** in #79: both use `azurediag.ValidateNamespaces` |
| **Partly fixed** `internal/agent/journald/journalfiles.go:71-138`, `pkg/cgroupid/cgroupid.go:109-151` | Three hex-id validators. **Partly fixed** in #79: journald has one all-hex check. The one in `cgroupid` stays apart on purpose: a machine id is not a pod UID |
| **Partly fixed** `internal/agent/azurediag/auth.go:82-86`, `kafka.go:164-170` | `readTrimmed` twice; `decode.go:143` `skipWS` is `bytes.TrimLeft`. **Partly fixed** in #79: `skipWS` is replaced. **Rejected** for `readTrimmed`: the claim is wrong, there is one function and one inline read |
| **Rejected** `internal/agent/transform/engine.go:279-374` | Seven near-identical `RemoveIf` closures across the three prune helpers. **Rejected** in #79: the generic helper is harder to read and saves about 8 lines |
| **Fixed** `internal/agent/transform/hostobj.go`, `hooks.go` | Sixteen types each hand-write `Freeze`/`Truth`/`Hash`; an embedded base would supply them. **Fixed** in #79: 14 types embed `hostValue`. `attrsView` and `roAttrsView` keep their own methods, because their `Hash` message differs |
| **Fixed** `internal/cli/grpclog.go:155-219` | Fourteen logger methods; the Info and Warning trios are identical. **Fixed** in #68 |
| **Fixed** `internal/obs/runtime.go:134, 227` | Two `http.Server` literals that differ in `WriteTimeout`. **Fixed** in #79: both use `newServer`; only metrics sets a `WriteTimeout` |
| **Fixed** `internal/manifestcheck/helpers.go:81`, `manifestcheck.go:162` | The same directory walk twice. **Fixed** in #79: both use `filesUnder` |
| `internal/agent/logchain/resolver.go:126-237` | The record/lifted/resource rank order is spelled four times. **Open:** tracked in #80 |

### 5.4 Larger restructurings, each with a cost

| Where | Change | Cost |
|---|---|---|
| `internal/agent/otlpingest/decodedsize.go` | 27 hand-written size walkers → one table-driven walk, as `promscrape/protoparse.go` `protoSizeWalk` does (~200 lines) | Must keep S1's fix and the estimator's "never under-count" property. **Open:** tracked in #78 |
| **Fixed** `pkg/metaclient/cache.go:216-232`, `client.go:543, 564` | Replace reflection with generics | None found; the coding standards ask for it. `otlpingest/decodedsize.go` and `cmd/kubescrape-agent/config.go` also import `reflect`. **Fixed** in #68, `config.go` included; `decodedsize.go` still imports it |
| **Rejected** `internal/agent/transform/reload.go` | Drop fsnotify and keep the 30 s poll (~50 lines) | Pickup delayed to one poll interval; the transport guide, since removed, promised watching. **Rejected** in #79: pickup goes from about 100 ms to up to 30 s, two documentation pages promise the watch, and the tailer needs the dependency anyway |
| **Rejected** `internal/agent/transform/limits.go:838-936` | Upper bounds at the leaves instead of four exact render-length functions (~70 lines) | `str()` of a container near the ceiling is refused earlier than strictly needed. **Rejected** in #79: it could refuse values from about a quarter of the limit, and a test requires exact sizes |
| **Fixed** `internal/agent/events/flush.go`, `events.go`, `replay.go` | Remove the bookmark machinery (~70 lines); the code's own comment says Event watches are not sent bookmarks | No position advance on an idle cluster if a server did send them; the optional-pipelines guide, since removed, stated a bookmark rule. **Fixed** in #79: removed. If a server did send bookmarks, an idle position could still age out; the next start then relists and filters by the watermark |
| **Rejected** `internal/agent/events/flush.go:291-337` | Clamp `BatchSize` to `maxRetained` in `New` and drop `retainCap`/`flushAt` (~35 lines) | Batch sizes over 8,192 are clamped. **Rejected** in #79: it halves the documented limit of 16,384 and removes the room to buffer during an outage |
| **Fixed** `internal/agent/positions/positions.go:347-382` | `json.Marshal` instead of hand-assembled JSON with a cached section (~50 lines). Its justification (a write per journald batch) is stale: `cursorPersistEvery` is 10 s | More allocation per cursor write at thousands of files. **Fixed** in #79. Accepted cost: each cursor save encodes the log section again |
| **Fixed** `internal/agent/logchain/chain.go:193-292`, `tailer/flush.go:195-206` | Drop the `perRecordRules` promise and create the scratch state on first need (~50 lines) | Loses a drift warning for a condition the comment calls impossible. **Fixed** in #79: the promise, its warning and the scan over files on each flush are gone |
| **Rejected** `internal/agent/cgroupstats/readdir_linux.go` | `os.ReadDir` instead of the getdents64 parser (167 lines) | Loses a measured saving that a test pins. Probably leave. **Rejected** in #79: it loses the measured, tested allocation saving |
| `internal/agent/route/nsmemo.go` | Call the glob scan directly (~45 lines) | Per-resource hot path, no measurement either way. Measure first. **Open:** tracked in #80, which measures it |
| **Rejected** `internal/agent/promscrape/protoparse.go:970-1105` | Lower `maxProtoMessageBytes` and delete the decoded-size walker (~130 lines) | Refuses legitimate 1-4 MiB families. A product decision. **Rejected** in #79: it refuses legitimate families, and each refusal fails the rest of that scrape |
| **Rejected** `internal/scrape/targets.go:978-1078` | Maps instead of `servicePortIndex`'s hand-built chains (~40 lines) | A few allocations per annotated Service. **Rejected** in #79: it allocates per distinct name and number, and matches still need merging in port order |
| `pkg/kubemeta/annotations.go:354-420` | One sorted pass for the over-budget path, shared with labels (~40-50 lines) | Loses a speed-up on a path only over-budget objects reach. **Open:** tracked in #80 |
| **Fixed** `cmd/kubescrape/trim.go:92-155` | A keep-list instead of a drop-list (~25 lines) | New upstream fields are dropped by default, which is the safer direction. **Fixed** in #79: the pod spec has a keep-list. Object metadata is trimmed as before |
| **Fixed** `cmd/kubescrape/startup.go:147-180` | `HasSyncedChecker().Done()` (client-go v0.38) instead of a 100 ms poll | None found. **Fixed** in #79: the self-pod lookup waits on the pod registration's channel. `waitForCaches` still polls, because that prints the pending-gate warnings |
| **Fixed** `cmd/kubescrape-agent/config.go:194-290` | A table for the seven "must be positive" checks, as `cmd/kubescrape/validate.go` has | Each message is long and distinct, so the saving is small. **Fixed** in #68 |
| **Fixed** `internal/config/duration.go:37-57` | Two functions instead of functional options for one boolean (~15 lines) | A few call sites change. **Fixed** in #79: `Duration` and `PositiveDuration` |

### 5.5 Small leftovers

- **Fixed** `internal/agent/tailer/read.go:424, 446`: `!f.compressed` is always true there. **Fixed** in #79: the checks are removed.
- **Fixed** `internal/agent/tailer/tailer.go:569-609`: the debounce timer can be a nil channel set by `time.After`. **Fixed** in #79: done as described.
- `internal/agent/tailer/flush.go:29-92`: `logGrouper` keeps two maps where one keyed by scope covers both. **Open:** tracked in #80.
- **Rejected** `internal/agent/otlpingest/httpbody.go:420-437`: `openGzip`'s fallback for a missing gzip compressor, which grpc registers in its own init. **Rejected** in #79: it is unreachable today, but gives a safe default if the registration ever goes away.
- `internal/agent/otlpingest/logchain.go:613-668`: `dedupeResourceKeys` builds two maps. **Recheck:** #79 rejected this because wide resources without duplicates would run the removal pass. That was wrong: comparing the map's length with the attribute count shows that no key repeats, so they need not run it. It needs a benchmark. **Open:** tracked in #80.
- **Rejected** `internal/agent/otlpexport/otlpexport.go:493, 564`: a protocol default arm and a certificate-pair guard that `Validate` already refuses. **Rejected** in #79: they are unreachable today, but turn a future caller that skips `Validate` into a clear failure.
- `internal/agent/logchain/resolver.go:282-335`: `LowerSeverity`'s ASCII loop repeats `strings.ToLower`. **Open:** tracked in #80.
- **Fixed** `internal/agent/attrs/builder.go:214-250`: `overMap` and its closures go away if a nil config becomes `&Config{}`. **Fixed** in #79: `mergeConfig` replaces nil configs, and `overMap` is gone.
- **Fixed** `internal/cli/cgroup.go:144-162`: `unescapeMountinfo`'s results are compared only with paths that contain nothing to unescape. **Fixed** in #79: removed. The shadowed-mount warning shows the path as the kernel escapes it.
- **Fixed** `internal/store/store.go:451-472`: `cloneOwnerRefs` against `OwnerReference.DeepCopyInto`. **Fixed** in #79: it uses `DeepCopyInto`.
- **Rejected** `internal/agent/azurediag/sources.go:316-361`: `disambiguateGroups`' collision refusal is reached only by a test that calls it directly. **Rejected** in #79: it is unreachable today, but turns a future mistake into a clear failure.

## 6. Where the proof tests are

The tests are not in the repository. They were written as `zz_audit*_test.go`
files in a scratch copy of the tree and run with
`go test -tags=journald,azure,events -run TestAudit`. Each defect marked
**test** above has one; turning it into a regression test means asserting the
correct behaviour where the scratch test only logged what happened.
