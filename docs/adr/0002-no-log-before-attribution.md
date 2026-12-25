# A container log is not read until its metadata resolves

A container's log file stays tracked but unread until the metadata service has answered
for its container ID, so every exported record carries its full identity. To make that
answer arrive, the service holds a lookup for an unknown ID until the ID appears or the
wait budget ends, and keeps deleted pods resolvable for a while. An agent can see a
container about a second before the kubelet reports it, and a CronJob's container can be
gone before anyone asks.

## Considered Options

- **Wait a bounded time, then export unattributed.** Rejected: the records can never be
  repaired afterwards, and tenant routing and log rules select on the attributes they
  would lack.
- **Export at once and attach metadata when it arrives.** Rejected for the same reason:
  the first lines of every container would be the unattributed ones.

## Consequences

- A metadata-service outage delays logs instead of losing them. The exception is a file
  deleted before it resolves, which is lost and counted in
  `kubescrape_log_unresolved_lost_total`.
- The service holds open requests on an unauthenticated route, so their number is capped
  and the excess is refused as retryable.
- The lookup blocks the tailer's one goroutine
  ([0004](0004-one-goroutine-tails-every-file.md)), so unresolved files are retried on a
  jittered backoff and not on every sweep.
