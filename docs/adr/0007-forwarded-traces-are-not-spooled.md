# Forwarded traces are never spooled

Whether a payload may enter the disk buffer depends on who still holds a copy. A trace
that kubescrape is forwarding is still held by the application that pushed it, so both
the export to the collector and the internal hop are synchronous: a failure is returned
to the sender, whose retry is the recovery. Spooling would acknowledge spans that have
not shipped and remove the only other copy. On the internal hop, a replayed spool would
also make the owner count the same spans twice in its cumulative edge and span metrics.

The one exception is a trace the tail sampler has decided to keep. Its sender was
acknowledged when the spans were buffered
([0008](0008-tail-sampling-acks-before-deciding.md)), so the export marks the payload as
owned (`otlpexport.Own`) and it is spooled like a log batch.

## Considered Options

- **One disk queue for every signal.** Rejected for the reasons above.
- **Retry on the internal hop.** Rejected: the retry holds the entry shard's in-flight
  slot, and the application retries the whole push anyway.

## Consequences

- `-buffer-dir` does not make forwarded traces durable. Their durability is the
  application SDK's retry.
- A push whose shares reach some owners and not others is retried whole, so the owners
  that accepted receive and count their share again. A shard whose last hop failed is
  sent its share first, which confines the double count to the push that discovers the
  failure.
- Pushed logs and metrics are not covered by this decision: with `-buffer-dir` they are
  acknowledged at the spool.
