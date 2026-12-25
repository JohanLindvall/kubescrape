# Tail sampling acknowledges spans before deciding

The owning shard acknowledges a span as soon as it is buffered in memory for the
decision window. Spans that are buffered but not yet decided are lost if the shard is
killed. This is the one place where kubescrape acknowledges data it has neither
delivered nor made durable.

## Considered Options

- **Hold the push open until the trace is decided.** Rejected: each push would occupy a
  receiver slot for the whole window, which stalls every sender in the cluster.
- **Spool spans to disk as they are buffered.** Rejected: it puts an fsync in the
  acknowledgement path, and a FIFO queue cannot retire a payload until every trace in
  it has been decided.

## Consequences

- The exposure is bounded by `maxSpans` and by roughly one decision window, and
  `kubescrape_tail_sampling_buffered_spans` shows what a kill would lose at that
  moment. A graceful stop decides and exports everything buffered.
- The bounds decide the oldest traces early; they never evict undecided spans.
- A `maxSpans` that cannot fit in the container's memory limit is refused at startup,
  because the likeliest kill is the out-of-memory one this buffer would cause.
- A decided keep is nobody else's to retry, so it is spooled when `-buffer-dir` is set
  ([0007](0007-forwarded-traces-are-not-spooled.md)).
