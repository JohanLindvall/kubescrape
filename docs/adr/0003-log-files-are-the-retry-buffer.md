# The log files on disk are the retry buffer

The tailer advances a file's commit frontier only when a batch is acknowledged or its
loss is counted, and never past lines still held for multi-line joining. A failed export
keeps nothing in memory: the files are re-read from their commit frontiers. Delivery is
therefore at-least-once with flat memory, and the node's own log files are the queue.

## Considered Options

- **Advance the position on read and send from a queue.** Much simpler, and rejected:
  whatever is in flight at a crash is lost.
- **Queue unacknowledged records in memory and commit on acknowledgement.** Rejected:
  it moves the same accounting into the queue and holds every unsent record in memory
  during an outage.

## Consequences

- A failed export is followed by duplicates, never by a gap.
- An outage that outlasts log rotation loses what rotated away. `-buffer-dir` is the
  opt-in answer: a batch then counts as acknowledged once it is fsynced to the local
  spool, and the spool owns the retries.
- A batch the collector rejects definitively is dropped and counted in
  `kubescrape_log_permanent_dropped_total`, and the commit frontier advances. Retrying
  it would stop every file on the node, because one goroutine serves them all
  ([0004](0004-one-goroutine-tails-every-file.md)).
