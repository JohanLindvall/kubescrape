# One goroutine tails every log file and exports inline

A single sweep goroutine reads every log file on the node, joins multi-line records,
exports and commits. Reading never overlaps delivery. With one synchronous owner, the
state behind the commit frontier needs no locks and no hand-off protocol, and tests can
drive every interleaving of rotation, truncation and export failure.

## Considered Options

- **A goroutine per file feeding a queue.** Rejected: acknowledgements must then travel
  back through the queue to each file, which is the accounting
  [0003](0003-log-files-are-the-retry-buffer.md) avoids.
- **Export in the background while the sweep goes on.** Rejected: every path that
  changes a file's state (rotation, truncation, removal, shutdown) must first settle
  the export in flight, and a path that forgets loses data silently.

## Consequences

- Log collection on a node is limited to one core.
- Anything that blocks the goroutine stalls every file, so each blocking call has a
  budget: bytes read per file per sweep, the metadata wait, the export retries.
- An operator who needs reading to continue during a slow export sets `-buffer-dir`,
  which turns the export into a local append.
