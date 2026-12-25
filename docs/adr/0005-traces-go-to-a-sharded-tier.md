# Applications push traces to a sharded tier, not to the node agent

Traces are received only by the trace tier, an opt-in StatefulSet. The shard that
receives a push forwards each span over the internal hop to the shard that owns its
trace, so one process sees the whole trace. The DaemonSet agent accepts no traces. The
spans of one request come from pods on different nodes, and pairing a client span with
its server span, or deciding whether to keep a trace, needs all of them in one place.

## Considered Options

- **Receive traces on the node agent and forward a trimmed copy of the client and
  server spans to a pairing tier.** Rejected: it yields service-graph edges but can
  never support tail sampling, which needs every span of the trace at full fidelity.
- **Derive what a node can and add it up in the backend.** Rejected: a node holds half
  of every edge, and no later aggregation completes one.

## Consequences

- The tier is a cluster-wide dependency for traces. While it is unreachable, every
  application's trace export fails; there is no per-node fallback.
- Most spans cross the network twice at full size: application to entry shard, then
  entry shard to owner.
- Applications point their SDKs at the tier's Service for traces and at the node agent
  for logs and metrics.
