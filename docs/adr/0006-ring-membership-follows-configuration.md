# Shard ring membership follows configuration, not liveness

Every shard of the trace tier computes the same ring from the StatefulSet name, the
configured shard count and the tokens per shard. Nothing is discovered or gossiped, and
a shard that is down keeps its arc: pushes that carry one of its traces fail until it
returns. A trace's owner must not change while its spans are arriving, and a restart is
the commonest reason a shard is briefly away.

## Considered Options

- **Hand a dead shard's arc to its neighbours.** Rejected: every restart would then
  split the traces in flight on both shards, breaking pairs and feeding the tail
  sampler fragments, with every shard reporting success.
- **Gossip-based membership.** Rejected: StatefulSet ordinals already give a fixed,
  nameable member set, so a membership protocol would add only the failure above.

## Consequences

- One shard down fails every push that touches its traces, including the spans in that
  push that healthy shards own.
- The shard count is part of the ring's definition. It changes through a rollout of the
  whole tier, not `kubectl scale`: two shards that disagree about it route the halves
  of one request to different owners.
- The token derivation is frozen and pinned by a known-answer test. Changing it splits
  traces for the length of a rolling update.
- The tier is a StatefulSet for its stable names. It claims no storage.
