# A panic ends the process

Neither binary contains `recover()`, and the gRPC servers have no recovery interceptor.
A panic is a bug, and a crash reports it where an operator looks: the pod restarts and
CrashLoopBackOff is visible. It costs almost no data, because every producer is built
to resume after a hard kill (log positions, the journal cursor, the events position and
the disk buffer all re-read from a lower bound). A recovered panic would leave one
pipeline dead inside a process that still answers `/readyz` and exports its own
metrics.

## Considered Options

- **A recovery interceptor on the gRPC receivers.** Rejected: it turns a crash into the
  silently dead pipeline described above, on the path where a panic most likely means a
  parsing bug.

## Consequences

- A panic reachable from a receive path is fixed where the input is parsed or
  converted, with a bounds or shape check. Catching it is not an accepted remedy.
- `net/http` recovers a handler panic and grpc-go does not. The same malformed push
  therefore drops one connection over HTTP and ends the process over gRPC, on listeners
  that are unauthenticated ([0009](0009-unauthenticated-listeners.md)). The difference
  is accepted.
- The one loss a crash causes by design is the tail sampler's undecided spans
  ([0008](0008-tail-sampling-acks-before-deciding.md)).
