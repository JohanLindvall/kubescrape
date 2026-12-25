# Application-facing listeners and metadata routes are unauthenticated

The OTLP listeners that applications push to, on the node agent and on the trace tier,
take no credential, and neither do the metadata service's routes. Every instrumented
pod is a sender and every agent is a metadata client, so a credential would have to
reach every workload in the cluster. Only what would be worse to expose is guarded:
Secret material (`/v1/scrape-auth`) and the trace tier's internal hop by a bearer token,
and the debug routes that show data by a token or a local connection.

Because nothing at these listeners can tell an honest claim from a forged one, a
sender's own Kubernetes identity (`k8s.namespace.name` and its siblings) is removed at
first receipt and set again only from kubescrape's lookup. Tenant routing keys on that
resolved namespace and on nothing the sender declares.

## Considered Options

- **Require a credential from every sender.** Rejected: distributing and rotating one
  for every instrumented pod is not a cost most clusters will pay.
- **Keep the sender's declared identity and let enrichment overwrite it.** Rejected:
  enrichment has nothing to correct on a resource it cannot resolve, so a declared
  namespace would be exported under another tenant's endpoint and headers.
- **Refuse to enrich a resource that resolves to another node.** Rejected: it breaks
  honest senders (the trace tier, a receiver behind a Service) and leaves a victim on
  the same node reachable.

## Consequences

- Routing is not a tenant isolation boundary. A pod can read another pod's
  `container.id` from the metadata service, push it, and be attributed to that pod's
  namespace. This is
  [accepted residual 1](../CONFIGURATION.md#accepted-security-residuals).
- An honest sender that cannot be resolved loses the `k8s.*` attributes it declared.
- NetworkPolicy is the operator's lever, and by default it admits every pod.
- The metadata routes must serve nothing secret: annotations that embed an applied
  object are stripped from responses.
