# Kubernetes metadata comes from one central service

Only the metadata service (`cmd/kubescrape`) watches the Kubernetes API. Node agents
resolve containers, pods and scrape targets from it over HTTP and hold no Kubernetes
credentials beyond the kubelet's own endpoints. This costs the API server one watcher set
per service replica instead of one per node, and it lets a lookup wait for a container the
kubelet has not yet reported ([0002](0002-no-log-before-attribution.md)).

## Considered Options

- **An informer in every agent**, narrowed to its node. Rejected: the API-server load
  grows with the node count, and a node-local cache races pod startup, so the first
  lines of a short-lived container go out unattributed.

## Consequences

- Agents depend on the service being reachable. An outage delays the logs of newly
  discovered containers, and scraping goes on from the last target list for a bounded
  time only.
- An agent built without the `events` tag must not link client-go. `make verify-tags`
  fails the build if it does.
