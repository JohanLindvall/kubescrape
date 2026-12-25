# Scraping is node-local

The metadata service derives scrape targets per node from the pods that run there, and
each agent scrapes only the pods on its own node. A pod is on exactly one node, so
every target has exactly one scraper without sharding, target allocation or leader
election. Annotations, PodMonitors and ServiceMonitors that select pod-backed Services
all resolve to pods and are supported.

## Considered Options

- **Distribute targets across agents by hashing or clustering.** Rejected: it adds
  membership and rebalancing to solve a problem node affinity does not have.
- **Support the Probe CRD and Services without pods.** Rejected: such a target has no
  node, so scraping it once needs a cluster-wide owner election that the model has no
  place for. Without one, every agent that can reach the target scrapes it.

## Consequences

- Probes, and Services backed by anything other than pods, are not scraped.
- A node's metrics stop when its agent does. No other agent takes its targets over.
