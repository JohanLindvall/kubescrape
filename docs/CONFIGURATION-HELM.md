# Configuration: Helm values

[Configuration index](CONFIGURATION.md) · [values.yaml](../charts/kubescrape/values.yaml)

- [Helm values](#helm-values)
- [Complete example](#complete-example)

## Helm values

The commonly-tuned flags above map to values (the rest are reachable via `agent.extraArgs`/`service.extraArgs`); `agent.config` is rendered verbatim into the
single mounted `-config` file (with a checksum annotation, so config changes
roll the DaemonSet). `agent.extraVolumes`/`agent.extraVolumeMounts` cover
the mount `-transforms-file` needs: its dedicated ConfigMap, mounted as a
directory (not `subPath`). The events/Azure singleton runs the same processing
chain and takes the same pair as `events.extraVolumes`/`events.extraVolumeMounts`
(with the flag in `events.extraArgs`); the trace tier's are
`serviceGraph.extraVolumes`/`serviceGraph.extraVolumeMounts`. See
[charts/kubescrape/values.yaml](../charts/kubescrape/values.yaml) for the
full annotated list.

`agent.logsExcludeNamespaces` is **null by default, and null is not empty**.
Left unset, the chart excludes this release's own namespace *plus* the namespace
of the one in-cluster **logs** destination — `agent.config.export.logs.endpoint`
when set, otherwise `agent.otlp.endpoint`, since a non-empty per-signal endpoint
REPLACES the base rather than adding to it (so with `export.logs` set, the flag
base receives no logs at all and excluding its namespace would stop collecting
logs it never caused) — read as
the dot-separated label immediately *before* `svc`, falling back to the second
label for a bare `<svc>.<ns>` (e.g. `monitoring` for the default
`otel-collector.monitoring:4317`). The two rules coincide for
`<svc>.<ns>.svc…` and diverge for a StatefulSet's per-pod address:
`otel-collector-0.otel-collector.observability.svc.cluster.local` excludes
`observability`, not the service name `otel-collector`. Tailing either is a
feedback loop that amplifies exactly when the collector is already struggling,
and the two are not the same namespace whenever the default endpoint is kept in
a release installed somewhere else. In-cluster means `service.namespace` or
anything under `.svc` — that is what makes the label a namespace; an external
endpoint (`otel.grafana.net:443`) adds nothing, since reading its second label
as a namespace silently stopped tailing any workload that happened to run in a
namespace of that name. Set the value to a list to name the namespaces
yourself, or to an explicit `[]` to exclude nothing — which is the one thing
the old `[]` default could not express, since it was indistinguishable from
"unset".

`agent.cgroupStats.enabled: true` renders more than a flag: the agent gets the
host's `/sys/fs/cgroup` bind-mounted read-only at `root` (default
`/host/sys/fs/cgroup`, beside the container's own `/sys/fs/cgroup` rather than
over it, so the agent can still read its own memory limit), because the sampler
has nothing to read without it. `interval` maps to `-cgroup-stats-interval` and
`root` to `-cgroup-stats-root`, which is always rendered.

`azure.enabled: true` rides in the same singleton Deployment as
`events.enabled` (either renders it): `azure.eventhub.*` maps to the
`-azure-eventhub-*` flags, `azure.eventhub.connectionStringSecret` mounts
the secret and passes the file flag, and `azure.clientId` wires workload
identity (ServiceAccount annotation + pod label).

`events.enabled: true` is the other value that wires more than a flag: it
renders a separate single-replica Deployment of the agent binary with its own
ServiceAccount and the events/lease/ConfigMap RBAC, rather than widening the
DaemonSet's. `events.replicas`, `events.start`, `events.leaseName`,
`events.positionConfigMap`, the batch/flush/position intervals, scheduling
(`nodeSelector`/`tolerations`/`priorityClassName`), `resources` and
`extraArgs` are values; the export, enrichment and `agent.config` settings
are shared with the DaemonSet.

`serviceGraph.enabled: true` renders the trace tier: a **StatefulSet** (stable
ordinal DNS names are what the ring addresses; a Deployment's pods have none)
plus two Services — the governing **headless** one, which the internal hop
addresses, and a ClusterIP `<release>-traces`, which is where applications point
their SDKs (`http://<release>-traces.<ns>.svc:4318`, or `:4317` for gRPC).

`serviceGraph.replicas` is both the StatefulSet's size and every shard's
`-service-graph-shards`, from the one value — scale it with `helm upgrade`, not
`kubectl scale`, or a shard addresses a width the tier does not have and the
pushes that hash there fail. `serviceGraph.tokenSecret.name` mounts the shared
bearer token and passes `-service-graph-token-file`, and it is REQUIRED whenever
the tier is enabled: the internal receiver is reachable from every pod in the
cluster, so the binary refuses to start without the flag, and the chart now
refuses to RENDER without the value rather than installing a StatefulSet that
CrashLoopBackOffs on every shard. `serviceGraph.port` (default 4319) is that
receiver.

`serviceGraph.ingest.*` covers the application-facing side:
`grpcEndpoint`/`httpEndpoint` (the ports on the ClusterIP Service),
`peerIpFallback`, and `allowFrom` — NetworkPolicy `from` selectors for the trace
ports, and for those **only**. Three settings of those ports live under
`agent.ingest` instead and apply even with `agent.ingest.enabled: false`:
`containerIdKeys`/`podUidKeys` — what the tier resolves a sender by, and hence
which keys its receipt-time identity strip exempts — and `grpcMaxRecvBytes`. **Empty `allowFrom` means any pod in the cluster
may push traces, with no credential.** The policy is four rules, one per
audience, so setting this leaves the other three alone: the `-listen` port
(health/readiness and `/debug`), which only `agent.debug.allowFrom` narrows —
read its caveat below, since the kubelet's probes share that port; the metrics
port, always unscoped (Prometheus scrapes from wherever it runs); and the
internal shard port, open to this tier's own pods only, which the ring needs —
scoping it along with the trace ports broke the ring at this chart's own
default `replicas: 2`. With `agent.debug.allowFrom` at its empty default the
tier's `-listen` port is reachable cluster-wide, which is why `/debug/otlp` on
it is not open: like the DaemonSet's, that stream is served only to a local
connection (`kubectl port-forward`) or to a request carrying the
`-debug-token-file` token. See that flag for what the gate does and does not
cover.

`serviceGraph.spanMetrics` turns on the RED metrics derived from the spans this
tier receives; tuning is `agent.config.traceMetrics`, and edge-pairing tuning is
`agent.config.serviceGraph`. The tier mounts the same rendered ConfigMap as the
DaemonSet and simply ignores the sections that are not its.

`agent.debug.tokenSecret.name` is how you reach the gated debug surfaces from
somewhere other than a `kubectl port-forward`. Name a Secret and the chart
mounts it and passes `-debug-token-file` on **every** workload running the agent
binary — the DaemonSet, the events/Azure singleton and the trace tier — because
they all serve the same routes; `key` (default `token`) is the key within it,
mounted at `/etc/kubescrape/debug/<key>`. Leave it empty (the default) and those
surfaces are local-only, which needs no configuration and is the safe posture:

```sh
kubectl -n monitoring create secret generic kubescrape-debug \
  --from-literal=token="$(openssl rand -hex 24)"
helm upgrade … --set agent.debug.tokenSecret.name=kubescrape-debug

# then, from anywhere:
curl -sN -H "Authorization: Bearer $TOKEN" http://<agent-pod-ip>:8081/debug/otlp?sample=10
```

`networkPolicy.enabled` (**true by default**) renders ingress policies that
restrict each pod to the ports the chart declares, so an undeclared listener
(pprof) is closed everywhere; on a cluster with no NetworkPolicy controller the
objects are inert, so the default costs nothing there. What a rule restricts
*who* to is a separate decision per port, and three values carry it:
`agent.ingest.allowFrom` (the DaemonSet's OTLP ingest ports),
`serviceGraph.ingest.allowFrom` (the tier's application trace ports) and
`agent.debug.allowFrom` (the `listen` port on every agent-binary workload). **All
three default to empty, which means any pod may connect** — the first two are
unauthenticated writers and are what to tighten first; the third is a reader that
is already gated in-process. Read `agent.debug.allowFrom`'s comment in
[values.yaml](../charts/kubescrape/values.yaml) before setting it: a
NetworkPolicy scopes a *port*, not a path, and `/healthz`+`/readyz` share that
port — narrowing it narrows the kubelet's probes too, and a failing readiness
probe stops a DaemonSet rolling update dead. The metadata service's API port has
no `allowFrom` value at all, deliberately: narrowing it wrongly makes every agent
on the cluster stop resolving, so that one is an edit to
`templates/service.yaml` you make consciously.

`seccompProfile` (default `type: RuntimeDefault`) is a pod-level profile applied
to all four workloads: PodSecurity's `restricted` profile rejects a pod that does
not set it, so without it three of the four fail admission on a restricted
namespace. The agent DaemonSet cannot satisfy `restricted` whatever this says —
it runs as UID 0 and mounts hostPath `/var/log` — so its namespace needs
`privileged`. If you set `type: Localhost`, set `localhostProfile` too; the
chart's schema cannot express that requirement (see
[Accepted security residuals](CONFIGURATION.md#accepted-security-residuals)).

`service.scrapeAuthSecrets: true` is one value that wires three things at
once, because they must not drift apart: the `-scrape-auth-secrets` flag, the
`secrets: get` ClusterRole rule, and the bearer token guarding
`/v1/scrape-auth`. The token is generated into a `<release>-scrape-auth`
Secret (re-read from the cluster on upgrade so it survives a `helm upgrade`),
mounted into both the service Deployment and the agent DaemonSet, and passed
as `-scrape-auth-token-file`. Point `service.scrapeAuthToken.existingSecret`
at your own Secret to manage it yourself, or set
`service.scrapeAuthToken.value` for a fixed token.

## Complete example

A production-shaped `values.yaml`:

```yaml
logLevel: info

service:
  replicas: 2
  cacheTTL: 10m
  podDisruptionBudget: {enabled: true, maxUnavailable: 1}

agent:
  # Correct on IPv4 and IPv6 alike: on an IPv6 node this expands to a bare
  # IPv6 literal, which is not a parseable URL authority, and the agent
  # brackets the host itself. Do NOT pre-bracket it — [$(NODE_IP)] renders
  # [10.0.0.5] on IPv4, which Go rejects as an invalid IP-literal.
  kubeletEndpoint: "https://$(NODE_IP):10250"
  cadvisorRollups: false
  logsExcludeNamespaces: [monitoring]
  scrapeInterval: 30s
  scrapeExemplars: true

  otlp:
    endpoint: https://ingest.example.com:443
    protocol: http
    insecure: false
    bearerTokenSecret: {name: ingest-secrets, key: token}

  staticAttrs:
    k8s.cluster.name: prod-eu

  config:
    resourceAttributes:
      attributes:
        k8s.node.zone: '{{ with .Node }}{{ index .Labels "topology.kubernetes.io/zone" }}{{ end }}'
        service.name: >-
          {{ with .Pod }}{{ coalesce (index .Labels "app.kubernetes.io/name")
          (index .Labels "app") .Name }}{{ end }}

    logMetrics:
      metrics:
        - name: http_requests_total
          type: counter
          value: "1"
          match: ["level=info", "msg=request completed"]
          labels: [status=$http_status, class=$http_status(_xx)]

    metrics:
      pipelines:
        all:
          - action: drop
            metrics: '(go_|process_)generic_noise_.+'
        cadvisor:
          - action: keep
            metrics: 'container_network_.+'
            labels: {interface: eth0}
          - action: drop
            metrics: 'container_network_.+'
      splitters:
        - match:
            podLabels: {app.kubernetes.io/name: kube-state-metrics}
          rules:
            - metrics: 'kube_pod_.+'
              groupBy:
                namespace: k8s.namespace.name
                pod: k8s.pod.name
                uid: k8s.pod.uid
                container: k8s.container.name
              enrich: true
            - metrics: 'kube_.+'
              groupBy: {namespace: k8s.namespace.name}
```

```sh
helm install kubescrape charts/kubescrape -n monitoring -f values.yaml
```
