// SPDX-License-Identifier: MIT

package obs

import (
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// Metadata service: the monitor index and the scrape targets derived from it
// (with their ceilings), /v1/scrape-auth, the container and /v1/self lookups,
// the informers, owner resolution and the served document's ceilings.
var (
	MonitorFieldsIgnored = Registry.CounterVec("kubescrape_monitor_fields_ignored_total",
		"Monitor upserts whose endpoints set fields kubescrape does not interpret.", "kind")
	// A parse failure removes the monitor from the index, and with it every target
	// it contributed.
	MonitorParseErrors = Registry.CounterVec("kubescrape_monitor_parse_errors_total",
		"Monitor upserts that failed to parse and were dropped from the index.", "kind")
	MonitorNamespaceRefused = Registry.CounterVec("kubescrape_monitor_namespace_refused_total",
		"Monitors ignored because their namespace is not permitted by -monitor-namespaces, counted once per created or edited monitor (an informer resync or relist re-delivering an unchanged monitor does not re-count it, exactly like the sibling monitor_* counters). Refused monitors never reach the index, so kubescrape_monitors_rejected does not include them.", "kind")
	// MonitorTargetShadowed counts conflicting auth/TLS only: two monitors on one
	// URL are served as one merged target, and everything else merges. They cannot
	// be scraped separately, because a target's exported identity has no monitor
	// component and the series would collide.
	MonitorTargetShadowed = Registry.CounterVec("kubescrape_monitor_target_shadowed_total",
		"Monitor endpoints whose auth/TLS conflicts with the monitor already holding the same URL on that pod (the holder's is served; the rest of the endpoint's configuration still merges). Increments once per target derivation, which the change-token memo skips while nothing changes: alert on increase over a long window, not on a short rate.", "kind")
	// MonitorRelabelChainCapped counts chains cut at scrape.MaxRelabelChainRules,
	// MaxRelabelChainBytes or MaxRelabelChainCost. The chain is tenant-supplied,
	// copied into every served target and walked per sample, and colliding monitors
	// multiply it. The per-endpoint bound reports on
	// kubescrape_monitor_fields_ignored_total.
	MonitorRelabelChainCapped = Registry.CounterVec("kubescrape_monitor_relabel_chain_capped_total",
		"Monitor endpoints whose metricRelabelings were partly refused because the merged chain for that scrape URL is at the per-target ceiling on rules, bytes or regex cost (the rules that fit are applied; the rest filter nothing). Increments once per target derivation, which the change-token memo skips while nothing changes: alert on increase over a long window, not on a short rate.", "kind")
	// MonitorContributorsCapped counts names refused at
	// scrape.MaxContributorsPerTarget. It is separate from the relabel cap because
	// a contribution needs no relabel rules, so that cap would not see it.
	MonitorContributorsCapped = Registry.CounterVec("kubescrape_monitor_contributors_capped_total",
		"Monitor endpoints whose configuration merged into the target holding their URL but whose monitor name was refused from that target's contributor list at the per-target ceiling (attribution only; the scrape is unaffected). Increments once per target derivation, which the change-token memo skips while nothing changes: alert on increase over a long window, not on a short rate.", "kind")
	// ScrapeTargetsCapped counts targets refused at scrape.MaxPortsPerPod. Every
	// target embeds the whole pod document, so without a ceiling one tenant's pod
	// could make the metadata service marshal an O(N²) response and OOM.
	ScrapeTargetsCapped = Registry.Counter("kubescrape_scrape_targets_capped_total",
		"Scrape targets refused because a single pod exceeded the per-pod target ceiling; those endpoints are not scraped (see /v1/explain for the pod).")
	TargetIdentityCollisions = Registry.Counter("kubescrape_scrape_target_identity_collisions_total",
		"Groups of scrape targets on one node that resolve to the SAME exported series identity — the same "+
			"Prometheus (job, instance), where job is the workload and instance is host:port. Every target in "+
			"such a group is still served and still scraped, because each was configured deliberately and "+
			"dropping one is invisible in the data (indistinguishable from an app that stopped exporting); what "+
			"collides is what they EXPORT. Two shapes reach it: two paths on one port (a pod annotation beside a "+
			"Service annotation, or two monitor endpoints), where url.full at least differs; and two hostNetwork "+
			"pods of ONE workload annotated with the same port, where even url.full is identical. The symptom "+
			"without this counter is anonymous — a metric name the endpoints share arrives as one series "+
			"alternating between their values so rate() sees resets, and up{} arrives as both 0 and 1 at one "+
			"timestamp, which a backend rejects as a duplicate sample. READ THE VALUE, NOT A SHORT RATE: it "+
			"increments once per colliding group per target DERIVATION, so its rate tracks how often the node's "+
			"target list is rebuilt, not how broken the configuration is. Alert on increase over an hour, or "+
			"simply on the throttled WARN beside it, which names the job, the instance and every colliding URL; "+
			"GET /v1/explain/{ns}/{pod} lists the same collisions per target under `collidesWith`. The remedy is "+
			"always the operator's: give the endpoints separate container ports, or drop one declaration.")
	// The label is `reason`, not `kind`: `kind` is the monitor kind on the sibling
	// monitor_* metrics.
	ScrapeAuthFailures = Registry.CounterVec("kubescrape_scrape_auth_failures_total",
		"/v1/scrape-auth requests that did NOT yield a credential, by cause — every one of them means a monitor "+
			"endpoint is about to be scraped without the auth or TLS material its CR declares, i.e. up=0 for that "+
			"target, and the agent sees only a status code. not_found = no such Secret or key; upstream = "+
			"forbidden, unreachable or hung API server (the one to alert on), where hung means a read that did not "+
			"end within 5s, counted even if every caller had left by then; not_utf8 = value cannot be "+
			"served as a JSON string; disabled = this service does not run -scrape-auth-secrets, so it serves no "+
			"credentials at all; no_monitors = -servicemonitors is off, so nothing can be allowlisted; "+
			"unauthorized = missing or wrong bearer token, which is what a -scrape-auth-token-file mismatch "+
			"between the agents and this service looks like; not_allowed = the ref is not referenced by any "+
			"INDEXED monitor endpoint (the monitor failed to parse, was refused by -monitor-namespaces, or the "+
			"ref is a typo); bad_request = a path segment that cannot name a Kubernetes object. Each cause also "+
			"logs, throttled, naming the ref or the peer.", "reason")
	ContainerLookupWait = Registry.HistogramVec("kubescrape_container_lookup_wait_seconds",
		"How long a blocking container lookup was parked before it was answered, by outcome: resolved (the "+
			"container ID appeared and the wait paid off) or timeout (the budget expired first). Only lookups "+
			"that actually parked are observed — an ID already in the store costs no wait and is not here — so "+
			"the count is the parked-lookup rate and the distribution is the pod informer's lag behind the "+
			"kubelet: a p90 creeping up under a timeout rate of zero is the informer falling behind before "+
			"kubescrape_container_lookup_timeouts_total starts to move.", nil, "outcome")
	// ContainerLookupTimeouts is separate from the 404 it produces, which also
	// counts instant misses for containers this replica never knew.
	ContainerLookupTimeouts = Registry.Counter("kubescrape_container_lookup_timeouts_total",
		"Blocking container lookups whose wait budget expired without the container ID appearing in the store. A "+
			"low rate is normal (the wait covers the ~1s gap between a container starting and the kubelet posting "+
			"its ID, and a rotated log file's id may never come back); a SUSTAINED rate means this replica's pod "+
			"informer is not seeing the pods whose logs the agents are shipping — check kubescrape_apiserver_reachable "+
			"and the pod informer's RBAC. The throttled WARN beside it names one example container id. Requests "+
			"that never blocked (?wait=0, the cadvisor and ingest pollers) are not counted here, and a client that "+
			"disconnects mid-wait is not either.")
	// SelfLookupRefused splits the /v1/self 404s by reason, since each has a
	// different remedy.
	SelfLookupRefused = Registry.CounterVec("kubescrape_self_lookups_refused_total",
		"GET /v1/self requests answered 4xx instead of an identity, by reason. no_pod = the connection's source "+
			"address owns no live pod, which is EXPECTED and permanent for a hostNetwork agent (it shares the node "+
			"address) and for one behind SNAT — those fall back to a lookup by name and are fine; forwarded = the "+
			"request carried Forwarded/Via/X-Forwarded-For/X-Real-Ip (presence alone), so kubescrape refuses to "+
			"attribute a connection "+
			"a hop declared is not its caller's (a service mesh adding the header in the caller's own network "+
			"namespace lands here too, at the cost of one extra by-name lookup per -self-attributes-refresh); "+
			"unparseable_peer = the connection had no readable address, which should not happen and is warned. A "+
			"fleet-wide no_pod rate with self-metrics still carrying pod attributes is the by-name fallback "+
			"working; the same rate with kubescrape_self_metadata_resolved at 0 is not.", "reason")
	// InformerWatchErrors counts only what makes client-go's ListAndWatch return
	// an error. While a watch request keeps failing retriably (connection refused,
	// 429) the reflector retries inside watchWithResync and never reports it, so
	// RegisterAPIServerProbe covers an unreachable API server.
	InformerWatchErrors = Registry.CounterVec("kubescrape_informer_watch_errors_total",
		"List/watch failures the informers REPORT, by resource: the refusals the API server ANSWERS (revoked RBAC, a deleted CRD, a rejected watch), plus any relist that fails. It does NOT reliably move while the API server is UNREACHABLE — client-go retries a refused watch internally and never relists, so this stayed flat through outages of up to five minutes — so alert on kubescrape_apiserver_reachable for that half.", "resource")

	NodeTargetsBuilds = Registry.CounterVec("kubescrape_node_targets_builds_total",
		"GET /v1/nodes/{node}/targets answers by how they were produced: built (the whole derivation, sort and "+
			"marshal for that node ran) or memo_hit (a conditional GET whose ETag was current by the change "+
			"token or the clock, answered 304 without building). Agents poll this route every scrape interval "+
			"per node, so with the change tokens wired the steady state is almost all memo_hit and a built rate "+
			"tracking real pod, Service and monitor churn; a built rate near the poll rate means the memo is "+
			"not reaching the caller it exists for (a source publishing no change token, agents that send no "+
			"If-None-Match, or a memo evicted at its cap).", "result")

	// OwnerResolveFailures is the only sign of an owner that cannot be read: the
	// pod is still served, but service.name falls back to the pod name and changes
	// half its series' Prometheus job.
	OwnerResolveFailures = Registry.CounterVec("kubescrape_owner_resolve_failures_total",
		"Owner-chain and namespace/node metadata reads that did NOT yield the object's metadata, by kind "+
			"(ReplicaSet, Deployment, StatefulSet, DaemonSet, Job, CronJob, Namespace, Node, or unknown — a "+
			"reference to a kind this service does not watch, on the owners_capped and bad_api_version reasons "+
			"only, which take the kind from the reference rather than from a cache) and reason. The "+
			"affected pod is still served — with the bare owner reference and no owner labels or annotations — so "+
			"nothing fails visibly while service.name, the workload labels and half the Prometheus job silently "+
			"degrade. not_found = the object is not in the informer cache (normal at a low rate: a deleted owner "+
			"under a pod tombstone, or a cache still filling; sustained means the informer is not seeing it); "+
			"lister_error = the cache returned an error other than NotFound (the RBAC-shaped case — alert on "+
			"this one); no_informer = no metadata informer is wired for that resource at all (a wiring bug: the "+
			"kind is in owners.AllGVRs but main did not start it); wrong_type = the cached object is not "+
			"PartialObjectMetadata (a wiring bug); bad_api_version = the ownerReference's apiVersion does not "+
			"parse, so the reference can never match a watched kind; uid_mismatch = an object of that name IS "+
			"cached but under a different UID, so it is refused rather than lending a recreated owner's labels "+
			"to the old reference; owners_capped = the object named more owners than owners.MaxOwners serves, so "+
			"the tail of its chain is not described (the served document says so through pod.ownersOmitted). The "+
			"three wiring/RBAC reasons also log, throttled per object; owners_capped logs once per resolution "+
			"through a keyless throttle.", "kind", "reason")

	// MetadataAnnotationsOmitted's kind is the object's own, bounded by
	// owners.AllGVRs plus Pod and Service. Never use an ownerReference's Kind,
	// which names arbitrary CRDs.
	MetadataAnnotationsOmitted = Registry.CounterVec("kubescrape_metadata_annotations_omitted_total",
		"Objects whose annotations were served SHORT, by kind: a single value over kubemeta.MaxAnnotationValueBytes, or a set over kubemeta.MaxAnnotationBytes. Every ScrapeTarget embeds the whole pod document — the pod's annotations, its namespace's and one set per resolved owner — so an unbounded annotation set is an unbounded response on the route every agent polls each scrape cycle. The served object names the omitted keys in its own kubescrape.io/annotations-omitted annotation; nothing else is truncated and no value is ever served shortened.", "kind")

	// MetadataLabelsOmitted covers owners only: a pod's and a Service's labels are
	// selection input and stay verbatim. Counted once per resolution, by the
	// owner's GVR kind.
	MetadataLabelsOmitted = Registry.CounterVec("kubescrape_metadata_labels_omitted_total",
		"Owner objects whose labels were served SHORT, by kind: a label set over kubemeta.MaxOwnerLabelBytes. An owner's labels ride every pod document that names it, once per resolved ownerReference, and nothing selects on them, so they are bounded where a pod's and a Service's are not. The served owner names the omitted keys in its own kubescrape.io/labels-omitted annotation; no label value is ever shortened.", "kind")
)

// HTTP server (metadata service).
var (
	HTTPRequests = Registry.CounterVec("kubescrape_http_requests_total",
		"Metadata API requests by pattern and status code. 499 is a /v1/scrape-auth caller that left before its "+
			"Secret was read, which says nothing about the API server.", "pattern", "code")
)

// RegisterMonitorsRejected publishes how many monitors' current objects do not
// parse, by kind. Call it only when -servicemonitors runs with a CRD present, and
// emit a kind only while its CRD is watched, so that 0 means "watched, and none
// rejected".
func RegisterMonitorsRejected(rejected func() map[string]int) {
	Registry.GaugeFuncVec("kubescrape_monitors_rejected",
		"Monitors whose current object fails to parse and is therefore ABSENT from the index — every target "+
			"it contributed is dropped while this is nonzero. The state half of "+
			"kubescrape_monitor_parse_errors_total (the news-gated event): the counter says a breakage "+
			"happened, this says one is still true, and it returns to 0 when the object is fixed or deleted. "+
			"Registered only while -servicemonitors is on with the CRD present, and a kind appears only while "+
			"that CRD is watched, so 0 means watched-and-clean, never off.",
		"kind", func() map[string]float64 {
			counts := rejected()
			out := make(map[string]float64, len(counts))
			for k, v := range counts {
				out[k] = float64(v)
			}
			return out
		})
}

// RegisterInformerFreshness publishes when each informer last delivered an event.
// It catches what the reachability probe cannot: an established watch that has
// silently stopped delivering.
func RegisterInformerFreshness(last func() map[string]float64) {
	Registry.GaugeFuncVec("kubescrape_informer_last_event_timestamp_seconds",
		"Unix time of the last add, update or delete each informer delivered, by resource; a periodic -resync "+
			"replay of the informer's own cache is not a delivery and does not advance it. The freshness half "+
			"of kubescrape_apiserver_reachable: the probe says a NEW connection reaches the API server, which an "+
			"established watch that has silently stopped delivering does not contradict, while this gauge stops "+
			"advancing exactly then. time() minus this for pods staying above a few minutes on a cluster whose "+
			"pods change at all is a watch that is no longer advancing; on a quiet cluster the age is ambiguous, "+
			"so read it beside the probe and kubescrape_informer_watch_errors_total rather than alerting on it "+
			"alone. 0 until the first event.", "resource", last)
}

// RegisterStoreStats exposes store sizes as gauges, from one stats call per export
// or scrape (metrics.PerPass): it takes the store's read lock, and the two sizes
// must describe one instant.
func RegisterStoreStats(stats func() (pods, containers int)) {
	type sizes struct{ pods, containers int }
	snap := metrics.PerPass(Registry, func() sizes {
		pods, containers := stats()
		return sizes{pods, containers}
	})
	Registry.GaugeFunc("kubescrape_store_pods",
		"Pods currently in the store (including tombstones).",
		func() float64 { return float64(snap().pods) })
	Registry.GaugeFunc("kubescrape_store_containers",
		"Container IDs currently indexed (including tombstones).",
		func() float64 { return float64(snap().containers) })
}

// RegisterStoreAnomalies publishes two index anomalies that are decided under the
// store's write lock, where nothing may log. The store and the services index
// publish state through hooks like this one. MetadataAnnotationsOmitted is the
// exception, bumped directly, because its label set spans three packages and a
// CounterVec and a CounterFuncVec cannot share a name.
func RegisterStoreAnomalies(podNameReuse, serviceNameReuse, podIPContested func() int64) {
	Registry.CounterFuncVec("kubescrape_index_name_reuse_total",
		"Objects that arrived under a namespace/name a DIFFERENT, still-live UID held, by kind (pod, service). "+
			"The old record is tombstoned or dropped on the spot, so nothing stale is served — but reaching this "+
			"at all means a Delete was never delivered (a relist gap: an API-server restart, an etcd compaction, "+
			"an expired resourceVersion), because the ordinary recreate order tombstones the predecessor first. "+
			"A low rate around API-server disruption is expected and harmless; a sustained one says this "+
			"process's watches keep breaking, which is also the condition under which OTHER deletes — the ones "+
			"no name index can catch — leave a deleted pod being served as a live scrape target until its "+
			"tombstone expires. Read it beside kubescrape_informer_watch_errors_total.",
		"kind",
		func() map[string]float64 {
			return map[string]float64{
				"pod":     float64(podNameReuse()),
				"service": float64(serviceNameReuse()),
			}
		})
	Registry.CounterFunc("kubescrape_pod_ip_contested_total",
		"Pod-IP claims decided between two pods that were BOTH live (neither terminating) — i.e. the CNI handed "+
			"an address to a new pod while the store still had a running pod reporting it. The index keeps the "+
			"later acquisition, which is the right answer, so /v1/pod-ips and /v1/self stay correct; what this "+
			"counts is the window in which they could have been wrong. Expect a trickle on a churning cluster. A "+
			"sustained rate means addresses are recycling faster than the pod watch reports the release, and the "+
			"cost lands on the agent's opt-in peer-IP attribution (-ingest-peer-ip-fallback), where a resource "+
			"stamped with the previous holder's identity is never revisited.",
		func() float64 { return float64(podIPContested()) })
}

// RegisterAPIServerProbe publishes the last probe's verdict and a counter of failed
// probes. Register it only when the probe runs, so that 0 means unreachable.
//
// No passive signal reliably sees an unreachable API server: the watch-error
// counter can stay flat (see InformerWatchErrors), /readyz latches at the initial
// sync, and kubescrape_store_pods decays because the tombstone sweeper keeps
// running.
func RegisterAPIServerProbe(reachable func() bool, failures func() int64) {
	Registry.GaugeFunc("kubescrape_apiserver_reachable",
		"1 when the last API-server probe opened a NEW connection and got an answer, 0 when it did not. A proxy for 'the informer caches can still refill', not a reading of the caches: a blackholed established watch can leave them frozen while this reads 1, and a single failed probe does not prove they stopped. Alert on it sustained. The service keeps serving its in-memory cache either way — readiness latches at the initial sync on purpose. Absent when -apiserver-probe-interval=0 (no probe runs); never 0 for that reason.",
		func() float64 {
			if reachable() {
				return 1
			}
			return 0
		})
	Registry.CounterFunc("kubescrape_apiserver_probe_failures_total",
		"API-server reachability probes that failed (a metadata-only LIST of one namespace, the same TCP/TLS/authn/authz path the informers use). Nonzero with the gauge back at 1 means the outage healed; a rising rate with the gauge at 0 is an outage in progress.",
		func() float64 { return float64(failures()) })
}

// RegisterWaiterStats exposes how many container lookups are blocked and how many
// were shed by the cap or drained at shutdown. Shed and drained are separate
// counters because both answer 503, but only a shed is worth paging on: every
// rolling update drains.
func RegisterWaiterStats(blocked func() int, shed, drained func() int64) {
	Registry.GaugeFunc("kubescrape_container_lookups_blocked",
		"Container lookups currently parked, in EITHER of the two places one can park: waiting for a container "+
			"ID to appear in the store, or — only until the informer caches finish their initial sync — waiting "+
			"for the store to become readable at all. Both draw on the one -max-blocked-lookups budget, because "+
			"both hold a request on a route nothing authenticates; the second is transient by nature, but it is "+
			"exactly when an agent fleet arrives at once.",
		func() float64 { return float64(blocked()) })
	Registry.CounterFunc("kubescrape_container_lookups_shed_total",
		"Blocking container lookups refused because the store's concurrent-waiter cap was reached.",
		func() float64 { return float64(shed()) })
	Registry.CounterFunc("kubescrape_container_lookups_drained_total",
		"Blocking container lookups answered with a retryable 503 because the process began shutting down. Without the drain they stayed parked until the process exit killed the connection mid-wait (curl reports an empty reply); this counts the answers, and it is expected to be nonzero on a rolling update, unlike kubescrape_container_lookups_shed_total.",
		func() float64 { return float64(drained()) })
}
