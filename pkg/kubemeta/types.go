// SPDX-License-Identifier: MIT

// Package kubemeta is the metadata model the kubescrape service serves over
// HTTP: the wire contract for its API, so that clients can decode responses
// without redeclaring the types (pkg/metaclient does exactly that).
//
// It also holds what the service and its clients share: NormalizeContainerID;
// the metadata filter every served object passes through (CopyMeta,
// CopyOwnerMeta and FilterAnnotations, with AnnotationsOmitted and
// LabelsOmitted to detect omissions); and CompileRelabelRegex with its bound,
// RelabelRegexCost. The conversion from Kubernetes API objects lives in the
// kubeconvert subpackage, so that a client does not compile k8s.io/api.
package kubemeta

import "time"

// Owner identifies one object in a pod's ownership chain, e.g. a
// ReplicaSet and the Deployment that owns it. Labels and Annotations are
// filled for kinds the service keeps metadata informers for (ReplicaSets,
// Deployments, StatefulSets, DaemonSets, Jobs, CronJobs); any other kind is a
// bare reference.
type Owner struct {
	APIVersion  string            `json:"apiVersion"`
	Kind        string            `json:"kind"`
	Name        string            `json:"name"`
	UID         string            `json:"uid"`
	Controller  bool              `json:"controller,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// ObjectMeta is the identifying metadata of a related object, e.g. the
// pod's namespace.
type ObjectMeta struct {
	UID         string            `json:"uid,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// NodeMetadata is the response of the node metadata endpoint.
type NodeMetadata struct {
	Name string `json:"name"`
	ObjectMeta
}

// NodeTargets is the response of the node targets endpoint
// (GET /v1/nodes/{node}/targets): the node's scrape targets, deduped and in a
// deterministic order. Targets is never null on the wire — a node with no
// targets serves an empty list.
type NodeTargets struct {
	Node    string         `json:"node"`
	Targets []ScrapeTarget `json:"targets"`
}

// ContainerPort is a port declared on a container spec.
type ContainerPort struct {
	Name     string `json:"name,omitempty"`
	Port     int32  `json:"port"`
	Protocol string `json:"protocol,omitempty"`
}

// Container combines the spec and status of a single container.
type Container struct {
	Name string `json:"name"`
	// Type is "container", "init" or "ephemeral".
	Type string `json:"type"`
	// ID is the container runtime ID without the runtime scheme prefix.
	ID string `json:"id,omitempty"`
	// RuntimeID is the ID as reported by the kubelet, e.g. "containerd://abc...".
	RuntimeID     string          `json:"runtimeId,omitempty"`
	Image         string          `json:"image,omitempty"`
	ImageID       string          `json:"imageId,omitempty"`
	Ports         []ContainerPort `json:"ports,omitempty"`
	RestartCount  int32           `json:"restartCount"`
	Ready         bool            `json:"ready"`
	State         string          `json:"state,omitempty"` // running | waiting | terminated
	WaitingReason string          `json:"waitingReason,omitempty"`
	StartedAt     *time.Time      `json:"startedAt,omitempty"`
	FinishedAt    *time.Time      `json:"finishedAt,omitempty"`
	ExitCode      *int32          `json:"exitCode,omitempty"`
}

// Pod is the full metadata set for one pod.
type Pod struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	UID       string `json:"uid"`
	NodeName  string `json:"nodeName,omitempty"`
	PodIP     string `json:"podIP,omitempty"`
	// PodIPs are all addresses assigned to the pod, as in status.podIPs, with
	// PodIP first. On a dual-stack cluster a connection can arrive from either
	// family.
	PodIPs      []string `json:"podIPs,omitempty"`
	HostIP      string   `json:"hostIP,omitempty"`
	HostNetwork bool     `json:"hostNetwork,omitempty"`
	Phase       string   `json:"phase,omitempty"`
	// Ready mirrors the pod's PodReady status condition. A Running pod may
	// still be failing its readiness probes.
	Ready       bool              `json:"ready"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
	CreatedAt   time.Time         `json:"createdAt"`
	StartedAt   *time.Time        `json:"startedAt,omitempty"`
	// DeletionTimestamp is set once the pod has been marked for deletion. The
	// phase stays Running while it drains, so this is the only sign of it.
	// Terminating pods are excluded from scrape targets but stay resolvable by
	// container ID, UID and name.
	DeletionTimestamp *time.Time `json:"deletionTimestamp,omitempty"`
	// DeletedAt is set when the pod has been deleted from the cluster and
	// this metadata is served from the tombstone cache.
	DeletedAt *time.Time `json:"deletedAt,omitempty"`
	// NamespaceMetadata is the metadata of the pod's namespace.
	NamespaceMetadata *ObjectMeta `json:"namespaceMetadata,omitempty"`
	Owners            []Owner     `json:"owners,omitempty"`
	// OwnersOmitted is how many of the pod's ownerReferences were left out
	// because the chain reached the service's per-pod ceiling. When it is
	// absent, Owners is the whole chain; otherwise the pod's real controller
	// may be missing from it.
	OwnersOmitted int         `json:"ownersOmitted,omitempty"`
	Containers    []Container `json:"containers"`
}

// FinishedPhase reports whether a pod phase means the pod has stopped for good:
// Succeeded or Failed. Its IP may already be reused while its status still
// reports it, so a finished pod must neither resolve by IP nor yield scrape
// targets.
func FinishedPhase(phase string) bool {
	return phase == "Succeeded" || phase == "Failed"
}

// ContainerMetadata is the response for a container-ID lookup.
type ContainerMetadata struct {
	ContainerID string    `json:"containerId"`
	Container   Container `json:"container"`
	Pod         Pod       `json:"pod"`
}

// Service identifies a Service whose annotations produced a scrape target.
type Service struct {
	Name        string            `json:"name"`
	Namespace   string            `json:"namespace"`
	UID         string            `json:"uid"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// ScrapeTarget is one Prometheus endpoint. Source says what derived it: a
// pod's own prometheus.io/* annotations ("pod"), those of a Service selecting
// the pod ("service"), a ServiceMonitor endpoint resolved through a selected
// Service ("servicemonitor"), or a PodMonitor endpoint selecting the pod
// directly ("podmonitor").
type ScrapeTarget struct {
	URL     string `json:"url"`
	Scheme  string `json:"scheme"`
	Address string `json:"address"`
	Port    int32  `json:"port"`
	Path    string `json:"path"`
	Source  string `json:"source"`
	// Service is set when Source is "service" or "servicemonitor".
	Service *Service `json:"service,omitempty"`
	// Monitor names the ServiceMonitor/PodMonitor that produced the
	// target ("ns/name").
	Monitor string `json:"monitor,omitempty"`
	// Monitors lists every monitor whose endpoint configuration this target
	// carries ("ns/name", Monitor first). Set only when several monitors'
	// endpoints resolved to this URL and were merged into one target.
	Monitors []string `json:"monitors,omitempty"`
	// ScrapeAuth is the target's auth/TLS material, from the monitor endpoint
	// that produced it. Embedded untagged, so its fields sit on the target's
	// own JSON object.
	ScrapeAuth
	// Interval and ScrapeTimeout override the agent's -scrape-interval and
	// -scrape-timeout for this target; empty means the agent's default. They
	// come from a ServiceMonitor or PodMonitor endpoint and use
	// prometheus-operator's duration syntax ("1d12h"), whose y, w and d units
	// time.ParseDuration rejects. The agent also accepts a plain Go duration,
	// and warns once and uses its default for an unparseable value.
	Interval string `json:"interval,omitempty"`
	// ScrapeTimeout bounds one scrape of this target; the agent clamps it to
	// the effective interval.
	ScrapeTimeout string `json:"scrapeTimeout,omitempty"`
	// MetricRelabelings is the keep/drop subset of the endpoint's
	// metricRelabelings, applied per sample by the agent.
	MetricRelabelings []RelabelRule `json:"metricRelabelings,omitempty"`
	Pod               Pod           `json:"pod"`
}

// ScrapeAuth is the auth/TLS group of a scrape endpoint. Treat it as one unit:
// mixing one monitor's client certificate with another's CA would build a TLS
// client that neither describes. It must stay comparable with ==.
type ScrapeAuth struct {
	// InsecureSkipVerify scrapes an https target without verifying its
	// certificate (from the monitor endpoint's tlsConfig).
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
	// AuthSecret references a bearer-token Secret as "namespace/name/key";
	// agents resolve it via GET /v1/scrape-auth/{ns}/{name}/{key} (served
	// only when the metadata service runs with -scrape-auth-secrets).
	AuthSecret string `json:"authSecret,omitempty"`
	// BasicAuthUser/Pass, AuthType/AuthCredentials and the TLS* fields carry the
	// endpoint's remaining auth material as "namespace/name/key" secret
	// references, resolved by agents through the same /v1/scrape-auth channel as
	// AuthSecret (so they are served only when the service runs
	// -scrape-auth-secrets). TLSServerName is a literal, not a reference, and
	// AuthType is the authorization scheme (empty = Bearer).
	BasicAuthUser   string `json:"basicAuthUser,omitempty"`
	BasicAuthPass   string `json:"basicAuthPass,omitempty"`
	AuthType        string `json:"authType,omitempty"`
	AuthCredentials string `json:"authCredentials,omitempty"`
	TLSCA           string `json:"tlsCA,omitempty"`
	TLSCert         string `json:"tlsCert,omitempty"`
	TLSKey          string `json:"tlsKey,omitempty"`
	TLSServerName   string `json:"tlsServerName,omitempty"`
}

// RelabelRule is the keep/drop subset of a Prometheus relabel_config:
// sourceLabels values joined by ";" ("__name__" = metric name) matched
// against Regex (fully anchored, Prometheus semantics).
type RelabelRule struct {
	Action       string   `json:"action"` // keep | drop
	SourceLabels []string `json:"sourceLabels,omitempty"`
	Regex        string   `json:"regex,omitempty"`
}
