// SPDX-License-Identifier: MIT

package obs

// The process itself: its own-pod lookup and its readiness gates (both
// binaries), and the agent's gated debug surfaces.

// SelfMetadataLookups counts own-pod lookups apart from
// kubescrape_metadata_requests_total, the container-attribution health signal: a
// self lookup that can never resolve (hostNetwork, a NAT hop) retries forever and
// would drown it. The agent therefore gives this lookup its own metaclient.Client
// without the Observe hook.
var SelfMetadataLookups = Registry.CounterVec("kubescrape_self_metadata_lookups_total",
	"Own-pod metadata lookups for -self-attributes, by outcome.", "outcome")

// SelfMetadataLookups' outcome values, shared so that the two binaries' series can
// be combined.
const (
	SelfLookupSelf   = "self"    // resolved via GET /v1/self (the agent's first try)
	SelfLookupByName = "by_name" // resolved via the namespace/name fallback
	SelfLookupError  = "error"   // not resolved; the error is returned to the poller
)

// RegisterSelfMetadata exposes whether this process has resolved the pod it runs
// in. Register it only when the lookup runs, so that 0 means unresolved and never
// "the feature is off".
func RegisterSelfMetadata(resolved func() bool) {
	Registry.GaugeFunc("kubescrape_self_metadata_resolved",
		"1 when this process has resolved its own pod's metadata for -self-attributes, 0 while it has not.",
		func() float64 {
			if resolved() {
				return 1
			}
			return 0
		})
}

// RegisterReadiness publishes one gauge per startup gate /readyz waits on. The
// self-metrics push runs regardless of readiness, so an unready process still
// reports them.
//
// gates must include a gate from the moment it is required, so that 0 means
// "waiting" and an absent gate means its pipeline is off.
func RegisterReadiness(gates func() map[string]bool) {
	Registry.GaugeFuncVec("kubescrape_readiness_gate",
		"1 when this startup gate is satisfied, 0 while it is still pending, by gate. /readyz is 200 only when every gate reads 1, and a rolling update advances on /readyz — so a gate sitting at 0 across the fleet IS the stalled rollout, and the label says which subsystem to look at. Gates are the pipelines this process actually wired, so an absent gate means that pipeline is off rather than healthy. Alert on a gate at 0 for longer than a pod's startup budget.",
		"gate", func() map[string]float64 {
			state := gates()
			out := make(map[string]float64, len(state))
			for name, ok := range state {
				if ok {
					out[name] = 1
				} else {
					out[name] = 0
				}
			}
			return out
		})
}

// DebugRefused counts refused requests for the data-bearing debug surfaces (agent,
// -listen), which every pod in the cluster can reach.
var DebugRefused = Registry.CounterVec("kubescrape_debug_refused_total",
	"Requests for the agent's data-bearing debug surfaces (/debug/otlp, /debug/otlp/ui, /debug/tailer) that "+
		"were refused, by reason. no_token = no -debug-token-file is configured, so these are served only to a "+
		"local connection (kubectl port-forward, or a container in this pod) and this one came from elsewhere — "+
		"set the flag and hand the token to whoever needs to read an agent remotely; unauthenticated = a token "+
		"file IS configured and the request carried no valid bearer token, i.e. a stale token after a rotation, "+
		"the wrong Secret mounted, or somebody probing the port; forwarded = the connection is local but the "+
		"request carries a forwarding header (Forwarded, Via, X-Forwarded-For or X-Real-Ip, by presence), so the address belongs to a relay and cannot stand in for the "+
		"caller; host = the connection is local but its Host header names something other than localhost, "+
		"which is what a DNS-rebound browser page reaching a kubectl port-forward looks like (a client that "+
		"dialled this port directly sends localhost or 127.0.0.1). A steady rate on no_token or "+
		"unauthenticated from pods that are not yours is somebody trying to read this node's log lines, and "+
		"any rate on host is a browser being pointed at an operator's port-forward.", "reason")
