// SPDX-License-Identifier: MIT

package server

// GET /v1/self: the pod-IP lookup applied to the caller's own connection.

import (
	"fmt"
	"net/http"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// handleSelf serves GET /v1/self: full metadata for the pod the caller runs in,
// attributed by the connection's source address, so an agent can stamp its own
// pod's attributes on the telemetry it generates about itself.
//
// The address comes from the connection and never from a header, which the
// caller controls. The lookup uses the live-only pod-IP index, so a caller on
// hostNetwork, behind SNAT or outside the cluster gets a 404 rather than someone
// else's identity.
//
// A request carrying a forwarding header (peerip.ForwardingHeader) is refused:
// the connection belongs to a hop, usually itself a pod, and answering would
// silently stamp the hop's identity on everything the caller exports. This also
// refuses a caller whose own mesh sidecar adds the header without rewriting the
// address; that caller falls back to a lookup by name and resolves the same pod.
//
// Accepted residual: a hop that adds no such header cannot be told from the
// caller and is answered with the hop's own identity.
//
// The response is cached privately because it names the caller.
func (s *Server) handleSelf(w http.ResponseWriter, r *http.Request) {
	ip := peerip.From(r.RemoteAddr)
	if ip == "" {
		// net/http sets RemoteAddr from the accepted connection, so this means an
		// unexpected listener (custom, Unix socket) on which every
		// self-attribution fails; hence the warning.
		obs.SelfLookupRefused.WithLabelValues("unparseable_peer").Inc()
		if s.warnSelfPeer.Allow(selfWarnEvery) {
			s.log().Warn("/v1/self cannot read the connection's source address, so no caller can be attributed",
				"peer", clipSegment(r.RemoteAddr),
				"note", "further reports are suppressed for "+selfWarnEvery.String())
		}
		writeError(w, http.StatusBadRequest, fmt.Sprintf("unparseable peer address %q", r.RemoteAddr))
		return
	}
	via := peerip.ForwardingHeader(r.Header)
	if via != "" {
		// Counted and named: the caller's 404 alone looks like hostNetwork.
		obs.SelfLookupRefused.WithLabelValues("forwarded").Inc()
		if s.warnSelfForwarded.Allow(selfWarnEvery) {
			s.log().Warn("/v1/self refused: the request carries a forwarding header, so the connection is a "+
				"hop's and not the caller's",
				"header", via, "peer", ip,
				"note", "the caller falls back to a lookup by name ($POD_NAMESPACE/$POD_NAME), which resolves "+
					"to the same pod at one extra request per -self-attributes-refresh; if a service mesh adds "+
					"the header on the caller's own pod this is the only cost. Further reports are suppressed "+
					"for "+selfWarnEvery.String())
		}
	}
	s.servePod(w, r, cachePrivate,
		func() (store.NodePod, bool) {
			if via != "" {
				return store.NodePod{}, false
			}
			np, ok := s.store.GetPodByIP(ip)
			if !ok {
				// Expected for a hostNetwork agent or one behind SNAT, so counted
				// and not logged.
				obs.SelfLookupRefused.WithLabelValues("no_pod").Inc()
			}
			return np, ok
		},
		func() string {
			if via != "" {
				return fmt.Sprintf("request carries %s, so this connection belongs to a hop and not to the "+
					"caller; /v1/self can only attribute a direct connection", via)
			}
			return fmt.Sprintf("no live pod with peer IP %q", ip)
		})
}

// selfWarnEvery bounds the /v1/self refusal warnings: both conditions repeat
// for every agent on every -self-attributes-refresh.
const selfWarnEvery = 15 * time.Minute
