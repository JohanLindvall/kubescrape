// SPDX-License-Identifier: MIT

package main

// Who may read the data-bearing debug surfaces on -listen.
//
// /debug/otlp streams every log record, metric and span this process exports, for
// every namespace on the node, and /debug/tailer lists the files behind them. Any
// pod can reach this port, so both need one of two keys. The other routes are
// process state and stay open.
//
//   - A local connection, which is what `kubectl port-forward` produces. A remote
//     pod cannot forge a loopback source address. (Containers in this pod share it,
//     and so does the node when the agent is on hostNetwork.)
//
//     It must also carry a loopback or absent Host header. A web page whose DNS
//     name is rebound to 127.0.0.1 can reach an operator's port-forward and read
//     the response, but the browser still sends the page's own name as Host.
//   - A bearer token (-debug-token-file), accepted from anywhere, without the Host
//     check.
//
// Accepted residual: the /debug/otlp/ui page cannot present a token, so with
// -debug-token-file set it works only over a port-forward or through a proxy that
// adds the header. A token in a query parameter is not an option: it would put the
// credential in access logs.

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

const debugAuthRealm = `Bearer realm="kubescrape debug"`

// debugWarnEvery bounds the refusal warnings, per reason.
const debugWarnEvery = 15 * time.Minute

// debugGuard decides who may read the data-bearing debug surfaces.
type debugGuard struct {
	// tokens is the accepted set (more than one only during a rotation grace
	// window), or nil when no -debug-token-file is configured.
	tokens func() []string
	log    *slog.Logger
	// warn throttles per reason: a scanner must not suppress the line that tells
	// an operator their token is wrong.
	warn *logdedupe.Table
}

// newDebugGuard reads -debug-token-file, if any, and starts its re-read. An
// unreadable file is fatal: a silent fallback to local-only would hide a bad mount.
func newDebugGuard(ctx context.Context, path string, log *slog.Logger) (*debugGuard, error) {
	g := &debugGuard{log: log, warn: logdedupe.New(8, debugWarnEvery)}
	if strings.TrimSpace(path) == "" {
		return g, nil
	}
	tok, err := bearer.NewRotating(path, log)
	if err != nil {
		return nil, err
	}
	// Tokens() re-reads only when called, so without Run a rotation goes unnoticed
	// on a quiet listener and the revoked token stays accepted. Outside the lifecycle,
	// like the service graph's (startServiceGraph).
	go tok.Run(ctx)
	g.tokens = tok.Tokens
	return g, nil
}

// debugAccessMode names who may read the data-bearing debug surfaces, for the
// startup summary. It reads the flags because -check-config builds no guard. An
// empty -listen comes first: nothing is served then.
func debugAccessMode() string {
	if *listen == "" {
		return "(no -listen)"
	}
	if strings.TrimSpace(*debugToken) != "" {
		return "token"
	}
	return "local-only"
}

func (g *debugGuard) authenticated() bool { return g != nil && g.tokens != nil }

func (g *debugGuard) protect(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if reason := g.refuse(r); reason != "" {
			g.reject(w, r, reason)
			return
		}
		h(w, r)
	}
}

// refuse returns "" when r may read, or the reason it may not. The reasons are
// the label values of kubescrape_debug_refused_total.
func (g *debugGuard) refuse(r *http.Request) string {
	// A valid token authorizes from anywhere, so check it first.
	if g.tokens != nil && bearer.Authorized(r.Header.Get("Authorization"), g.tokens()) {
		return ""
	}
	if !debugLocalPeer(r.RemoteAddr) {
		if g.tokens == nil {
			return "no_token"
		}
		return "unauthenticated"
	}
	if peerip.ForwardingHeader(r.Header) != "" {
		// A relayed request: the local address is the relay's and proves nothing
		// about the caller.
		return "forwarded"
	}
	if !debugLocalHost(r.Host) {
		// A browser rebound onto 127.0.0.1 still sends the page's own name.
		return "host"
	}
	return ""
}

func (g *debugGuard) reject(w http.ResponseWriter, r *http.Request, reason string) {
	obs.DebugRefused.WithLabelValues(reason).Inc()
	// There are fewer reasons than table slots, so it never saturates.
	if allow, _ := g.warn.Allow(reason); allow {
		note := "these surfaces are served to a local connection (kubectl port-forward, or a container in " +
			"this pod) and to a request carrying the -debug-token-file bearer token"
		if reason == "host" {
			// A local caller refused looks like a broken port-forward, so say why.
			note = "the connection was local but named someone else in its Host header, which is what a browser " +
				"page on a rebound DNS name reaching a kubectl port-forward looks like; a client dialling this " +
				"port directly sends localhost or 127.0.0.1"
		}
		// Never log the presented credential.
		g.log.Warn("refused a request for a data-bearing /debug surface; it streams this node's exported telemetry",
			"path", r.URL.Path, "peer", peerip.From(r.RemoteAddr), "host", debugLogHost(r.Host), "reason", reason,
			"note", note+"; further reports of this reason are suppressed for "+debugWarnEvery.String())
	}
	w.Header().Set("Cache-Control", "no-store")
	if reason == "host" {
		// Always a 403: a browser page cannot add the header, so a challenge
		// would only invite a retry.
		http.Error(w, "this request's Host header names something other than localhost, so it did not come from "+
			"a client that dialled this port directly — a page in a browser reaching a kubectl port-forward "+
			"through a rebound DNS name looks exactly like this. Reach these surfaces as localhost or "+
			"127.0.0.1, or present the -debug-token-file bearer token", http.StatusForbidden)
		return
	}
	if g.tokens != nil {
		w.Header().Set("WWW-Authenticate", debugAuthRealm)
		http.Error(w, "missing or invalid bearer token (-debug-token-file); this surface streams the telemetry "+
			"this agent exports, so it is served only to a local connection (kubectl port-forward) or to a "+
			"request carrying that token", http.StatusUnauthorized)
		return
	}
	http.Error(w, "this surface streams the telemetry this agent exports and is served only to a local "+
		"connection (kubectl port-forward, or a container in this pod); set -debug-token-file on the agent to "+
		"read it from elsewhere with Authorization: Bearer <token>", http.StatusForbidden)
}

// maxLoggedHostBytes bounds the Host header on the refusal line, whose size the
// refused caller chooses.
const maxLoggedHostBytes = 128

func debugLogHost(host string) string { return clip.Marked(host, maxLoggedHostBytes, "...(truncated)") }

// debugLocalPeer reports whether the connection came from the pod's own network
// namespace, as `kubectl port-forward` does.
func debugLocalPeer(remoteAddr string) bool {
	addr, err := netip.ParseAddr(peerip.From(remoteAddr))
	return err == nil && addr.IsLoopback()
}

// debugLocalHost reports whether the request's Host names loopback. Absent is
// accepted: a browser always sends one. `localhost` is safe because RFC 6761
// reserves it, so no attacker's DNS can answer for it.
func debugLocalHost(host string) bool {
	if host == "" {
		return true
	}
	h := host
	if hostOnly, _, err := net.SplitHostPort(h); err == nil {
		h = hostOnly
	}
	// A bracketed literal without a port fails SplitHostPort.
	h = strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
	h = strings.TrimSuffix(h, ".")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	// peerip.Canonical, so the zone and IPv4-mapped forms are read as they are on
	// the peer address.
	addr, err := netip.ParseAddr(peerip.Canonical(h))
	return err == nil && addr.IsLoopback()
}
