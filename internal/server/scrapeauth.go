// SPDX-License-Identifier: MIT

package server

import (
	"errors"
	"fmt"
	"net/http"
	"time"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// scrapeAuthWarnEvery bounds how often one secret ref may log a resolution
// failure: a missing RBAC grant is a steady state that every agent hits on every
// scrape cycle. The counter carries the rate.
const scrapeAuthWarnEvery = 5 * time.Minute

// maxScrapeAuthWarnRefs bounds the throttle table, whose keys come from the
// AuthSecretRefs allowlist.
const maxScrapeAuthWarnRefs = 1024

// maxScrapeAuthDeniedRefs bounds the separate table for allowlist misses, whose
// keys the caller chooses (see Server.warnAuthDenied).
const maxScrapeAuthDeniedRefs = 1024

// statusCallerLeft is the code kubescrape_http_requests_total records for a request
// whose caller left; nobody receives it. A 5xx would read as this service failing.
const statusCallerLeft = 499

// handleScrapeAuth serves GET /v1/scrape-auth/{namespace}/{name}/{key}: the
// credential a monitor endpoint references. It is 404 unless the service runs
// with -scrape-auth-secrets, and the only authenticated route (see auth.go).
func (s *Server) handleScrapeAuth(w http.ResponseWriter, r *http.Request) {
	// Set first so every exit inherits it. A cache may otherwise store these
	// 404s heuristically (RFC 9111 4.2.2), and a cached "secret not found" would
	// outlive the RBAC fix or rotation that resolved it.
	w.Header().Set("Cache-Control", "no-store")
	if s.secretReads == nil {
		// Nothing to protect when the feature is off, so 404 rather than 401.
		// Warned because nothing else reports the mismatch: agents ask only for
		// refs this service served them, and those scrapes run without a
		// credential. The ref is not logged: it has not been validated yet.
		obs.ScrapeAuthFailures.WithLabelValues("disabled").Inc()
		if s.warnAuthOff.Allow(scrapeAuthWarnEvery) {
			s.log().Warn("a scrape-auth credential was requested but this service does not serve them; "+
				"every monitor endpoint declaring auth or TLS material will be scraped without it",
				"flag", "-scrape-auth-secrets",
				"note", "the agents were served monitor targets carrying secret refs, so enable "+
					"-scrape-auth-secrets (plus its secrets RBAC and -scrape-auth-token-file) or remove the "+
					"auth/TLS clauses from those monitors; further reports are suppressed for "+
					scrapeAuthWarnEvery.String())
		}
		writeError(w, http.StatusNotFound, "scrape auth secrets are not enabled (-scrape-auth-secrets)")
		return
	}
	// Authenticate before any lookup: an unauthenticated client must not be able
	// to probe which secret refs a monitor names (403 vs 404).
	if !s.authorizedForScrapeAuth(r) {
		// Never log the presented token or the Authorization header. `missing`
		// is an agent without -scrape-auth-token-file; `mismatch` is one whose
		// file differs from this service's.
		credential := "missing"
		if r.Header.Get("Authorization") != "" {
			credential = "mismatch"
		}
		obs.ScrapeAuthFailures.WithLabelValues("unauthorized").Inc()
		// Keyless: a per-peer table would grow with the fleet.
		if s.warnAuthToken.Allow(scrapeAuthWarnEvery) {
			s.log().Warn("scrape-auth request rejected: the caller did not present an accepted bearer token",
				"peer", peerip.From(r.RemoteAddr), "credential", credential,
				"tokenFile", "-scrape-auth-token-file",
				"note", "the agent's -scrape-auth-token-file must hold the same token as this service's; "+
					"a rotation is covered for five minutes on both sides, so a persistent rate is a "+
					"mismatch and not a rotation. Further reports are suppressed for "+scrapeAuthWarnEvery.String())
		}
		writeUnauthorized(w)
		return
	}
	ns, name, key := r.PathValue("namespace"), r.PathValue("name"), r.PathValue("key")
	// After the disabled 404 and the anonymous 401, so neither changes, and
	// before the allowlist, which is incomplete until the monitors have synced:
	// see requireReady.
	if !s.requireReady(w, "1") {
		return
	}
	if s.monitors == nil {
		// The allowlist is built from indexed monitors, so without
		// -servicemonitors nothing can ever be served.
		obs.ScrapeAuthFailures.WithLabelValues("no_monitors").Inc()
		if s.warnAuthNoMonitors.Allow(scrapeAuthWarnEvery) {
			s.log().Warn("a scrape-auth credential was requested but no monitors are indexed, so no secret ref "+
				"can be allowlisted",
				"flag", "-servicemonitors",
				"note", "-scrape-auth-secrets serves only Secret keys an indexed ServiceMonitor/PodMonitor "+
					"endpoint references; further reports are suppressed for "+scrapeAuthWarnEvery.String())
		}
		writeError(w, http.StatusNotFound, "no monitors indexed")
		return
	}
	// ServeMux unescapes %2F inside a wildcard segment, so the flat
	// "ns/name/key" allowlist key could be re-cut: tenant%2Fvictim/creds/token
	// would match the entry for namespace `tenant`, secret "victim/creds". A
	// pluggable SecretReader over a lister keyed by "ns/name" would then perform
	// the read. servicemonitors' secretRef.ref refuses to mint such an entry and
	// this refuses to match one.
	//
	// An array, not a map: a request with two bad segments must always be
	// refused for the same one.
	for _, seg := range [...]struct{ what, v string }{{"namespace", ns}, {"name", name}, {"key", key}} {
		what, v := seg.what, seg.v
		if errs := content.IsPathSegmentName(v); len(errs) > 0 {
			// Shipped agents never produce one, so a rate here is a hand-built
			// request. The value is clipped: only the header limit bounds it.
			obs.ScrapeAuthFailures.WithLabelValues("bad_request").Inc()
			if s.warnAuthSegment.Allow(scrapeAuthWarnEvery) {
				s.log().Warn("scrape-auth request rejected: a path segment cannot name a Kubernetes object",
					"segment", what, "value", clipSegment(v), "error", errs[0],
					"note", "further reports are suppressed for "+scrapeAuthWarnEvery.String())
			}
			writeError(w, http.StatusBadRequest,
				fmt.Sprintf("invalid %s %q: %s", what, v, errs[0]))
			return
		}
	}
	if ref := ns + "/" + name + "/" + key; !s.monitors.AuthSecretRefs().Has(ref) {
		// Usually the index disagreeing with what the agent was served (the
		// monitor stopped parsing, or its namespace is outside
		// -monitor-namespaces) rather than a hostile probe.
		//
		// Throttled per ref so two broken credentials do not mask each other,
		// but in its own table and under a clipped key: the segments are the
		// caller's, unbounded in length and number (see Server.warnAuthDenied).
		obs.ScrapeAuthFailures.WithLabelValues("not_allowed").Inc()
		if s.allowKeyed(s.warnAuthDenied, clipSegment(ns)+"\x00"+clipSegment(name)+"\x00"+clipSegment(key),
			"scrape-auth allowlist-miss", "refs", maxScrapeAuthDeniedRefs,
			"note", "the rate stays on kubescrape_scrape_auth_failures_total") {
			s.log().Warn("scrape-auth request refused: no indexed monitor endpoint references this secret key",
				"namespace", clipSegment(ns), "name", clipSegment(name), "key", clipSegment(key),
				"note", "check that the monitor naming it parsed (kubescrape_monitor_parse_errors_total) and "+
					"that its namespace is permitted by -monitor-namespaces; the target is scraped without the "+
					"credential meanwhile. Further failures for this ref are suppressed for "+
					scrapeAuthWarnEvery.String())
		}
		writeError(w, http.StatusForbidden, "secret is not referenced by any monitor endpoint")
		return
	}
	ref := secretRef{ns, name, key}
	val, err := s.secretReads.get(r.Context(), ref)
	switch {
	case err == nil:
	case errors.Is(err, errCallerLeft):
		writeError(w, statusCallerLeft, err.Error())
		return
	case errors.Is(err, errDraining):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	default:
		// Only a missing Secret or key is the client's 404. Anything else, an
		// RBAC denial above all, is a retryable upstream failure and must not
		// read as "no such secret".
		status := http.StatusNotFound
		if secretMissing(err) {
			obs.ScrapeAuthFailures.WithLabelValues("not_found").Inc()
		} else {
			status = http.StatusBadGateway
			s.noteSecretUpstream(ref, err)
			w.Header().Set("Retry-After", "5")
		}
		writeError(w, status, fmt.Sprintf("secret %s/%s key %s: %v", ns, name, key, err))
		return
	}
	// encoding/json replaces invalid UTF-8 with U+FFFD without an error, so a
	// credential made from raw bytes would reach the agent corrupted under a
	// 200. Refuse it instead.
	if !utf8.ValidString(val) {
		obs.ScrapeAuthFailures.WithLabelValues("not_utf8").Inc()
		// Its own key prefix: otherwise fixing an RBAC gap that reveals this
		// would be suppressed by the earlier warning for the same ref.
		if s.allowKeyed(s.warnRefs, "utf8:"+ns+"/"+name+"/"+key, "scrape-auth", "refs", maxScrapeAuthWarnRefs) {
			s.log().Warn("scrape-auth secret value is not valid UTF-8 and cannot be served as JSON",
				"namespace", ns, "name", name, "key", key,
				"note", "further failures for this ref are suppressed for "+scrapeAuthWarnEvery.String())
		}
		writeError(w, http.StatusUnprocessableEntity, fmt.Sprintf(
			"secret %s/%s key %s is not valid UTF-8; kubescrape serves credentials as JSON strings",
			ns, name, key))
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]string{"value": val})
}

// secretMissing reports whether a failed read means there is no such Secret or key.
func secretMissing(err error) bool {
	return apierrors.IsNotFound(err) || errors.Is(err, ErrSecretKeyNotFound)
}

// noteSecretUpstream counts and logs a read the API server refused or did not
// answer. Only the service can explain it: the agent sees just the status.
func (s *Server) noteSecretUpstream(ref secretRef, err error) {
	obs.ScrapeAuthFailures.WithLabelValues("upstream").Inc()
	// Throttled per ref so a second broken credential is not masked by the first.
	if s.allowKeyed(s.warnRefs, "read:"+ref.namespace+"/"+ref.name+"/"+ref.key, "scrape-auth", "refs", maxScrapeAuthWarnRefs) {
		s.log().Warn("resolving scrape-auth secret",
			"namespace", ref.namespace, "name", ref.name, "key", ref.key, "error", err,
			"note", "further failures for this ref are suppressed for "+scrapeAuthWarnEvery.String())
	}
}

// noteAbandonedRead reports an outage no request was left to report: with an
// agent's -scrape-timeout below secretReadTimeout, every caller of a hung API
// server leaves first.
func (s *Server) noteAbandonedRead(ref secretRef, err error) {
	if err != nil && !secretMissing(err) && !errors.Is(err, errDraining) {
		s.noteSecretUpstream(ref, err)
	}
}

// clipSegment bounds a caller-supplied path segment before it reaches a log
// line; only the request-head limit bounds it on the wire.
func clipSegment(v string) string {
	const maxLoggedSegmentBytes = 253
	return clip.Marked(v, maxLoggedSegmentBytes, "…(truncated)")
}
