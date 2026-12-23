// SPDX-License-Identifier: MIT

package server

// Bearer-token authentication for GET /v1/scrape-auth, the one route that
// serves Secret material. The rest of the v1 API is deliberately
// unauthenticated: it serves no secrets. This service holds cluster-wide
// `secrets: get`, so without a token this route would hand every Secret key a
// monitor endpoint references to anything that can connect.

import (
	"net/http"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
)

const scrapeAuthRealm = `Bearer realm="kubescrape scrape-auth"`

// authorizedForScrapeAuth reports whether r carries one of the configured
// scrape-auth bearer tokens (more than one only during a rotation's grace
// window).
//
// Fail closed: with no token source nothing is authorized. Config.Validate
// refuses that combination, but an embedder can build a Server directly.
func (s *Server) authorizedForScrapeAuth(r *http.Request) bool {
	if s.scrapeAuthTokens == nil {
		return false
	}
	return bearer.Authorized(r.Header.Get("Authorization"), s.scrapeAuthTokens())
}

// writeUnauthorized rejects an unauthenticated scrape-auth request. The body
// must not echo the presented token or reveal whether the secret exists.
func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", scrapeAuthRealm)
	w.Header().Set("Cache-Control", "no-store")
	writeError(w, http.StatusUnauthorized, "missing or invalid bearer token (-scrape-auth-token-file)")
}
