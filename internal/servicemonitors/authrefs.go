// SPDX-License-Identifier: MIT

package servicemonitors

// The /v1/scrape-auth allowlist.

// AuthRefs is a read-only view of the memoised "namespace/name/key" set, shared
// by concurrent /v1/scrape-auth requests. It is a security boundary: an entry
// written into the set would let the service serve that Secret. The map is
// therefore unexported, rather than returned bare or cloned per request.
type AuthRefs struct{ refs map[string]struct{} }

// Has reports whether ref ("namespace/name/key") is allowlisted.
func (a AuthRefs) Has(ref string) bool {
	_, ok := a.refs[ref]
	return ok
}

// Len is the number of allowlisted references.
func (a AuthRefs) Len() int { return len(a.refs) }

// AuthSecretRefs returns every secret reference (Endpoint.secretRefs) named by
// an indexed ServiceMonitor or PodMonitor endpoint. The scrape-auth route
// serves ONLY these, so a caller cannot use it to read arbitrary cluster
// secrets. They include TLS private keys, which is part of why the route is
// authenticated.
//
// Memoised on the change token: every agent re-asks for each credential once a
// minute, and a rebuild walks all monitors under the index's read lock.
func (ix *Index) AuthSecretRefs() AuthRefs {
	// Read the token BEFORE the build, so a mutation during the harvest forces
	// a rebuild. The other order would leave a removed monitor's secret
	// reachable.
	gen := ix.Generation()
	ix.authMu.Lock()
	defer ix.authMu.Unlock()
	if !ix.authValid || ix.authGen != gen {
		ix.authRefs = ix.buildAuthSecretRefs()
		ix.authGen, ix.authValid = gen, true
	}
	return ix.authRefs
}

func (ix *Index) buildAuthSecretRefs() AuthRefs {
	ix.authBuilds.Add(1)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	out := map[string]struct{}{}
	add := func(eps []Endpoint) {
		for i := range eps {
			// Indexed, not ranged by value: secretRefs returns addresses of the
			// endpoint's fields.
			for _, ref := range eps[i].secretRefs() {
				if *ref != "" {
					out[*ref] = struct{}{}
				}
			}
		}
	}
	for _, m := range ix.monitors {
		add(m.Endpoints)
	}
	for _, m := range ix.podMonitors {
		add(m.Endpoints)
	}
	return AuthRefs{refs: out}
}
