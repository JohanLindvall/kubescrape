// SPDX-License-Identifier: MIT

package server

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/JohanLindvall/haste/xxh3"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// cachePolicy selects the cache headers a metadata response carries.
type cachePolicy int

const (
	// cacheNone sends an explicit no-store. Pod IPs recycle, so a cached answer
	// could name an address's old owner, and a response with no freshness
	// information may still be cached heuristically (RFC 9111 4.2.2).
	cacheNone cachePolicy = iota
	// cacheShared is the standard metadata caching: max-age + ETag.
	cacheShared
	// cachePrivate is cacheShared plus `private`, for a response that identifies
	// the caller (/v1/self): a shared cache would hand it to the next caller.
	cachePrivate
)

// noStore is the Cache-Control for a response with no freshness lifetime: the
// cacheNone 200s and every 404, which a cache may otherwise store heuristically
// (RFC 9111 4.2.2). Empty for cacheShared, whose 200s are cached on purpose and
// whose misses are cheap to re-ask.
func (p cachePolicy) noStore() string {
	switch p {
	case cacheNone:
		return "no-store"
	case cachePrivate:
		return "private, no-store"
	}
	return ""
}

// writeCached serves a 200 metadata response with Cache-Control max-age and an
// ETag, answering a matching If-None-Match with 304. With a zero TTL it writes
// plain uncached JSON. private marks a response that identifies the caller.
func (s *Server) writeCached(w http.ResponseWriter, r *http.Request, v any, private bool) {
	if s.cacheTTL <= 0 {
		if private {
			// Without a freshness lifetime a shared cache may still store a 200
			// heuristically, and this one must not reach the next caller.
			w.Header().Set("Cache-Control", "private, no-store")
		}
		s.writeJSON(w, http.StatusOK, v)
		return
	}
	body, etag, ok := s.encodeCached(w, v, "metadata response")
	if !ok {
		return
	}
	s.writeCachedBody(w, r, body, etag, private)
}

// encodeCached marshals a cached response and computes its entity tag. A value
// that cannot be encoded is reported and answered 500 here, and ok is false; that
// needs the body marshalled whole and not streamed.
func (s *Server) encodeCached(w http.ResponseWriter, v any, what string) (body []byte, etag string, ok bool) {
	body, err := json.Marshal(v)
	if err != nil {
		s.reportEncodeFailure(what, encodeAnswered500, err)
		writeError(w, http.StatusInternalServerError, "encoding response")
		return nil, "", false
	}
	return body, entityTag(body), true
}

// writeCachedBody serves an already-encoded body under its entity tag, or the
// 304 a matching validator asks for.
func (s *Server) writeCachedBody(w http.ResponseWriter, r *http.Request, body []byte, etag string, private bool) {
	cc := cacheControlFor(s.maxAgeSeconds(), private)
	if match := r.Header.Get("If-None-Match"); match != "" && etagMatches(match, etag) {
		writeNotModified(w, etag, cc)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", cc)
	h.Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// writeNotModified is the only place a 304 is written, so that writeCachedBody
// and the node-targets memo agree on its headers.
func writeNotModified(w http.ResponseWriter, etag, cacheControl string) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", cacheControl)
	h.Set("ETag", etag)
	w.WriteHeader(http.StatusNotModified)
}

// entityTag is the ETag of a response body: its 128-bit digest as 32 quoted hex
// digits. Zero-padded, because dropping leading zeros would let two digests
// render as the same tag.
func entityTag(body []byte) string { return formatTag(bodyHash(body)) }

// formatTag renders one digest; separate from entityTag so a test can choose it.
func formatTag(h xxh3.Uint128) string {
	var half [8]byte
	var out [2 + 32]byte
	out[0] = '"'
	binary.BigEndian.PutUint64(half[:], h.Hi)
	hex.Encode(out[1:17], half[:])
	binary.BigEndian.PutUint64(half[:], h.Lo)
	hex.Encode(out[17:33], half[:])
	out[33] = '"'
	return string(out[:])
}

// etagMatches evaluates an If-None-Match header against the current entity tag
// per RFC 9110: a comma-separated list compared weakly, with "*" matching
// anything. Our tags contain no commas, so splitting on them is exact. SplitSeq
// because the header is the client's and Split would allocate in proportion to
// it.
func etagMatches(header, etag string) bool {
	for candidate := range strings.SplitSeq(header, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" {
			return true
		}
		if strings.TrimPrefix(candidate, "W/") == etag {
			return true
		}
	}
	return false
}

// bodyHash is the ETag digest. 128 bits because the body is partly
// tenant-controlled (pod annotations) and a collision would answer 304 for a
// changed target list, leaving the agent on the old one. xxh3 because this runs
// over the full body of every cached response.
func bodyHash(b []byte) xxh3.Uint128 { return xxh3.Sum128(b) }

// maxAgeSeconds is the TTL in whole seconds, rounded up: truncating a sub-second
// TTL to 0 would tell the client not to cache at all. The node-targets memo must
// use it too: if the memo rounded down, it would refuse every revalidation the
// 200 seeded.
func (s *Server) maxAgeSeconds() int {
	return max(1, int(s.cacheTTL/time.Second))
}

// cacheControlFor renders a freshness lifetime of maxAge seconds. A parameter
// because the node-targets memo's wall-clock fallback grants only the remaining
// window.
func cacheControlFor(maxAge int, private bool) string {
	cc := "max-age=" + strconv.Itoa(maxAge)
	if private {
		cc = "private, " + cc
	}
	return cc
}

// nodeTargetsETag is one node's memoised target-list tag and when it was built
// or last validated.
type nodeTargetsETag struct {
	etag    string
	builtAt time.Time
	valid   targetsValidity
}

// targetsValidity is the composite change token of every source nodeTargets
// reads. Compared component by component: folding them into one value could
// alias and call a changed cluster unchanged.
//
// wired reports that every source publishes a token. An unwired source looks
// like one that never changes, so it must not validate anything. A nil Monitors
// index is not unwired: no monitor targets can exist, so its constant zero is
// right.
type targetsValidity struct {
	pods, owners, services, monitors uint64
	wired                            bool
}

// targetsValidity samples every source nodeTargets derives from. Callers must
// load it before reading the data: a change landing mid-derivation then leaves
// the memo with the older token, and the next revalidation rebuilds. The pod
// component is the node's own token, so pod churn elsewhere does not lapse it.
func (s *Server) targetsValidity(node string) targetsValidity {
	if s.ownerGeneration == nil || s.store == nil || s.services == nil {
		return targetsValidity{}
	}
	v := targetsValidity{
		pods:     s.store.NodeGeneration(node),
		owners:   s.ownerGeneration(),
		services: s.services.Generation(),
		wired:    true,
	}
	if s.monitors != nil {
		v.monitors = s.monitors.Generation()
	}
	return v
}

// maxNodeTargetETags bounds the memo. Entries exist only for nodes the store has
// pods on, and only the sweep at the cap deletes them, so nodes that left the
// cluster linger until then.
//
// The sweep first drops entries that can only produce a rebuild
// (nodeTargetsUnusable). Only if there are none does it drop those not
// revalidated for a whole TTL, so the memo rotates and does not freeze on the
// first nodes. If neither frees room the new tag is not memoised, and that
// node's revalidations rebuild.
const maxNodeTargetETags = 8192

// nodeTargetsNotModified answers a conditional GET for a node's targets from the
// ETag memo, without deriving and marshalling the response, and reports whether
// it did.
//
// If every source publishes a change token and none has moved since the build,
// the client's copy is current and the 304 grants a full max-age.
//
// If some source is unwired, the wall clock bounds staleness instead: only the
// window remaining until builtAt+TTL is granted. A full max-age here would let a
// client keep its copy until builtAt+2×TTL, although the list may have changed
// just after builtAt. A client that honours max-age therefore usually finds
// the memo expired on this path.
//
// Only the tag is memoised: a body holds the node's whole pod set, and one per
// node would exhaust the process's memory.
func (s *Server) nodeTargetsNotModified(w http.ResponseWriter, r *http.Request, node string) bool {
	if s.cacheTTL <= 0 {
		return false
	}
	match := r.Header.Get("If-None-Match")
	if match == "" {
		return false
	}
	// Sampled before the memo is read, so a change landing between the two
	// causes a rebuild.
	cur := s.targetsValidity(node)

	s.targetsMu.Lock()
	e, ok := s.targetsETags[node]
	s.targetsMu.Unlock()
	if !ok || !etagMatches(match, e.etag) {
		return false
	}

	var maxAge int
	if cur.wired && e.valid.wired {
		// A mismatch means rebuild. Falling through to the clock would answer
		// 304 for a list that has changed.
		if e.valid != cur {
			return false
		}
		// builtAt moves with the grant so the fallback below stays truthful,
		// and the sweep sees the entry as used.
		maxAge = s.maxAgeSeconds()
		now := s.now()
		s.targetsMu.Lock()
		if cached, still := s.targetsETags[node]; still && cached.etag == e.etag {
			cached.builtAt = now
			s.targetsETags[node] = cached
		}
		s.targetsMu.Unlock()
	} else {
		// The remaining window is floored so the client's expiry cannot pass
		// builtAt+TTL; under a second counts as expired. A sub-second TTL would
		// then never grant anything, so there it matches the 200, which already
		// rounded its own window up to a second.
		remaining := s.cacheTTL - s.now().Sub(e.builtAt)
		maxAge = int(remaining / time.Second)
		if maxAge < 1 && remaining > 0 && s.cacheTTL < time.Second {
			maxAge = s.maxAgeSeconds()
		}
	}
	if maxAge < 1 {
		return false
	}
	obs.NodeTargetsBuilds.WithLabelValues("memo_hit").Inc()
	writeNotModified(w, e.etag, cacheControlFor(maxAge, false))
	return true
}

// rememberNodeTargets memoises the tag of a node's freshly built target list.
// valid must have been sampled before the build.
func (s *Server) rememberNodeTargets(node, etag string, valid targetsValidity) {
	if etag == "" { // caching disabled, or the response failed to encode
		return
	}
	now := s.now()
	s.targetsMu.Lock()
	defer s.targetsMu.Unlock()
	if s.targetsETags == nil {
		s.targetsETags = make(map[string]nodeTargetsETag)
	}
	if _, held := s.targetsETags[node]; !held && len(s.targetsETags) >= maxNodeTargetETags {
		if !s.evictNodeTargetsLocked(func(k string, e nodeTargetsETag) bool {
			return s.nodeTargetsUnusable(k, e, valid, now)
		}) {
			s.evictNodeTargetsLocked(func(_ string, e nodeTargetsETag) bool {
				return now.Sub(e.builtAt) >= s.cacheTTL
			})
		}
		if len(s.targetsETags) >= maxNodeTargetETags {
			return
		}
	}
	s.targetsETags[node] = nodeTargetsETag{etag: etag, builtAt: now, valid: valid}
}

// evictNodeTargetsLocked deletes every memo entry drop selects, reporting
// whether it deleted any. Called with targetsMu held.
func (s *Server) evictNodeTargetsLocked(drop func(node string, e nodeTargetsETag) bool) bool {
	freed := false
	for k, e := range s.targetsETags {
		if drop(k, e) {
			delete(s.targetsETags, k)
			freed = true
		}
	}
	return freed
}

// nodeTargetsUnusable reports whether a memo entry can only ever produce a
// rebuild.
//
// cur is the token the triggering build sampled. Tokens only advance, so an entry
// older in any component is stale; testing inequality instead would drop
// entries built after cur was sampled. The pod component is compared with the
// entry's own node, since cur's belongs to another node.
//
// Called with targetsMu held. NodeGeneration takes the store's read lock, so
// nothing may take targetsMu under the store's lock.
func (s *Server) nodeTargetsUnusable(node string, e nodeTargetsETag, cur targetsValidity, now time.Time) bool {
	if !cur.wired || !e.valid.wired {
		// The wall-clock fallback: past the TTL the memo is never consulted.
		return now.Sub(e.builtAt) >= s.cacheTTL
	}
	if e.valid.owners < cur.owners || e.valid.services < cur.services || e.valid.monitors < cur.monitors {
		return true
	}
	return e.valid.pods < s.store.NodeGeneration(node)
}
