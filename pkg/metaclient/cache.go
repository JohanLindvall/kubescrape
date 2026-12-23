// SPDX-License-Identifier: MIT

package metaclient

// The response cache. The request path that fills it is fetch, in client.go.

import (
	"context"
	"log/slog"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// cacheReportInterval paces the Debug cache summary.
const cacheReportInterval = time.Minute

// reportCache writes the periodic Debug summary of the response cache. It runs
// once per lookup, so the level is checked BEFORE the throttle: the throttle
// reads the clock, and a slot spent while Debug is off would delay the first
// summary after the level is raised.
func (c *Client) reportCache() {
	log := c.logger()
	if !log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	if !c.cacheReport.allow(cacheReportInterval) {
		return
	}
	c.mu.RLock()
	entries := len(c.cache)
	c.mu.RUnlock()
	// Cumulative, so that it cannot be misread as a rate.
	log.Debug("metadata cache", "entries", entries, "maxEntries", maxCacheEntries,
		"hits", c.hits.Load(), "notModified", c.revalidated.Load(), "fetched", c.fetched.Load(),
		"notFound", c.missing.Load(), "errors", c.failed.Load())
}

type cacheEntry struct {
	// decoded is the response body unmarshaled into the caller's result type (a
	// pointer), so that hits skip the JSON decode. It is never mutated after
	// storing; hits get a SHALLOW copy whose maps and slices are shared.
	decoded any
	etag    string
	expires time.Time
	// used is when this entry was last read or written. Eviction sweeps on it,
	// not on expires: an expired entry still carries the ETag that turns the
	// next read into a 304.
	used time.Time
}

// lookupEntry reads the cache, classifying the entry as fresh (serve locally),
// stale but present (revalidate with If-None-Match), or absent. An entry of
// another type than v cannot be copied out, so it is dropped and reported
// absent.
func (c *Client) lookupEntry(key string, v any) (entry cacheEntry, cached, fresh bool) {
	now := c.now()
	c.mu.RLock()
	entry, cached = c.cache[key]
	c.mu.RUnlock()
	if !cached {
		return cacheEntry{}, false, false
	}
	if !sameType(v, entry.decoded) {
		c.mu.Lock()
		// Re-check under the write lock: another goroutine may have stored an
		// entry this caller can use.
		if cur, ok := c.cache[key]; ok && !sameType(v, cur.decoded) {
			delete(c.cache, key)
		}
		c.mu.Unlock()
		return cacheEntry{}, false, false
	}
	// Refreshed coarsely: writing it on every hit would put the exclusive lock
	// on the read path. Not gated on freshness, so that a stale entry still
	// being read keeps its ETag.
	if now.Sub(entry.used) >= usedStampGranularity {
		c.mu.Lock()
		if cur, ok := c.cache[key]; ok && cur.used.Equal(entry.used) {
			cur.used = now
			c.cache[key] = cur
		}
		c.mu.Unlock()
		entry.used = now
	}
	return entry, true, now.Before(entry.expires)
}

// usedStampGranularity is how stale an entry's idle stamp may get before a hit
// refreshes it: small against cacheMaxIdle, so that a live entry is never
// swept.
const usedStampGranularity = cacheMaxIdle / 10

// cacheSweepEvery is how often IDLE entries are swept below the cap.
const cacheSweepEvery = time.Minute

// cacheMaxIdle is how long an unread entry is kept. It must exceed the slowest
// poll any caller makes (1m), or that caller loses its ETag and re-fetches a
// full body every time.
const cacheMaxIdle = 5 * time.Minute

// maxCacheEntries bounds the response cache, which otherwise grows with every
// container or pod URL ever fetched.
const maxCacheEntries = 4096

// evictLowWater is the size eviction trims down to once the cap is exceeded. It
// is below the cap so that the O(n) sweeps, which hold the shared lock, do not
// run on every insert while full.
const evictLowWater = maxCacheEntries * 3 / 4

// evictLocked sweeps idle entries, then, over the cap, drops arbitrary ones,
// returning how many of those it dropped and how many entries remain. Caller
// holds the mutex, so it must not log: see reportEviction.
func (c *Client) evictLocked() (dropped, held int) {
	now := c.now()
	// Sweep below the cap too, or a node with pod churn holds thousands of dead
	// containers' pod documents.
	over := len(c.cache) > maxCacheEntries
	if !over && now.Sub(c.lastSweep) < cacheSweepEvery {
		return 0, len(c.cache)
	}
	c.lastSweep = now
	for k, e := range c.cache {
		if now.Sub(e.used) > cacheMaxIdle {
			delete(c.cache, k)
		}
	}
	if !over {
		return 0, len(c.cache)
	}
	before := len(c.cache)
	for k := range c.cache {
		if len(c.cache) <= evictLowWater {
			break
		}
		delete(c.cache, k)
	}
	return before - len(c.cache), len(c.cache)
}

// reportEviction warns that live entries were evicted at the hard cap. Their
// ETags are lost, so their next lookups fetch full bodies from the service.
// Call it with c.mu NOT held.
func (c *Client) reportEviction(dropped, held int) {
	if dropped <= 0 || !c.evictWarn.allow(warnInterval) {
		return
	}
	c.logger().Warn("the metadata response cache is at its hard cap; evicted entries lose their ETag, so their next lookup re-fetches a full body",
		"dropped", dropped, "entries", held, "maxEntries", maxCacheEntries)
}

// sameType reports whether src can be copied into dst: both must be pointers to
// the same type.
func sameType(dst, src any) bool {
	if src == nil {
		return false
	}
	dv, sv := reflect.ValueOf(dst), reflect.ValueOf(src)
	return dv.Kind() == reflect.Pointer && dv.Type() == sv.Type()
}

// copyDecoded sets *dst = *src. The copy is shallow. Types are checked by
// lookupEntry.
func copyDecoded(dst, src any) {
	reflect.ValueOf(dst).Elem().Set(reflect.ValueOf(src).Elem())
}

// refreshEntry updates only the snapshot this request validated; a concurrent
// fetch may have replaced it, even with the same ETag. A zero expires (a
// response without a usable TTL) drops the entry.
func (c *Client) refreshEntry(key string, entry cacheEntry, expires time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.cache[key]; ok && cur.decoded == entry.decoded {
		if expires.IsZero() {
			delete(c.cache, key)
			return
		}
		cur.used = c.now()
		cur.expires = expires
		c.cache[key] = cur
	}
}

// maxCacheTTL caps the freshness lifetime this client honours. Without it a
// large max-age overflows time.Duration, making the entry permanent or never
// cached.
const maxCacheTTL = 24 * time.Hour

// maxAge returns the remaining freshness lifetime of a response: its
// Cache-Control max-age less Age, clamped to maxCacheTTL. It is zero (do not
// cache) when max-age is absent, malformed or repeated, or when no-store or
// no-cache is present.
//
// Directive names are case-insensitive and repeated headers form one list (RFC
// 9111 §5.2, RFC 9110 §5.3); reading them otherwise would cache a no-store
// response.
func maxAge(resp *http.Response) time.Duration {
	var seconds uint64
	seen := false
	for _, line := range resp.Header.Values("Cache-Control") {
		for line != "" {
			var part string
			part, line = nextDirective(line)
			name, value, _ := strings.Cut(part, "=")
			name = strings.TrimSpace(name)
			if strings.EqualFold(name, "no-store") || strings.EqualFold(name, "no-cache") {
				return 0
			}
			if !strings.EqualFold(name, "max-age") {
				continue
			}
			// Conflicting lifetimes cannot authorize a cache hit.
			if seen {
				return 0
			}
			seen = true
			value = strings.TrimSpace(value)
			if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
				value = value[1 : len(value)-1]
			}
			var err error
			seconds, err = strconv.ParseUint(value, 10, 63)
			if err != nil {
				return 0
			}
		}
	}
	// A proxy's Age has already spent part of max-age.
	if ages := resp.Header.Values("Age"); len(ages) > 0 {
		if len(ages) != 1 {
			return 0
		}
		age, err := strconv.ParseUint(strings.TrimSpace(ages[0]), 10, 64)
		if err != nil || age >= seconds {
			return 0
		}
		seconds -= age
	}
	return time.Duration(min(seconds, uint64(maxCacheTTL/time.Second))) * time.Second
}

// nextDirective splits off the first directive of a Cache-Control list,
// ignoring commas inside a quoted value.
func nextDirective(line string) (part, rest string) {
	quoted := false
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '\\':
			if quoted {
				i++ // quoted-pair: the next byte cannot close the string
			}
		case '"':
			quoted = !quoted
		case ',':
			if !quoted {
				return line[:i], line[i+1:]
			}
		}
	}
	return line, ""
}
