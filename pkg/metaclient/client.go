// SPDX-License-Identifier: MIT

// Package metaclient is the HTTP client for the kubescrape metadata service:
// it resolves a container ID, pod UID or pod IP to the pod/container metadata
// the service derives from its informer caches.
//
// Container lookups may block: a container ID can reach a node's agent up to a
// second before the kubelet has posted it to the API server, so the service
// holds the request until the ID appears or the wait elapses (see Container).
//
// A 200 carrying a positive Cache-Control max-age (and neither no-store nor
// no-cache) is cached, so repeat lookups are served locally until it expires
// and then revalidated — with a conditional GET when it carried an ETag; a
// response without such a max-age is not cached at all. The client has no
// metrics dependency; set Config.Observe to feed lookup outcomes into whatever
// metrics library the caller uses.
// Redirects are returned as status errors: the configured endpoint must serve
// metadata directly, so credentials and peer attribution stay on that endpoint.
//
// # Results are shared: treat them as read-only
//
// A cached response is decoded once, and every lookup of it receives a SHALLOW
// copy of that one value. The returned struct is the caller's own, but
// everything it reaches through a map, slice or pointer is the cache's: a Pod's
// Labels, Annotations, PodIPs, Containers, Owners and NamespaceMetadata (for
// ContainerMetadata, those of its Pod, and its Container's Ports), a
// NodeMetadata's maps, and the slice NodeTargets returns together with each
// target's embedded Pod. Writing into any of them corrupts later lookups and is
// a data race with other goroutines. Clone before modifying (maps.Clone,
// slices.Clone, or a deep copy for nested values).
package metaclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Request outcomes reported to Config.Observe.
const (
	// OutcomeOK is a fetch that hit the service and returned metadata.
	OutcomeOK = "ok"
	// OutcomeCached is a fetch served from the local cache without a request.
	OutcomeCached = "cached"
	// OutcomeNotModified is a conditional GET the service answered with 304.
	OutcomeNotModified = "not_modified"
	// OutcomeNotFound is a 404 (the object is unknown to the service).
	OutcomeNotFound = "not_found"
	// OutcomeError is a transport failure or an unexpected status.
	OutcomeError = "error"
)

// Client talks to a kubescrape metadata service. Responses carrying a positive
// Cache-Control max-age (without no-store or no-cache) are cached so repeat
// lookups (common on the concurrent ingest and cadvisor paths) are served
// locally or, once stale, revalidated cheaply with a conditional GET.
//
// A Client is safe for concurrent use, and the values its lookups return share
// their maps and slices with its cache and with every other caller: treat them
// as read-only and clone before modifying (see the package documentation).
type Client struct {
	base string
	http *http.Client
	now  func() time.Time

	// observeFn is Config.Observe.
	observeFn func(outcome string)

	// mu guards cache and lastSweep. The hit path only read-locks it, since it
	// is the inner loop of concurrent ingest enrichment.
	mu    sync.RWMutex
	cache map[string]cacheEntry
	// lastSweep is when idle entries were last swept (see evictLocked).
	lastSweep time.Time

	// log reports unexpected responses. Never log per request: lookups come
	// from concurrent ingest and cadvisor paths, so every line must be
	// throttled or a periodic aggregate.
	log *slog.Logger
	// statusWarn, decodeWarn and evictWarn throttle the repeatable complaints;
	// cacheReport paces the Debug summary.
	statusWarn  throttle
	decodeWarn  throttle
	evictWarn   throttle
	cacheReport throttle

	// Cumulative lookup outcomes, for the Debug cache summary. Atomic because
	// the hit path holds no exclusive lock.
	hits, revalidated, fetched, missing, failed atomic.Uint64

	// token, when set, authenticates requests to /v1/scrape-auth. It is called
	// per request so that a rotated Secret is picked up.
	token func() string
}

// observe reports an outcome when a hook is installed, and tallies it for the
// Debug cache summary.
func (c *Client) observe(outcome string) {
	switch outcome {
	case OutcomeCached:
		c.hits.Add(1)
	case OutcomeNotModified:
		c.revalidated.Add(1)
	case OutcomeOK:
		c.fetched.Add(1)
	case OutcomeNotFound:
		c.missing.Add(1)
	default:
		c.failed.Add(1)
	}
	c.reportCache()
	if c.observeFn != nil {
		c.observeFn(outcome)
	}
}

// warnInterval throttles the complaints that repeat on every lookup until the
// deployment is fixed.
const warnInterval = 5 * time.Minute

// logger is the client's logger, defaulting to the process default.
func (c *Client) logger() *slog.Logger {
	if c.log == nil {
		return slog.Default()
	}
	return c.log
}

// throttle gates a repeating complaint to at most once per interval. It reads
// the clock on every call, so a hot path must first check that it would log at
// all.
//
// It re-states internal/logdedupe.Throttle, because pkg/ must never import
// internal/ (pkg/boundary_test.go). Keep its two rules: a caller whose
// CompareAndSwap loses stays silent, and time is monotonic, so that a backwards
// clock step cannot silence it.
type throttle struct{ last atomic.Int64 }

// throttleEpoch is the origin throttle measures from. allow adds one to the
// offset, because zero means "never fired".
var throttleEpoch = time.Now()

func (t *throttle) allow(interval time.Duration) bool {
	now := int64(time.Since(throttleEpoch)) + 1
	last := t.last.Load()
	return (last == 0 || now-last >= int64(interval)) && t.last.CompareAndSwap(last, now)
}

// Config configures a Client.
type Config struct {
	// Base is the metadata service's URL, e.g. "http://kubescrape.monitoring".
	// A trailing slash is trimmed.
	Base string

	// Timeout is the overall per-request timeout. It MUST exceed the wait
	// passed to Container, which refuses one that is not shorter.
	Timeout time.Duration

	// Observe, if set, is called once per lookup with one of the Outcome*
	// constants, so that callers can feed their own metrics. Keep it cheap and
	// non-blocking: it runs on the caller's goroutine, inside the lookup.
	Observe func(outcome string)

	// ScrapeAuthToken supplies the bearer token sent with /v1/scrape-auth
	// requests, the only authenticated endpoint. It is called per request, so a
	// rotated token takes effect without a restart. Nil, or a func returning
	// "", sends no Authorization header, which the service rejects.
	ScrapeAuthToken func() string

	// Transport overrides the HTTP transport; nil takes NewTransport's. Read
	// there why it sets no proxy before supplying your own.
	Transport http.RoundTripper

	// Log receives this client's complaints: an unexpected status, a body it
	// could not decode, and the response cache at its hard cap. Nil takes
	// slog.Default().
	//
	// Each complaint is throttled, and there is no per-request line at any
	// level. A 404 is not logged, since it is an expected answer; Observe's
	// OutcomeNotFound carries its rate.
	Log *slog.Logger
}

// NewTransport returns the transport New uses when Config.Transport is nil. A
// caller that needs to change one field should start from it rather than from
// http.DefaultTransport, which uses proxies and keeps only two idle connections
// per host.
func NewTransport() *http.Transport {
	// All requests go to one host, so DefaultTransport's MaxIdleConnsPerHost of
	// 2 would close most connections under concurrent load.
	return &http.Transport{
		// No proxy, deliberately: a proxy replaces the source address /v1/self
		// attributes the caller by, so a cluster-wide HTTP_PROXY would stamp
		// the PROXY's pod onto every agent's own metrics.
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// New creates a client for the service at cfg.Base.
func New(cfg Config) *Client {
	rt := cfg.Transport
	if rt == nil {
		rt = NewTransport()
	}
	return &Client{
		log:  cfg.Log,
		base: strings.TrimRight(cfg.Base, "/"),
		http: &http.Client{
			Timeout: cfg.Timeout, Transport: rt,
			// Redirects can forward scrape-auth credentials to another path or
			// port on the same host, or change the peer /v1/self identifies.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		now:       time.Now,
		cache:     make(map[string]cacheEntry),
		observeFn: cfg.Observe,
		token:     cfg.ScrapeAuthToken,
	}
}

// ScrapeAuth fetches the value of a Secret key that a monitor endpoint
// references, by its "namespace/name/key" reference. The service serves it only
// when it runs with -scrape-auth-secrets, and only for a reference some indexed
// monitor names. Responses are no-store; callers cache briefly themselves.
func (c *Client) ScrapeAuth(ctx context.Context, ref string) (string, error) {
	// Escape each segment, so that a hostile one cannot splice path segments, a
	// query or a fragment into the request.
	segs := strings.Split(ref, "/")
	for i, seg := range segs {
		segs[i] = url.PathEscape(seg)
	}
	out, err := getObject[scrapeAuthResponse](ctx, c, c.base+"/v1/scrape-auth/"+strings.Join(segs, "/"), request{authed: true})
	if err != nil {
		return "", err
	}
	return out.Value, nil
}

type scrapeAuthResponse struct {
	Value string `json:"value"`
}

// Container fetches metadata for a container ID, letting the service wait up to
// wait for the metadata to appear. wait must be shorter than Config.Timeout,
// which covers the whole request including the server-side wait; any other
// is refused with an error.
//
// The result shares its maps and slices with the cache: treat it as read-only
// (see the package documentation).
func (c *Client) Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	if wait > 0 && c.http.Timeout > 0 && wait >= c.http.Timeout {
		c.observe(OutcomeError)
		return nil, fmt.Errorf("metaclient: Container wait %v must be shorter than Config.Timeout %v (the timeout covers the whole request, so the server-side wait could never elapse)", wait, c.http.Timeout)
	}
	key := c.base + "/v1/containers/" + url.PathEscape(kubemeta.NormalizeContainerID(id))
	return getObject[kubemeta.ContainerMetadata](ctx, c, key, request{wait: wait, hasWait: true})
}

// PodByName fetches metadata for one pod by namespace and name. The result
// shares its maps and slices with the cache: treat it as read-only.
func (c *Client) PodByName(ctx context.Context, namespace, name string) (*kubemeta.Pod, error) {
	return getObject[kubemeta.Pod](ctx, c, c.base+"/v1/pods/"+url.PathEscape(namespace)+"/"+url.PathEscape(name), request{})
}

// PodByUID fetches metadata for one pod by UID. The result shares its maps and
// slices with the cache: treat it as read-only.
func (c *Client) PodByUID(ctx context.Context, uid string) (*kubemeta.Pod, error) {
	return getObject[kubemeta.Pod](ctx, c, c.base+"/v1/pod-uids/"+url.PathEscape(uid), request{})
}

// PodByIP fetches metadata for the live pod owning a pod IP (404 for
// unknown, deleted, or hostNetwork pods). The result shares its maps and
// slices with the cache: treat it as read-only.
func (c *Client) PodByIP(ctx context.Context, ip string) (*kubemeta.Pod, error) {
	return getObject[kubemeta.Pod](ctx, c, c.base+"/v1/pod-ips/"+url.PathEscape(ip), request{})
}

// Self fetches metadata for the pod the CALLER runs in, which the service
// identifies by the connection's source address (GET /v1/self). It fails with a
// 404 error when the caller is not a live, non-hostNetwork pod, or is behind a
// hop that rewrites the source address.
//
// The response is cached like the other lookups, so re-reading it to pick up a
// relabelled pod is cheap. The result shares its maps and slices with the
// cache: treat it as read-only.
func (c *Client) Self(ctx context.Context) (*kubemeta.Pod, error) {
	return getObject[kubemeta.Pod](ctx, c, c.base+"/v1/self", request{})
}

// Node fetches the labels and annotations of a node. The result shares its
// maps with the cache: treat it as read-only.
func (c *Client) Node(ctx context.Context, name string) (*kubemeta.NodeMetadata, error) {
	return getObject[kubemeta.NodeMetadata](ctx, c, c.base+"/v1/nodes/"+url.PathEscape(name)+"/metadata", request{})
}

// NodeTargets fetches the Prometheus scrape targets (with embedded pod
// metadata) for a node. The returned slice IS the cache's: do not sort,
// compact, append to or write through it. Copy it first (slices.Clone, plus a
// deep copy of any Pod field you change).
func (c *Client) NodeTargets(ctx context.Context, node string) ([]kubemeta.ScrapeTarget, error) {
	resp, err := getObject[kubemeta.NodeTargets](ctx, c, c.base+"/v1/nodes/"+url.PathEscape(node)+"/targets", request{})
	if err != nil {
		return nil, err
	}
	return resp.Targets, nil
}

// getObject fetches the resource cached under key into a fresh T.
func getObject[T any](ctx context.Context, c *Client, key string, req request) (*T, error) {
	v := new(T)
	if err := c.get(ctx, key, req, v); err != nil {
		return nil, err
	}
	return v, nil
}

// request carries what a lookup sends beside its cache key.
type request struct {
	// authed marks the one authenticated route, /v1/scrape-auth.
	authed bool
	// wait, when hasWait is set, is the container endpoint's server-side wait.
	// It is not part of the key, so lookups differing only in wait share one
	// entry. hasWait is separate because ?wait=0s differs from no wait: the
	// service then applies its own default.
	wait    time.Duration
	hasWait bool
}

func (r request) requestURL(key string) string {
	if !r.hasWait {
		return key
	}
	return key + "?wait=" + r.wait.String()
}

// get fetches the resource cached under key into v. key is the request URL
// WITHOUT a query; req carries the rest.
func (c *Client) get(ctx context.Context, key string, req request, v any) error {
	entry, cached, fresh := c.lookupEntry(key, v)
	if fresh {
		c.observe(OutcomeCached)
		copyDecoded(v, entry.decoded)
		return nil
	}
	return c.fetch(ctx, req.requestURL(key), key, entry, cached, req.authed, v)
}

// fetch performs the HTTP request (revalidating with the entry's ETag when
// cached), stores a cacheable 200, and decodes into v.
func (c *Client) fetch(ctx context.Context, u, key string, entry cacheEntry, cached, authed bool, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		// Config.Observe is called once per lookup, so every exit must report.
		c.observe(OutcomeError)
		return err
	}
	if cached && entry.etag != "" {
		req.Header.Set("If-None-Match", entry.etag)
	}
	// Only the secret-bearing endpoint gets the token.
	if authed && c.token != nil {
		if tok := c.token(); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	requestedAt := c.now()
	resp, err := c.http.Do(req)
	if err != nil {
		c.observe(OutcomeError)
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	// Anchored before Do: network and body-reading time spend the lifetime too.
	var expires time.Time
	if ttl := maxAge(resp); ttl > 0 {
		expires = requestedAt.Add(ttl)
	}

	switch {
	case resp.StatusCode == http.StatusNotModified && cached && entry.etag != "":
		// Refresh only the entry this request validated: a concurrent fetch may
		// have stored a newer one.
		c.refreshEntry(key, entry, expires)
		c.observe(OutcomeNotModified)
		// lookupEntry only reports cached for an entry of v's type.
		copyDecoded(v, entry.decoded)
		return nil
	case resp.StatusCode == http.StatusOK:
		if expires.IsZero() {
			c.refreshEntry(key, entry, expires)
		}
		// BOUNDED: a misdirected endpoint may stream without end. A legitimate
		// response reaches the cap only when a node's pods carry enormous
		// labels, which the service does not bound; that agent then gets no
		// targets (an accepted residual, docs/CONFIGURATION.md).
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
		if err != nil {
			c.observe(OutcomeError)
			return fmt.Errorf("metaclient: reading %s: %w", u, err)
		}
		if len(body) > maxResponseBytes {
			return c.undecodable(u, body, fmt.Errorf("response exceeds %d bytes", maxResponseBytes))
		}
		if !expires.IsZero() {
			// Decode into a value the CACHE owns, not into v, which the caller
			// may overwrite.
			dec := reflect.New(reflect.TypeOf(v).Elem())
			if err := json.Unmarshal(body, dec.Interface()); err != nil {
				return c.undecodable(u, body, err)
			}
			c.mu.Lock()
			c.cache[key] = cacheEntry{decoded: dec.Interface(), etag: resp.Header.Get("ETag"), expires: expires, used: c.now()}
			dropped, held := c.evictLocked()
			c.mu.Unlock()
			// Report with the lock RELEASED: a log write can block, and c.mu
			// would then stall every concurrent lookup.
			c.reportEviction(dropped, held)
			c.observe(OutcomeOK)
			reflect.ValueOf(v).Elem().Set(dec.Elem())
			return nil
		}
		if err := json.Unmarshal(body, v); err != nil {
			return c.undecodable(u, body, err)
		}
		c.observe(OutcomeOK)
		return nil
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode == http.StatusNotFound {
			// Not logged: a 404 is an expected answer, for example for a
			// container the kubelet has not posted yet.
			c.observe(OutcomeNotFound)
		} else {
			c.observe(OutcomeError)
			// The body is deliberately not logged: anything may have answered
			// at an operator-supplied URL.
			if c.statusWarn.allow(warnInterval) {
				c.logger().Warn("the metadata service returned an unexpected status; metadata for this object cannot be resolved",
					"url", u, "status", resp.StatusCode)
			}
		}
		return &StatusError{Code: resp.StatusCode, URL: u, Body: strings.TrimSpace(string(body))}
	}
}

// undecodable reports a 200 whose body could not be decoded: an error outcome,
// a throttled warning and a typed *DecodeError.
func (c *Client) undecodable(u string, body []byte, err error) error {
	c.observe(OutcomeError)
	c.warnUndecodable(u, body, err)
	return decodeError(u, err)
}

// warnUndecodable logs a 200 whose body could not be decoded, since callers
// often only count the error. truncated tells a body cut at the read cap from a
// malformed one.
func (c *Client) warnUndecodable(u string, body []byte, err error) {
	if !c.decodeWarn.allow(warnInterval) {
		return
	}
	c.logger().Warn("the metadata service's response could not be decoded; this endpoint is probably not a kubescrape metadata service",
		"url", u, "error", err, "bytes", len(body), "truncated", len(body) > maxResponseBytes)
}

// maxResponseBytes caps a metadata response body; the largest legitimate one is
// a node's target list.
const maxResponseBytes = 64 << 20

// StatusError is a non-200 response from the metadata service.
type StatusError struct {
	Code int
	// URL is the request that produced the status; may be empty for a
	// StatusError a caller constructed itself.
	URL  string
	Body string
}

func (e *StatusError) Error() string {
	if e.URL == "" {
		return fmt.Sprintf("metadata service returned %d: %s", e.Code, e.Body)
	}
	return fmt.Sprintf("metadata service at %s returned %d: %s", e.URL, e.Code, e.Body)
}

// DecodeError reports a metadata-service response this client could not decode.
type DecodeError struct {
	// URL is the request whose body could not be decoded.
	URL string
	// Err is encoding/json's error.
	Err error
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("metaclient: decoding the metadata service's response from %s: %v", e.URL, e.Err)
}

func (e *DecodeError) Unwrap() error { return e.Err }

func decodeError(u string, err error) error { return &DecodeError{URL: u, Err: err} }

// IsNotFound reports whether err is (or wraps) a 404 from the metadata
// service.
func IsNotFound(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Code == http.StatusNotFound
}
