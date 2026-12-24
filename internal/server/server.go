// SPDX-License-Identifier: MIT

// Package server exposes the metadata store over HTTP.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// MetadataResolver enriches pods with related-object metadata. Resolve's second
// result is how many ownerReferences its per-pod ceiling refused
// (owners.MaxOwners), served as kubemeta.Pod.OwnersOmitted.
type MetadataResolver interface {
	Resolve(namespace string, refs []metav1.OwnerReference) ([]kubemeta.Owner, int)
	Namespace(name string) *kubemeta.ObjectMeta
	Node(name string) *kubemeta.ObjectMeta
}

// Config configures the HTTP server.
type Config struct {
	Store    *store.Store
	Services *services.Index
	// Monitors serves ServiceMonitor-derived targets (nil = disabled).
	Monitors *servicemonitors.Index
	Resolver MetadataResolver
	// OwnerGeneration is the change token of the informer caches Resolver reads
	// (owners.Changes.Generation). nil makes the node-targets ETag memo fall back
	// to the wall clock (see targetsValidity).
	OwnerGeneration func() uint64
	// MaxWait is the default and maximum time a container lookup may block
	// waiting for metadata to appear. Requests may shorten it with ?wait=.
	MaxWait time.Duration
	// CacheTTL sets the max-age on metadata responses (Cache-Control + ETag),
	// letting the agent's HTTP client serve repeat lookups locally. 0 disables
	// cache headers.
	CacheTTL time.Duration
	// Ready is closed once the informer caches have synced.
	Ready <-chan struct{}
	// Secrets serves the Secrets monitor endpoints reference on
	// GET /v1/scrape-auth; nil disables the endpoint (404). It requires secrets
	// RBAC and sends secret material over the cluster-internal HTTP channel.
	Secrets SecretReader
	// ScrapeAuthTokens yields the bearer tokens accepted on GET /v1/scrape-auth,
	// and only there. Required whenever Secrets is set (see Validate). It is
	// evaluated per request, and during a rotation it returns the previous token
	// too, so agents and service need not switch together.
	ScrapeAuthTokens func() []string
	// Log receives the server-side events. nil uses slog.Default().
	Log *slog.Logger
}

// Validate reports a configuration that must not start the process: a Server
// that can read Secrets without a token guarding them would leak every Secret
// key a monitor endpoint references.
func (c Config) Validate() error {
	if c.Secrets != nil && c.ScrapeAuthTokens == nil {
		return errors.New("-scrape-auth-secrets requires -scrape-auth-token-file: " +
			"/v1/scrape-auth serves monitor Secret keys and must not be reachable unauthenticated")
	}
	return nil
}

// ErrSecretKeyNotFound reports that the Secret exists but lacks the requested
// key. SecretReader implementations must wrap it (%w) for that case, so
// handleScrapeAuth answers 404 and not the retryable 502 it gives cluster
// failures.
var ErrSecretKeyNotFound = errors.New("key not in secret")

// SecretReader resolves one Secret key's value. ctx is the service's own, not a
// request's: it carries the read's timeout, so a deadline exceeded is the cluster's
// failure, and it is cancelled only at shutdown. Get must return when it ends.
type SecretReader interface {
	Get(ctx context.Context, namespace, name, key string) (string, error)
}

// Server serves container metadata and node scrape targets.
type Server struct {
	secretReads      *secretReads // nil when /v1/scrape-auth is off
	scrapeAuthTokens func() []string
	store            *store.Store
	services         *services.Index
	monitors         *servicemonitors.Index
	resolver         MetadataResolver
	ownerGeneration  func() uint64
	maxWait          time.Duration
	cacheTTL         time.Duration
	ready            <-chan struct{}
	now              func() time.Time
	logger           *slog.Logger

	// monMu guards the monitoredServices cache: the monitor→services match is
	// O(monitors × services) and the same for every node's request, so it is
	// rebuilt only when an index's change token (monGen/svcGen) advances. It must
	// not depend on cacheTTL, which may be 0. monBuilds counts rebuilds for tests.
	monMu     sync.Mutex
	monCache  map[string][]monitorEndpoint
	monGen    uint64
	svcGen    uint64
	monValid  bool
	monBuilds atomic.Int64

	// pmMu guards the PodMonitor snapshot, held on the monitor index's change
	// token like monCache. pmBuilds counts snapshots for tests.
	pmMu     sync.Mutex
	pmCache  []podMonitorRef
	pmGen    uint64
	pmValid  bool
	pmBuilds atomic.Int64

	// targetsMu guards the per-node ETag memo (see nodeTargetsNotModified).
	// targetBuilds counts full derivations, for tests.
	targetsMu    sync.Mutex
	targetsETags map[string]nodeTargetsETag
	targetBuilds atomic.Int64

	// svcSelectorEvals counts Service selector evaluations on the targets path, so
	// tests can pin that they do not grow as pods × services.
	svcSelectorEvals atomic.Int64

	// The keyed warning tables, all asked through allowKeyed. Each condition has
	// its own: a shared one would let the first condition to fire suppress
	// another for the same key.
	//
	// warnRefs keys must be refs the AuthSecretRefs allowlist has accepted, which
	// bounds them. A refused ref goes to warnAuthDenied.
	warnRefs          *logdedupe.Table
	warnShadowed      *logdedupe.Table
	warnCollide       *logdedupe.Table
	warnRelabelCapped *logdedupe.Table
	warnContribCapped *logdedupe.Table

	// Keyless throttles, one condition each: a key would grow with the fleet or
	// with hostile input. The zero value is ready.
	warnAuthOff        logdedupe.Throttle
	warnAuthNoMonitors logdedupe.Throttle
	warnAuthToken      logdedupe.Throttle
	warnAuthSegment    logdedupe.Throttle
	warnLookupTimeout  logdedupe.Throttle
	warnSelfForwarded  logdedupe.Throttle
	warnSelfPeer       logdedupe.Throttle
	warnEncode         logdedupe.Throttle
	// Keyed tables again, so New must create them.
	warnPodCapped   *logdedupe.Table
	warnUnresolved  *logdedupe.Table
	warnViewTrimmed *logdedupe.Table
	// warnAuthDenied is the allowlist miss. Its keys are path segments the caller
	// chose, unbounded in number, and a full table suppresses: in warnRefs a
	// caller holding the token could silence the RBAC and non-UTF-8 warnings.
	warnAuthDenied *logdedupe.Table

	// inFlight counts /v1 requests inside a handler. When http.Server.Shutdown
	// times out, the process exit cuts them without a response, and this count is
	// what the warning about that reports.
	inFlight atomic.Int64

	// draining is closed by Drain and releases the lookups parked in waitReady,
	// which the store's own drain cannot reach. readyParked counts them.
	drainOnce   sync.Once
	draining    chan struct{}
	readyParked atomic.Int64
}

// New creates a Server.
func New(cfg Config) *Server {
	s := &Server{
		scrapeAuthTokens:  cfg.ScrapeAuthTokens,
		store:             cfg.Store,
		services:          cfg.Services,
		monitors:          cfg.Monitors,
		resolver:          cfg.Resolver,
		ownerGeneration:   cfg.OwnerGeneration,
		maxWait:           cfg.MaxWait,
		cacheTTL:          cfg.CacheTTL,
		ready:             cfg.Ready,
		now:               time.Now,
		logger:            cfg.Log,
		warnRefs:          logdedupe.New(maxScrapeAuthWarnRefs, scrapeAuthWarnEvery),
		warnShadowed:      logdedupe.New(maxShadowedWarnPairs, shadowWarnEvery),
		warnCollide:       logdedupe.New(maxCollisionWarnKeys, collisionWarnEvery),
		warnRelabelCapped: logdedupe.New(maxRelabelCappedWarnKeys, relabelCappedWarnEvery),
		warnContribCapped: logdedupe.New(maxContribCappedWarnKeys, contribCappedWarnEvery),
		warnPodCapped:     logdedupe.New(maxCappedWarnKeys, cappedWarnEvery),
		warnUnresolved:    logdedupe.New(maxUnresolvedWarnKeys, unresolvedWarnEvery),
		warnViewTrimmed:   logdedupe.New(maxViewTrimmedWarnKeys, viewTrimmedWarnEvery),
		warnAuthDenied:    logdedupe.New(maxScrapeAuthDeniedRefs, scrapeAuthWarnEvery),
		draining:          make(chan struct{}),
	}
	if cfg.Secrets != nil {
		s.secretReads = newSecretReads(cfg.Secrets, s.noteAbandonedRead)
	}
	return s
}

// Drain releases every request parked waiting for metadata and refuses later
// ones, returning how many it released. It covers both parking spots: the store's
// per-ID waiter (Store.Drain) and the wait for the initial informer sync
// (waitReady), the only one in use if a SIGTERM arrives before the caches sync.
//
// It must run before http.Server.Shutdown, which waits for these handlers and at
// its deadline returns without answering them.
//
// Idempotent, count included: a second call returns 0, so the caller does not log
// the same release twice.
func (s *Server) Drain() int {
	released := 0
	s.drainOnce.Do(func() {
		// Read before the close: woken parks decrement on their way out. A request
		// parking at this instant may be missed, which only affects a log line.
		released = int(s.readyParked.Load())
		close(s.draining)
		if s.store != nil {
			released += s.store.Drain()
		}
	})
	return released
}

// StopSecretReads cancels the Secret reads still running, which outlive their
// requests, and refuses later ones. Call it after http.Server.Shutdown, so that
// requests in flight still get their credential.
func (s *Server) StopSecretReads() {
	if s.secretReads != nil {
		s.secretReads.stop()
	}
}

// log returns the configured logger, or the process default.
func (s *Server) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// allowKeyed asks one of this package's per-key warning tables whether key may
// log now, logging the table's one-time saturation notice on the call that
// filled it. table names the warning, noun what a suppressed key is, and limit
// is the table's cap; attrs follow on the notice. The caller logs the warning
// itself.
func (s *Server) allowKeyed(t *logdedupe.Table, key, table, noun string, limit int, attrs ...any) bool {
	allow, saturated := t.Allow(key)
	if saturated {
		s.log().Warn(table+" warning dedupe table is full; further distinct "+noun+" are suppressed",
			append([]any{"keys", limit}, attrs...)...)
	}
	return allow
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/containers/{id...}", s.counted("/v1/containers", s.handleContainer))
	mux.HandleFunc("GET /v1/pods/{namespace}/{name}", s.counted("/v1/pods", s.handlePod))
	mux.HandleFunc("GET /v1/pod-uids/{uid}", s.counted("/v1/pod-uids", s.handlePodByUID))
	mux.HandleFunc("GET /v1/pod-ips/{ip}", s.counted("/v1/pod-ips", s.handlePodByIP))
	mux.HandleFunc("GET /v1/self", s.counted("/v1/self", s.handleSelf))
	mux.HandleFunc("GET /v1/nodes/{node}/targets", s.counted("/v1/nodes/targets", s.handleNodeTargets))
	mux.HandleFunc("GET /v1/nodes/{node}/metadata", s.counted("/v1/nodes/metadata", s.handleNodeMetadata))
	mux.HandleFunc("GET /v1/explain/{namespace}/{name}", s.counted("/v1/explain", s.handleExplain))
	mux.HandleFunc("GET /v1/scrape-auth/{namespace}/{name}/{key}", s.counted("/v1/scrape-auth", s.handleScrapeAuth))
	mux.HandleFunc("GET /debug", s.handleDebugHome)
	mux.HandleFunc("GET /debug/{$}", s.handleDebugHome)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/debug", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// /readyz reports the initial sync only. An API server that goes away later
	// must not flip it to 503: that would remove the Service's endpoints and cut
	// every agent off a cache that still serves useful data.
	// kubescrape_apiserver_reachable reports that condition.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.isReady() {
			http.Error(w, errNotSynced.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// maxHeaderBytes bounds the wire size of a request head. net/http answers 431
// above it before any handler runs, so kubescrape_http_requests_total cannot show
// those refusals. The real admission is about 16 KB, with net/http's own slack.
//
// It does not bound the memory: parsing expands a head 20-30 times, partly into
// fields net/http deletes from r.Header but still retains. releaseParkedHead bounds
// that for parked requests.
const maxHeaderBytes = 8 << 10

// releaseParkedHead drops the sender-chosen parse products before a handler
// parks, so that the store's waiter cap, a count, bounds memory
// (store.WaiterCostBytes). wildcards names the route's path wildcards.
//
// Safe because net/http does not read these fields once a handler has started,
// and its one later write (body.Close merging trailers) accepts a nil r.Trailer.
func releaseParkedHead(r *http.Request, wildcards ...string) {
	// Kept whole: without it every agent's 304 silently becomes a full document.
	// maxHeaderBytes bounds it.
	if match := r.Header.Get("If-None-Match"); match != "" {
		r.Header = http.Header{"If-None-Match": []string{match}}
	} else {
		r.Header = nil
	}
	r.Trailer = nil

	// Cloned, not resliced: net/http reads the request line as one string, and even
	// a three-byte r.Method pins all of it. One copy survives on the connection
	// (net/http's lastMethod) and is within the budget.
	r.Method = strings.Clone(r.Method)
	r.Proto = strings.Clone(r.Proto)
	r.Host = clipParked(r.Host)
	r.RequestURI = clipParked(r.RequestURI)
	if r.URL != nil {
		// A fresh URL, not an edit in place: a shallow copy of this request
		// (http.Request.WithContext) may share r.URL.
		r.URL = &url.URL{
			Scheme:   strings.Clone(r.URL.Scheme),
			Opaque:   clipParked(r.URL.Opaque),
			Host:     clipParked(r.URL.Host),
			Path:     clipParked(r.URL.Path),
			RawPath:  "",
			RawQuery: clipParked(r.URL.RawQuery),
			Fragment: clipParked(r.URL.Fragment),
		}
	}
	// ServeMux keeps an unescaped copy of the path in an unexported field that only
	// SetPathValue reaches. The guard avoids an allocation when no pattern matched.
	for _, name := range wildcards {
		if r.PathValue(name) != "" {
			r.SetPathValue(name, "")
		}
	}
}

// parkedURIBytes bounds the URI text a parked request keeps for diagnostics; an
// agent's poll is about 90 bytes.
const parkedURIBytes = 256

// clipParked returns a copy of s, truncated to parkedURIBytes; see
// releaseParkedHead for why it must copy.
func clipParked(s string) string {
	return strings.Clone(s[:min(len(s), parkedURIBytes)])
}

// HTTPServer wraps s.Handler() in an http.Server with hardened timeouts, so a
// slow or hostile client cannot pin connections and goroutines indefinitely.
//
// ReadTimeout and WriteTimeout must exceed MaxWait: both clocks run while a
// container lookup blocks, and either expiring would abort a legitimate wait.
func (s *Server) HTTPServer(addr string) *http.Server {
	const slack = 30 * time.Second
	return &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       s.maxWait + slack,
		WriteTimeout:      s.maxWait + slack,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

// counted wraps a handler with the per-pattern request counter and the in-flight
// count.
func (s *Server) counted(pattern string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.inFlight.Add(1)
		defer s.inFlight.Add(-1)
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		h(rec, r)
		obs.HTTPRequests.WithLabelValues(pattern, strconv.Itoa(rec.code)).Inc()
	}
}

// InFlight reports how many /v1 requests are inside a handler right now, for the
// shutdown path.
func (s *Server) InFlight() int64 { return s.inFlight.Load() }

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// Enrich fills in owner-chain and namespace metadata on a pod document. It is
// package-level because cmd/kubescrape's selfResolver holds only a
// MetadataResolver.
func Enrich(r MetadataResolver, pod *kubemeta.Pod, refs []metav1.OwnerReference) {
	pod.Owners, pod.OwnersOmitted = r.Resolve(pod.Namespace, refs)
	pod.NamespaceMetadata = r.Namespace(pod.Namespace)
}

// enrich is Enrich with this server's resolver.
func (s *Server) enrich(pod *kubemeta.Pod, refs []metav1.OwnerReference) {
	Enrich(s.resolver, pod, refs)
}

// enrichCache memoises one request's related-object resolutions: a node's pods
// share a handful of owner chains and namespaces, and each resolution copies
// metadata maps.
//
// Per request, never longer: the resolvers read live informer caches, and a
// memo that outlived the request would hide label edits.
//
// The resolved values are shared by every pod with the same key and must be
// treated as immutable.
type enrichCache struct {
	// owners is keyed by the namespace and every owner reference. The controller
	// UID alone would be wrong: Resolve reads each ref's name and kind too.
	owners map[string]resolvedOwners
	// namespaces caches the pod's namespace metadata. nil is a real answer (not
	// in the informer cache), so test presence with the lookup's second result.
	namespaces map[string]*kubemeta.ObjectMeta
	// key is the owner key's scratch buffer, reused across pods.
	key []byte
}

// resolvedOwners is one memoised Resolve answer: the chain and how many entries
// owners.MaxOwners refused.
type resolvedOwners struct {
	owners  []kubemeta.Owner
	omitted int
}

// enrichCached is Enrich through a request-scoped memo. A step added to Enrich
// must be added here too.
func (s *Server) enrichCached(c *enrichCache, pod *kubemeta.Pod, refs []metav1.OwnerReference) {
	c.key = appendOwnerKey(c.key[:0], pod.Namespace, refs)
	if r, ok := c.owners[string(c.key)]; ok {
		pod.Owners, pod.OwnersOmitted = r.owners, r.omitted
	} else {
		var r resolvedOwners
		r.owners, r.omitted = s.resolver.Resolve(pod.Namespace, refs)
		if c.owners == nil {
			c.owners = make(map[string]resolvedOwners, 8)
		}
		c.owners[string(c.key)] = r
		pod.Owners, pod.OwnersOmitted = r.owners, r.omitted
	}
	if meta, ok := c.namespaces[pod.Namespace]; ok {
		pod.NamespaceMetadata = meta
	} else {
		pod.NamespaceMetadata = s.resolver.Namespace(pod.Namespace)
		if c.namespaces == nil {
			c.namespaces = make(map[string]*kubemeta.ObjectMeta, 2)
		}
		c.namespaces[pod.Namespace] = pod.NamespaceMetadata
	}
}

// appendOwnerKey renders (namespace, owner refs) into dst, NUL-separated: none of
// these fields can contain that byte.
func appendOwnerKey(dst []byte, namespace string, refs []metav1.OwnerReference) []byte {
	dst = append(dst, namespace...)
	for i := range refs {
		ref := &refs[i]
		dst = append(dst, 0x00)
		dst = append(dst, ref.APIVersion...)
		dst = append(dst, 0x00)
		dst = append(dst, ref.Kind...)
		dst = append(dst, 0x00)
		dst = append(dst, ref.Name...)
		dst = append(dst, 0x00)
		dst = append(dst, ref.UID...)
		if ref.Controller != nil && *ref.Controller {
			dst = append(dst, 0x01)
		} else {
			dst = append(dst, 0x02)
		}
	}
	return dst
}

func (s *Server) isReady() bool {
	select {
	case <-s.ready:
		return true
	default:
		return false
	}
}

// requireReady gates a handler on the initial informer sync; false means the
// retryable 503 was already written. retryAfter, when non-empty, rides as its
// Retry-After header.
//
// Every non-blocking route needs it: before the sync the indexes are empty, and
// answering from them would turn a startup race into a definitive 403 or 404.
// handleContainer uses waitReady instead.
func (s *Server) requireReady(w http.ResponseWriter, retryAfter string) bool {
	if s.isReady() {
		return true
	}
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	writeError(w, http.StatusServiceUnavailable, errNotSynced.Error())
	return false
}

// waitReady spends a container lookup's wait budget on the initial informer
// sync, returning nil once the caches are synced. Drain releases it with
// errDraining.
//
// A park here costs as much as a waiter in the store, on the same
// unauthenticated route, so it takes a slot from the same cap (Store.TryPark) and
// returns store.ErrTooManyWaiters when that is spent.
func (s *Server) waitReady(ctx context.Context) error {
	select {
	case <-s.ready:
		return nil
	default:
	}
	if ctx.Err() != nil {
		// A lookup that cannot block (agents poll with ?wait=0) must not park:
		// TryPark and Unpark take the store's exclusive lock, which the pod
		// informer needs to fill these caches, and would use up a slot meant for
		// blocking lookups or count as shed.
		return errNotSynced
	}
	// slog evaluates arguments eagerly, so the clock read below is behind the
	// level check.
	debug := s.log().Enabled(ctx, slog.LevelDebug)
	if s.store != nil {
		if !s.store.TryPark() {
			// Counted with the store's own refusals; this line tells a fleet
			// restarting against a filling cache from abuse.
			if debug {
				s.log().Debug("container lookup shed while waiting for the initial informer sync",
					"blockedLookups", s.store.BlockedLookups())
			}
			return store.ErrTooManyWaiters
		}
		defer s.store.Unpark()
	}
	s.readyParked.Add(1)
	defer s.readyParked.Add(-1)
	var parkedAt time.Time
	if debug {
		parkedAt = time.Now()
		defer func() {
			s.log().Debug("container lookup left the readiness park",
				"elapsed", time.Since(parkedAt).Round(time.Millisecond),
				"outcome", s.readyParkOutcome(), "blockedLookups", s.blockedLookups())
		}()
	}
	// The caches may have synced while the slot was being taken.
	select {
	case <-s.ready:
		return nil
	default:
	}
	select {
	case <-s.ready:
		return nil
	case <-s.draining:
		// Both may be closed; readiness must win, not select's random choice.
		if s.isReady() {
			return nil
		}
		return errDraining
	case <-ctx.Done():
		return errNotSynced
	}
}

// readyParkOutcome names why a readiness park ended.
func (s *Server) readyParkOutcome() string {
	if s.isReady() {
		return "synced"
	}
	select {
	case <-s.draining:
		return "draining"
	default:
	}
	return "expired"
}

// blockedLookups reports the store's blocked-lookup count, 0 with no store.
func (s *Server) blockedLookups() int {
	if s.store == nil {
		return 0
	}
	return s.store.BlockedLookups()
}

// The two refusals waitReady itself produces, both retryable 503s: this pod is
// still filling its caches, or it is going away and another replica can answer.
var (
	errNotSynced = errors.New("informer caches not synced")
	errDraining  = errors.New("server is shutting down")
)
