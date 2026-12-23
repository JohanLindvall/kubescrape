// SPDX-License-Identifier: MIT

package servicegraph

// Re-sharding: the tier's internal hop. The Service spreads pushes round-robin, so
// the shard that receives one forwards each span to the shard owning its trace.
//
// The hop must be synchronous and failable: the entry shard holds the only copy of
// a pushed span, so there is no queue and no shedding, and the application owns the
// retry (see Reshard). Nothing is trimmed from the payload either: the owner exports
// it to the collector.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
)

// TracesExporter forwards traces onward.
type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// ForwardedMarker is a boolean resource attribute stamped on every payload a
// Resharder sends to another shard: it has been enriched and sharded, and must be
// neither again.
//
// The primary loop defence is the port: application pushes are re-sharded once, and
// the internal receiver (-service-graph-listen) has no Resharder. The marker covers
// a reshard endpoint pointed at the tier's own ingest port by mistake, which would
// otherwise amplify without bound: the ingest path refuses a marked payload
// permanently and counts it in ReshardStats.LoopsBlocked.
//
// The owner strips it (StripForwarded) before anything else runs.
const ForwardedMarker = "kubescrape.service_graph.forwarded"

// DefaultShardPort is the port a shard target takes when the config names none. It
// must equal -service-graph-listen's default, and must not be an ingest port
// (4317/4318): that is the loop ForwardedMarker stops.
const DefaultShardPort = 4319

const defaultShardProtocol = "grpc"

// reshardWarnEvery throttles the failed-hop warning, which names the shard and the
// error; the failure itself is counted and reported to the sender.
const reshardWarnEvery = 30 * time.Second

// ReshardConfig is the `serviceGraphShards` section: which shards exist, which one
// this process is, and how to reach the others.
//
// Every shard must compute the same ring, or the halves of a request go to
// different owners and the edge silently never forms. Prefer the StatefulSet
// template: a wrong replica count is easier to see than a wrong list entry.
// Endpoints is for tiers the template cannot describe; it wins when set, and the
// endpoint string is then the shard's name.
type ReshardConfig struct {
	// Self is this shard's name in the ring: the pod's name for the template form,
	// or the matching entry of Endpoints. A name not in the ring still works, but
	// this pod then sends its own share to itself over the network.
	Self string `json:"self,omitempty"`

	// StatefulSet is the tier's StatefulSet name. Its pods, <statefulSet>-0 up to
	// <replicas-1>, are the shards.
	StatefulSet string `json:"statefulSet,omitempty"`
	// Replicas is the shard count and must match the StatefulSet's: a larger value
	// fails the pushes hashing to missing pods, a smaller one leaves shards idle.
	Replicas int `json:"replicas,omitempty"`
	// Service is the governing headless Service (default: StatefulSet).
	Service string `json:"service,omitempty"`
	// Namespace holds the shard tier (default: this pod's own namespace).
	Namespace string `json:"namespace,omitempty"`
	// Port is the shards' internal receiver port (default DefaultShardPort).
	Port int `json:"port,omitempty"`
	// Endpoints names the shards explicitly, bypassing the template. With
	// protocol: http these must carry their own http:// or https:// scheme.
	Endpoints []string `json:"endpoints,omitempty"`

	// TokensPerShard is the ring's virtual tokens per shard (0 =
	// DefaultTokensPerShard). It must be identical across shards: changing it
	// moves many traces to other owners, and splits them during the rollout.
	TokensPerShard int `json:"tokensPerShard,omitempty"`

	// BearerTokenFile authenticates the internal hop, whose receiver is reachable
	// from the whole cluster. Re-read once a minute.
	BearerTokenFile string `json:"bearerTokenFile,omitempty"`
	// Protocol is "grpc" (default) or "http".
	Protocol string `json:"protocol,omitempty"`
	// Insecure sends gRPC in plaintext. nil means plaintext unless caFile or
	// insecureSkipVerify asks for TLS. With protocol: http it decides the derived
	// endpoint's scheme (see httpTLS).
	Insecure *bool `json:"insecure,omitempty"`
	// InsecureSkipVerify disables certificate verification on the hop — and,
	// like CAFile, implies TLS.
	InsecureSkipVerify *bool `json:"insecureSkipVerify,omitempty"`
	// CAFile verifies the receiver's certificate.
	CAFile string `json:"caFile,omitempty"`
	// Headers are static headers on every internal send.
	Headers map[string]string `json:"headers,omitempty"`
}

// Enabled reports whether re-sharding is configured. A single-shard tier
// legitimately leaves it disabled.
func (c *ReshardConfig) Enabled() bool {
	if c == nil {
		return false
	}
	return len(c.Endpoints) > 0 || (c.StatefulSet != "" && c.Replicas > 0)
}

// Validate checks the section's shape only: no filesystem, DNS or namespace
// resolution.
func (c *ReshardConfig) Validate() error {
	if c == nil || !c.Enabled() {
		// A half-filled template reads as configured but shards nothing.
		if c != nil && c.StatefulSet != "" && c.Replicas <= 0 {
			return fmt.Errorf("serviceGraphShards.statefulSet is set but replicas is %d", c.Replicas)
		}
		if c != nil && c.Replicas > 0 && c.StatefulSet == "" && len(c.Endpoints) == 0 {
			return errors.New("serviceGraphShards.replicas is set but statefulSet is empty")
		}
		return nil
	}
	switch c.Protocol {
	case "", "grpc", "http":
	default:
		return fmt.Errorf("serviceGraphShards.protocol %q (want grpc or http)", c.Protocol)
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("serviceGraphShards.port %d out of range", c.Port)
	}
	if c.TokensPerShard < 0 {
		return errors.New("serviceGraphShards.tokensPerShard must not be negative")
	}
	for i, e := range c.Endpoints {
		if strings.TrimSpace(e) == "" {
			return fmt.Errorf("serviceGraphShards.endpoints[%d] is empty", i)
		}
	}
	return nil
}

// ValidateAgainst checks the section's shape and the per-shard exporter configs
// NewResharder will build over base, so that -check-config catches what would
// otherwise abort every pod of the tier at startup. Like Validate, it resolves
// nothing (see dryRunNamespace).
func (c *ReshardConfig) ValidateAgainst(base otlpexport.Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c == nil || !c.Enabled() {
		return nil
	}
	ns := c.Namespace
	if ns == "" {
		ns = dryRunNamespace
	}
	for _, t := range c.targets(ns) {
		if t.name == c.Self {
			// NewResharder builds no client for ourselves, so this must not refuse
			// one.
			continue
		}
		if err := c.clientConfig(t, base).Validate(); err != nil {
			return shardClientErr(t, err)
		}
	}
	return nil
}

// dryRunNamespace stands in for this pod's namespace, which -check-config must not
// resolve: it commonly runs outside the pod. It cannot change a verdict, and is not
// a legal label, so an error message cannot be mistaken for a real namespace.
const dryRunNamespace = "NAMESPACE"

// shardClientErr wraps a per-shard client failure.
func shardClientErr(t shardTarget, err error) error {
	return fmt.Errorf("service-graph shard %s (%s): %w", t.name, t.endpoint, err)
}

// shardTargets resolves the configured shard set. The name is what the ring hashes,
// so it must be stable across shards and restarts.
func (c *ReshardConfig) shardTargets() ([]shardTarget, error) {
	ns := c.Namespace
	// Explicit endpoints carry their own host, so they must not fail on this.
	if len(c.Endpoints) == 0 {
		if ns == "" {
			ns = selfmeta.Namespace()
		}
		if ns == "" {
			return nil, errors.New("serviceGraphShards.namespace is empty and this pod's own namespace could not be resolved ($POD_NAMESPACE or the ServiceAccount projection)")
		}
	}
	return c.targets(ns), nil
}

// targets renders the shard set with ns in the derived DNS names. It resolves
// nothing, so the dry run can use it.
func (c *ReshardConfig) targets(ns string) []shardTarget {
	if len(c.Endpoints) > 0 {
		out := make([]shardTarget, 0, len(c.Endpoints))
		for _, e := range c.Endpoints {
			e = strings.TrimSpace(e)
			out = append(out, shardTarget{name: e, endpoint: e})
		}
		return out
	}
	svc := c.Service
	if svc == "" {
		svc = c.StatefulSet
	}
	port := c.Port
	if port == 0 {
		port = DefaultShardPort
	}
	out := make([]shardTarget, 0, c.Replicas)
	for i := 0; i < c.Replicas; i++ {
		// The per-pod name, not the Service's, which would round-robin.
		name := fmt.Sprintf("%s-%d", c.StatefulSet, i)
		host := fmt.Sprintf("%s.%s.%s.svc:%d", name, svc, ns, port)
		if c.protocol() == "http" {
			scheme := "http://"
			if c.httpTLS() {
				scheme = "https://"
			}
			host = scheme + host
		}
		out = append(out, shardTarget{name: name, endpoint: host})
	}
	return out
}

func (c *ReshardConfig) protocol() string {
	if c.Protocol == "" {
		return defaultShardProtocol
	}
	return c.Protocol
}

// httpTLS decides the scheme of a template-derived http endpoint, because
// otlpexport ignores Config.Insecure for HTTP. An explicit `insecure` wins, so
// `insecure: true` beside a caFile is refused by otlpexport as a contradiction.
func (c *ReshardConfig) httpTLS() bool {
	if c.Insecure != nil {
		return !*c.Insecure
	}
	return c.CAFile != "" || (c.InsecureSkipVerify != nil && *c.InsecureSkipVerify)
}

type shardTarget struct {
	name     string // the ring key
	endpoint string
}

// clientConfig builds one shard's exporter config from the flag-built base. It must
// inherit only transport tuning (TransportOnly), never credentials: those are the
// collector's, and would leak its token to another destination.
func (c *ReshardConfig) clientConfig(t shardTarget, base otlpexport.Config) otlpexport.Config {
	// The same TLS intent as the http scheme.
	insecure := !c.httpTLS()
	skip := false
	if c.InsecureSkipVerify != nil {
		skip = *c.InsecureSkipVerify
	}
	cfg := base.TransportOnly()
	cfg.Endpoint = t.endpoint
	cfg.Protocol = c.protocol()
	cfg.Insecure = insecure
	cfg.InsecureSkipVerify = skip
	cfg.CAFile = c.CAFile
	cfg.Headers = c.Headers
	cfg.BearerTokenFile = c.BearerTokenFile
	// Must stay at one attempt: the application owns the retry. Retrying here
	// would hold the entry shard's in-flight slot, and a hop that half-succeeded
	// first would double-count the owner's cumulative counters.
	cfg.RetryAttempts = 1
	cfg.RetryBackoff = 0
	return cfg
}

// Resharder routes spans to the shard owning their trace. It holds no queue, and
// Reshard joins every goroutine it starts, so concurrent hops are bounded by the
// entry listener's in-flight limit times the number of other shards.
type Resharder struct {
	ring    *Ring
	self    string
	clients map[string]TracesExporter
	// failing records, per peer, that its last send failed transiently; Reshard
	// sends to such a shard first. The map is not written after construction, so
	// concurrent calls read it without a lock.
	failing map[string]*atomic.Bool
	closers []func() error
	log     *slog.Logger

	warnings *logdedupe.Table
	counters reshardCounters
}

// newWarnings holds a key per shard and failure class, plus the missing client.
func newWarnings(shards int) *logdedupe.Table {
	return logdedupe.New(2*shards+1, reshardWarnEvery)
}

// failingFlags builds Resharder.failing for a client set.
func failingFlags(clients map[string]TracesExporter) map[string]*atomic.Bool {
	m := make(map[string]*atomic.Bool, len(clients))
	for name := range clients {
		m[name] = new(atomic.Bool)
	}
	return m
}

type reshardCounters struct {
	spansForwarded atomic.Uint64
	spansLocal     atomic.Uint64
	spansUnkeyed   atomic.Uint64
	sendsFailed    atomic.Uint64
	loopsBlocked   atomic.Uint64
}

// disabledCounters serves the nil Resharder of a single-shard tier, whose counters
// must keep moving. Package-level is safe: the wiring builds at most one.
var disabledCounters reshardCounters

// tally is the block to bump, for a nil Resharder too.
func (r *Resharder) tally() *reshardCounters {
	if r == nil {
		return &disabledCounters
	}
	return &r.counters
}

// ReshardStats is a snapshot of the resharder's counters; otlpexport already counts
// the hops themselves.
type ReshardStats struct {
	// SpansForwarded is spans another shard accepted.
	SpansForwarded uint64
	// SpansLocal is spans this shard already owned, kept in-process.
	SpansLocal uint64
	// SpansUnkeyed is spans with no trace id; see ownerOf.
	SpansUnkeyed uint64
	// SendsFailed is failed internal sends: one per owning shard that refused its
	// share, per push.
	SendsFailed uint64
	// LoopsBlocked is spans refused off application pushes carrying
	// ForwardedMarker; always zero in a correct deployment.
	LoopsBlocked uint64
}

// NewResharder builds a Resharder from cfg over the flag-built base exporter
// config. It returns (nil, nil) when the section is disabled; a nil *Resharder
// keeps every span local.
func NewResharder(cfg ReshardConfig, base otlpexport.Config, log *slog.Logger) (*Resharder, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	targets, err := cfg.shardTargets()
	if err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	r := &Resharder{
		self:    cfg.Self,
		clients: make(map[string]TracesExporter, len(targets)),
		log:     log,
	}
	names := make([]string, 0, len(targets))
	seen := make(map[string]bool, len(targets))
	for _, t := range targets {
		if seen[t.name] {
			continue // a repeated endpoint is one shard, not two
		}
		seen[t.name] = true
		names = append(names, t.name)
		if t.name == cfg.Self {
			continue
		}
		// Named in its health lines, or they would send an operator to the
		// collector instead of this tier.
		c, err := otlpexport.New(cfg.clientConfig(t, base),
			otlpexport.WithReport(log, "a trace-tier shard", "shard", t.name))
		if err != nil {
			_ = r.Close()
			return nil, shardClientErr(t, err)
		}
		r.clients[t.name] = c
		r.closers = append(r.closers, c.Close)
	}
	r.ring = NewRing(names, cfg.TokensPerShard)
	r.failing = failingFlags(r.clients)
	r.warnings = newWarnings(len(r.clients))
	if cfg.Self == "" || !seen[cfg.Self] {
		// Not fatal: this pod then sends its own traces to itself, which is correct
		// but doubles the traffic.
		log.Warn("this shard's own name is not in the service-graph ring, so every span takes an extra network hop (including the ones this pod already owns); set serviceGraphShards.self (or $POD_NAME) to one of the ring's names",
			"self", cfg.Self, "ring", strings.Join(names, ","))
	}
	return r, nil
}

// NewResharderWithClients builds a Resharder over caller-supplied per-shard
// exporters, for tests. self joins the ring without a client entry.
func NewResharderWithClients(self string, clients map[string]TracesExporter, tokensPerShard int, log *slog.Logger) *Resharder {
	if log == nil {
		log = slog.Default()
	}
	names := make([]string, 0, len(clients)+1)
	for name := range clients {
		names = append(names, name)
	}
	if self != "" {
		names = append(names, self)
	}
	return &Resharder{
		ring:     NewRing(names, tokensPerShard),
		self:     self,
		clients:  clients,
		failing:  failingFlags(clients),
		log:      log,
		warnings: newWarnings(len(clients)),
	}
}

// Ring exposes the shard ring.
func (r *Resharder) Ring() *Ring { return r.ring }

// Stats snapshots the counters.
func (r *Resharder) Stats() ReshardStats {
	c := r.tally()
	return ReshardStats{
		SpansForwarded: c.spansForwarded.Load(),
		SpansLocal:     c.spansLocal.Load(),
		SpansUnkeyed:   c.spansUnkeyed.Load(),
		SendsFailed:    c.sendsFailed.Load(),
		LoopsBlocked:   c.loopsBlocked.Load(),
	}
}

// CountLoopBlocked records a refused application push that carried ForwardedMarker.
// The refusal (otlpingest.ServerConfig.RejectTraces) must sit above enrichment, so
// a refused payload costs no lookup and moves no ingest counter, and must be
// permanent, so it is not retried.
func (r *Resharder) CountLoopBlocked(spans int) {
	if spans <= 0 {
		return
	}
	r.tally().loopsBlocked.Add(uint64(spans))
}

// Close shuts every shard client down. There is nothing to drain: the hop is
// synchronous, and the receiving server's graceful stop waits for handlers.
func (r *Resharder) Close() error {
	if r == nil {
		return nil
	}
	var first error
	for _, c := range r.closers {
		if err := c(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Reshard sends every span in td to the shard owning its trace and returns the share
// this shard owns. It can return spans beside an error: the caller must export them
// regardless, and answer its sender with both results combined by
// otlpexport.JoinErrs.
//
// It takes ownership of td: the caller must use only the return value, because
// splitting moves the spans out and leaves zeroed ones behind.
//
// Remote shares are sent concurrently, so a push holds its in-flight slot for the
// slowest round trip rather than the sum.
//
// # Failure
//
// A permanent error (otlpexport.IsPermanent) means every failure was a shard
// rejecting its payload. Only those shares are lost; the sender must not retry,
// which would re-deliver what the others accepted.
//
// Any transient failure makes the whole push retryable, and no local spans are
// returned. The retry re-delivers, and re-counts, the shares healthy owners already
// accepted. To limit that, a shard whose last send failed transiently is sent its
// share first, and failing again refuses the push before anything else is sent. So
// only the push that discovers a failure re-counts, or several shards down at once.
//
// A dead shard's traces must not be handled here instead: that would pair halves on
// the wrong shard and feed the tail sampler fragments (see Ring).
//
// The local share comes last because the likeliest failure, an unreachable
// collector, fails every owner alike.
func (r *Resharder) Reshard(ctx context.Context, td ptrace.Traces) (ptrace.Traces, error) {
	// Before split, which leaves zeroed spans that would read as unkeyed.
	r.countUnkeyed(td)
	if r == nil || len(r.clients) == 0 {
		// Single-shard tier (or every shard is us): everything is already local.
		r.countLocal(td.SpanCount())
		return td, nil
	}
	local, remote := r.split(td)
	// Read each failure flag once: re-reading for the second group would re-send
	// to a suspect the first group just cleared.
	var suspectBuf, healthyBuf [16]string
	suspects, healthy := suspectBuf[:0], healthyBuf[:0]
	for name := range remote {
		if _, ok := r.clients[name]; !ok {
			// Unreachable: the ring is built from the client map's keys plus self.
			// Checked before any share is sent, so this refusal delivers nothing.
			r.warn("no client", "a service-graph ring owner has no client, so its share cannot be forwarded and the push is refused; this is a bug in the ring construction, not an unreachable shard",
				"shard", name, "ring", strings.Join(r.ring.Shards(), ","))
			return ptrace.NewTraces(), fmt.Errorf("service-graph shard %q has no client", name)
		}
		if r.failing[name].Load() {
			suspects = append(suspects, name)
		} else {
			healthy = append(healthy, name)
		}
	}
	errs := r.sendShares(ctx, remote, suspects)
	if !otlpexport.AnyTransient(errs) {
		errs = append(errs, r.sendShares(ctx, remote, healthy)...)
	}
	if otlpexport.AnyTransient(errs) {
		return ptrace.NewTraces(), otlpexport.JoinErrs(errs)
	}
	r.countLocal(local.SpanCount())
	return local, otlpexport.JoinErrs(errs)
}

// sendShares sends each named owner its share, concurrently when there is more
// than one, and returns each owner's result.
func (r *Resharder) sendShares(ctx context.Context, remote map[string]ptrace.Traces, names []string) []error {
	if len(names) == 0 {
		return nil
	}
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	last := len(names) - 1
	for i, name := range names[:last] {
		g := remote[name]
		wg.Go(func() { errs[i] = r.sendShare(ctx, name, g) })
	}
	// The last one on this goroutine: it would otherwise only wait.
	errs[last] = r.sendShare(ctx, names[last], remote[names[last]])
	wg.Wait()
	return errs
}

// sendShare sends one owner its share, counting and flagging the outcome.
func (r *Resharder) sendShare(ctx context.Context, name string, g ptrace.Traces) error {
	n := uint64(g.SpanCount())
	markForwarded(g)
	if err := r.clients[name].ExportTraces(ctx, g); err != nil {
		r.counters.sendsFailed.Add(1)
		permanent := otlpexport.IsPermanent(err)
		// A shard that rejected the payload answered, so it is not down.
		r.failing[name].Store(!permanent)
		msg := "re-sharding spans to a service-graph shard failed; the push is refused so the sender retries"
		if permanent {
			msg = "a service-graph shard permanently refused its share of a push; those spans are lost unless another failure makes the sender retry"
		}
		r.warn(otlpexport.Class(err)+" "+name, msg, "shard", name, "spans", n, "error", err)
		return fmt.Errorf("service-graph shard %s: %w", name, err)
	}
	r.failing[name].Store(false)
	r.counters.spansForwarded.Add(n)
	return nil
}

func (r *Resharder) countLocal(n int) {
	if n <= 0 {
		return
	}
	r.tally().spansLocal.Add(uint64(n))
}

// countUnkeyed counts the spans of td that carry no trace id. It must be the only
// place that does, and runs on the single-shard path too: a gated count would make
// zero ambiguous. It costs about 2 ns per span.
func (r *Resharder) countUnkeyed(td ptrace.Traces) {
	var unkeyed uint64
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				if spans.At(k).TraceID().IsEmpty() {
					unkeyed++
				}
			}
		}
	}
	if unkeyed > 0 {
		r.tally().spansUnkeyed.Add(unkeyed)
	}
}

// split partitions td by owning shard, moving spans out of td. When one shard owns
// everything it returns the caller's payload untouched.
func (r *Resharder) split(td ptrace.Traces) (local ptrace.Traces, remote map[string]ptrace.Traces) {
	if only, ok := r.singleOwner(td); ok {
		if only == r.self {
			return td, nil
		}
		return ptrace.NewTraces(), map[string]ptrace.Traces{only: td}
	}
	local = ptrace.NewTraces()
	remote = make(map[string]ptrace.Traces, 4)
	// res and cur are the ResourceSpans and ScopeSpans each owner is filling for
	// the resource and scope being walked, so the grouping and scope identity
	// survive the split.
	res := make(map[string]ptrace.ResourceSpans, 4)
	cur := make(map[string]ptrace.ScopeSpans, 4)

	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		clear(res)
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			ss := sss.At(j)
			clear(cur)
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				span := spans.At(k)
				owner := r.ownerOf(span)
				dst, ok := cur[owner]
				if !ok {
					nrs, ok := res[owner]
					if !ok {
						g := local
						if owner != r.self {
							if g, ok = remote[owner]; !ok {
								g = ptrace.NewTraces()
								remote[owner] = g
							}
						}
						nrs = g.ResourceSpans().AppendEmpty()
						rs.Resource().CopyTo(nrs.Resource())
						nrs.SetSchemaUrl(rs.SchemaUrl())
						res[owner] = nrs
					}
					dst = nrs.ScopeSpans().AppendEmpty()
					ss.Scope().CopyTo(dst.Scope())
					dst.SetSchemaUrl(ss.SchemaUrl())
					cur[owner] = dst
				}
				// Moved, not copied: td is ours, and a copy would allocate per
				// attribute on every span. The resource and scope are copied,
				// because they fan out to several owners.
				span.MoveTo(dst.Spans().AppendEmpty())
			}
		}
	}
	return local, remote
}

// singleOwner reports the one shard owning every span in td, if there is one,
// without allocating.
func (r *Resharder) singleOwner(td ptrace.Traces) (string, bool) {
	first := ""
	seen := false
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				o := r.ownerOf(spans.At(k))
				if !seen {
					first, seen = o, true
					continue
				}
				if o != first {
					return "", false
				}
			}
		}
	}
	if !seen {
		// An empty push is acked without a hop.
		return r.self, true
	}
	return first, true
}

// ownerOf is the shard owning span's trace, or this shard for an unkeyable span.
func (r *Resharder) ownerOf(span ptrace.Span) string {
	tid := span.TraceID()
	if tid.IsEmpty() {
		// It can never pair, and forwarding would pile every such span in the
		// cluster onto the one shard owning the zero id's token.
		return r.self
	}
	if o := r.ring.Owner(tid[:]); o != "" {
		return o
	}
	return r.self // empty ring
}

// warn logs at most once per reshardWarnEvery for each key, so that one shard's
// rejected payload does not hide another's outage.
func (r *Resharder) warn(key, msg string, args ...any) {
	if allow, _ := r.warnings.Allow(key); !allow {
		return
	}
	r.log.Warn(msg, args...)
}

// --- the loop marker ---

// markForwarded stamps ForwardedMarker on every resource of a payload about to
// cross to another shard.
func markForwarded(td ptrace.Traces) {
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rss.At(i).Resource().Attributes().PutBool(ForwardedMarker, true)
	}
}

// IsForwarded reports whether any resource in td carries ForwardedMarker, for the
// application-facing listener to refuse.
func IsForwarded(td ptrace.Traces) bool {
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		if _, ok := rss.At(i).Resource().Attributes().Get(ForwardedMarker); ok {
			return true
		}
	}
	return false
}

// StripForwarded removes ForwardedMarker from every resource, so that this tier's
// transport detail does not reach the collector on application telemetry.
func StripForwarded(td ptrace.Traces) {
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rss.At(i).Resource().Attributes().Remove(ForwardedMarker)
	}
}
