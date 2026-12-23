// SPDX-License-Identifier: MIT

// Package selfmeta resolves the pod a kubescrape process runs in and stamps that
// pod's resource attributes onto the metrics the process generates about itself.
//
// The agent asks the metadata service (GET /v1/self); the service reads its own
// store. The result is applied fill-if-absent, so an identity the process already
// set wins.
package selfmeta

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// reWarnInterval is how often a lookup that keeps failing is restated at Warn. The
// callers' counters carry the rate.
const reWarnInterval = 5 * time.Minute

// DefaultRefresh is how often the process's own pod is re-read, so that edited
// labels reach its metrics. An unchanged pod costs at most a conditional GET.
const DefaultRefresh = time.Minute

// lookupTimeout bounds one resolve attempt.
const lookupTimeout = 10 * time.Second

// firstRetry is the retry interval before anything has resolved, short because a
// process and the metadata it needs start together. It doubles up to the refresh
// interval, so a lookup that can never succeed settles there. A var for tests.
var firstRetry = 5 * time.Second

// PollConfig configures Poll.
type PollConfig[T any] struct {
	// Refresh is how often a resolved value is re-read; zero or less disables
	// the lookup entirely (the provider serves Initial forever).
	Refresh time.Duration
	// Initial is served until the first successful resolve. May be nil.
	Initial *T
	// OnFirst, when non-nil, runs once with the first resolved value.
	OnFirst func(*T)
	// What names what is being resolved, in the log lines: one process can run
	// several lookups with different remedies. Empty falls back to T's type name.
	What string
	Log  *slog.Logger
	// After, when non-nil, holds the first lookup until it is closed or the
	// context ends. It is for a source that is still filling when Poll starts,
	// where the first attempt would always miss and warn.
	After <-chan struct{}
	// stopped, when non-nil, is closed once the background resolver has exited.
	// Tests need it: a resolver that outlives its test races with the next one
	// over package state.
	stopped chan struct{}
}

// Poll resolves a value in the background, returning a provider that yields
// cfg.Initial (which may be nil) until the first success and the latest resolved
// value after that. cfg.OnFirst gets the first value as an argument, since the
// caller may not have assigned the provider yet.
//
// A failed refresh keeps the last good value. Nothing waits on Poll: a process's
// own telemetry must flow while the lookup fails, because it is how the failure is
// diagnosed.
func Poll[T any](ctx context.Context, resolve func(context.Context) (*T, error), cfg PollConfig[T]) func() *T {
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	what := cfg.What
	if what == "" {
		var zero T
		what = fmt.Sprintf("%T", zero)
	}
	var current atomic.Pointer[T]
	// Only the resolver goroutine touches outage, so it needs no lock.
	var outage logdedupe.Outage
	if cfg.Initial != nil {
		current.Store(cfg.Initial)
	}
	if cfg.Refresh <= 0 {
		if cfg.stopped != nil {
			close(cfg.stopped)
		}
		return current.Load
	}
	fetch := func() *T {
		fctx, cancel := context.WithTimeout(ctx, lookupTimeout)
		defer cancel()
		v, err := resolve(fctx)
		if err != nil || v == nil {
			now := time.Now()
			switch first, loud := outage.Fail(now, reWarnInterval); {
			case first:
				log.Warn("resolving "+what+" failed; retrying", "error", err)
			case loud:
				log.Warn("resolving "+what+" is still failing", "error", err,
					"failures", outage.Failures(), "outage", outage.Lasted(now))
			default:
				log.Debug("resolving "+what, "error", err)
			}
			return nil
		}
		if n, lasted, ok := outage.Recover(time.Now()); ok {
			log.Info("resolving "+what+" succeeded again", "failures", n, "outage", lasted)
		}
		current.Store(v)
		return v
	}
	// Read here and not in the resolver, which can outlive a test that overrides
	// firstRetry.
	first := firstRetry
	go func() {
		if cfg.stopped != nil {
			defer close(cfg.stopped)
		}
		if cfg.After != nil {
			select {
			case <-ctx.Done():
				return
			case <-cfg.After:
			}
		}
		var v *T
		for backoff := first; ; backoff = min(backoff*2, cfg.Refresh) {
			if v = fetch(); v != nil {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
		}
		if cfg.OnFirst != nil {
			cfg.OnFirst(v)
		}
		ticker := time.NewTicker(cfg.Refresh)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fetch()
			}
		}
	}()
	return current.Load
}

// StartPod is Poll for the pod a process runs in.
//
// It logs whether the answer is confirmed to be this process's pod (its name is the
// container's hostname). An unconfirmed one is still used, because a custom
// spec.hostname is legitimate and hostNetwork can never match.
func StartPod(ctx context.Context, resolve func(context.Context) (*kubemeta.Pod, error), refresh time.Duration, log *slog.Logger) func() *kubemeta.Pod {
	return StartPodAfter(ctx, resolve, refresh, nil, log)
}

// StartPodAfter is StartPod whose first lookup waits for after to close (see
// PollConfig.After).
func StartPodAfter(ctx context.Context, resolve func(context.Context) (*kubemeta.Pod, error), refresh time.Duration, after <-chan struct{}, log *slog.Logger) func() *kubemeta.Pod {
	if log == nil {
		log = slog.Default()
	}
	cfg := podPollConfig(refresh, log)
	cfg.After = after
	return Poll(ctx, resolve, cfg)
}

// podPollConfig is StartPod's Poll configuration, separate so that tests run the
// one it ships.
func podPollConfig(refresh time.Duration, log *slog.Logger) PollConfig[kubemeta.Pod] {
	return PollConfig[kubemeta.Pod]{
		Refresh: refresh,
		What:    "this pod's own metadata",
		Log:     log,
		OnFirst: podReport{host: hostname, log: log}.write,
	}
}

// podReport writes the one line that says whether the resolved pod is provably the
// one this process runs in. host is a field, not a package var, because resolvers
// outlive the test that would swap it.
type podReport struct {
	// host reports this container's hostname, "" when it cannot be read.
	host func() string
	log  *slog.Logger
}

func (r podReport) write(p *kubemeta.Pod) {
	h := r.host()
	switch {
	case verified(p, h):
		r.log.Info("resolved this pod's own metadata", "namespace", p.Namespace, "pod", p.Name, "confirmed", true)
	case unverifiableHostNetwork(p, h):
		// A mismatch is no evidence here: the pod came through the documented
		// $POD_NAMESPACE/$POD_NAME fallback.
		r.log.Info("resolved this pod's own metadata", "namespace", p.Namespace, "pod", p.Name,
			"confirmed", false, "unverifiable", "hostNetwork: the container hostname is the node name", "hostname", h)
	default:
		// Expected under a custom spec.hostname, but a proxy or NAT hop looks the
		// same and attributes this process to somebody else's pod.
		r.log.Warn("resolved a pod that is not provably this one; expected under a custom spec.hostname, otherwise check for a proxy or NAT hop to the metadata service",
			"namespace", p.Namespace, "pod", p.Name, "hostname", h)
	}
}

// verified reports whether pod is provably the one this process runs in: Kubernetes
// sets the hostname from the pod name unless spec.hostname overrides it.
func verified(pod *kubemeta.Pod, host string) bool {
	return host != "" && pod.Name == host
}

// unverifiableHostNetwork reports the one benign mismatch this process can prove: a
// hostNetwork container has the node's hostname, so its pod name never matches.
//
// Accepted residual: this proves "a hostNetwork pod on this node", not "our pod". A
// wrong $POD_NAME naming another hostNetwork pod of the same node is reported at
// Info, because nothing here can tell it from the right answer, and warning would
// hit every hostNetwork agent forever. The node is still right, and the
// confirmed=false line names the hostname.
func unverifiableHostNetwork(pod *kubemeta.Pod, host string) bool {
	return pod.HostNetwork && host != "" && host == pod.NodeName
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}

// Namespace resolves the pod's own namespace: $POD_NAMESPACE first, then the
// ServiceAccount projection. Empty means neither was available.
func Namespace() string {
	if ns := strings.TrimSpace(os.Getenv("POD_NAMESPACE")); ns != "" {
		return ns
	}
	b, err := os.ReadFile(namespaceProjection)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// namespaceProjection is the ServiceAccount namespace file. A var so tests can
// cover its absence when they run inside a pod.
var namespaceProjection = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// SetNamespaceProjectionForTest points Namespace at a different projection path and
// returns the previous one, for tests in other packages.
func SetNamespaceProjectionForTest(path string) string {
	prev := namespaceProjection
	namespaceProjection = path
	return prev
}

// Exporter is the metrics half of an export chain.
type Exporter interface {
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// Build fills res with the attributes derived from pod, which is nil until the
// lookup succeeds, if ever. It must still emit what it knows without one, such as
// static attributes.
type Build func(res pcommon.Resource, pod *kubemeta.Pod)

// exporter stamps the resolved pod's attributes onto every resource it forwards.
//
// They are added only where absent, so what the process set about itself wins: the
// agent's service.instance.id stays the node, and a `self` pipeline can add
// attributes but not override the identity. Stamping per export picks up a late
// lookup and changed labels. md is mutated, so the caller must render a fresh
// payload per export.
type exporter struct {
	next  Exporter
	pod   func() *kubemeta.Pod
	build Build
}

// Wrap returns next with the pod attributes stamped on, or next itself when the
// feature is off (a nil provider or build).
func Wrap(next Exporter, pod func() *kubemeta.Pod, build Build) Exporter {
	if pod == nil || build == nil {
		return next
	}
	return &exporter{next: next, pod: pod, build: build}
}

func (e *exporter) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	// Built even while the pod is unresolved: the static attributes are what an
	// alert on kubescrape_self_metadata_resolved == 0 selects by.
	built := pcommon.NewResource()
	e.build(built, e.pod())
	if built.Attributes().Len() == 0 {
		return e.next.ExportMetrics(ctx, md)
	}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		attrs.FillAbsent(built.Attributes(), rms.At(i).Resource().Attributes())
	}
	return e.next.ExportMetrics(ctx, md)
}
