// SPDX-License-Identifier: MIT

package main

// The API-server reachability watchdog: whether a NEW connection from this pod
// reaches the API server.
//
// No passive signal reports an unreachable server reliably. client-go retries a
// refused watch without returning, so it neither relists nor calls the watch-error
// handler; readiness latches at the initial sync; and the store gauges decay as
// tombstones are swept rather than freeze.

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/metadata"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/owners"
)

const (
	// apiserverWarnEvery restates a persisting outage at this cadence.
	apiserverWarnEvery = time.Minute

	// apiserverProbeTimeout bounds one probe, capped further by the interval: a
	// blackholed network hangs until the deadline.
	apiserverProbeTimeout = 10 * time.Second
)

// apiserverWatchdog probes the API server on an interval and publishes the
// verdict. Use newAPIServerWatchdog.
type apiserverWatchdog struct {
	probe    func(context.Context) error
	interval time.Duration
	timeout  time.Duration
	log      *slog.Logger

	// reachable starts true: a boot must not claim an outage before measuring.
	reachable atomic.Bool
	failures  atomic.Int64
	// outage narrates the current outage; its failure count is per outage, while
	// failures is the process total behind the metric. Only the probe goroutine
	// touches it.
	outage logdedupe.Outage
	now    func() time.Time
}

func newAPIServerWatchdog(probe func(context.Context) error, interval time.Duration, log *slog.Logger) *apiserverWatchdog {
	w := &apiserverWatchdog{
		probe:    probe,
		interval: interval,
		timeout:  min(apiserverProbeTimeout, interval),
		log:      log,
		now:      time.Now,
	}
	w.reachable.Store(true)
	return w
}

// startAPIServerWatchdog registers the two metrics and starts the probe loop, or
// does neither and returns nil when the interval is not positive: with the probe
// off, either value of kubescrape_apiserver_reachable would be an unchecked claim.
func startAPIServerWatchdog(ctx context.Context, probe func(context.Context) error, interval time.Duration, log *slog.Logger) *apiserverWatchdog {
	if interval <= 0 {
		return nil
	}
	w := newAPIServerWatchdog(probe, interval, log)
	obs.RegisterAPIServerProbe(w.reachable.Load, w.failures.Load)
	go w.run(ctx)
	return w
}

func (w *apiserverWatchdog) run(ctx context.Context) {
	t := time.NewTicker(w.interval)
	defer t.Stop()
	for {
		w.probeOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (w *apiserverWatchdog) probeOnce(ctx context.Context) {
	pctx, cancel := context.WithTimeout(ctx, w.timeout)
	err := w.probe(pctx)
	cancel()

	if err != nil && ctx.Err() != nil {
		// Our own shutdown cancelled the request; that is not an outage.
		return
	}
	if err != nil {
		w.failures.Add(1)
		w.reachable.Store(false)
		now := w.now()
		if _, loud := w.outage.Fail(now, apiserverWarnEvery); loud {
			// Say only what was measured: the informers may still be receiving
			// events over connections established before the outage.
			w.log.Warn("API server unreachable from this pod; the metadata cache may have stopped advancing, so responses may be stale",
				"error", err, "failures", w.outage.Failures(),
				"outage", w.outage.Lasted(now),
				"note", "/readyz stays 200 by design — an unready service loses its endpoints and would cut every agent off a cache that is still useful")
		}
		return
	}
	w.reachable.Store(true)
	if failed, lasted, ok := w.outage.Recover(w.now()); ok {
		w.log.Info("API server reachable again from this pod",
			"outage", lasted, "failures", failed)
	}
}

// apiserverProbe is a metadata-only LIST of one namespace, which takes the same
// path (TLS, authn, authz, etcd) as the informers' relists.
//
// Not /readyz: the shipped ClusterRole does not grant it, and a 403 would read as a
// permanent outage. Namespaces are already listed by the owner informers, so no
// new RBAC is needed. Leave ResourceVersion unset: "0" is served from the API
// server's watch cache and succeeds while etcd is down.
//
// It cannot observe the informers' own connections: a watch blackholed mid-flight
// still probes healthy (see informerFreshness).
func apiserverProbe(mc metadata.Interface) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := mc.Resource(owners.NamespaceGVR).List(ctx, metav1.ListOptions{Limit: 1})
		return err
	}
}
