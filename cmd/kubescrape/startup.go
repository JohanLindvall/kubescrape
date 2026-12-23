// SPDX-License-Identifier: MIT

package main

// Startup visibility: the effective-configuration dump, and which cache a stuck
// /readyz is waiting for.

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"k8s.io/client-go/tools/cache"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

const serviceName = "kubescrape"

// logStartupSummary dumps the effective configuration. A real start and
// -check-config both emit it, so they cannot describe different processes; the
// API server is a parameter because a dry run may be unable to resolve it.
// Never log a credential here, only the path it is read from.
func logStartupSummary(log *slog.Logger, apiServer string) {
	log.Info("effective configuration",
		"servicemonitors", *monitorsOn,
		"monitorNamespaces", strings.Join(parseNamespaceList(*monitorNamespaces), ","),
		"scrapeAuthSecrets", *scrapeAuthOn,
		"scrapeAuthTokenFile", *scrapeAuthTokenFile,
		"selfAttributes", *selfAttrs,
		"logLevel", *logLevel,
	)
	dest := []any{
		"apiServer", apiServer,
		"kubeconfig", *kubeconfig,
	}
	if *selfMetricsIntv > 0 {
		// The -otlp-header values stay out: they may be credentials.
		dest = append(dest, otlpFlags.SummaryAttrs()...)
	}
	log.Info("effective destinations", dest...)
	// A listener left empty is never bound and says nothing itself.
	log.Info("effective listeners",
		"listen", *listen,
		"metricsListen", *metricsListen,
		"pprofListen", *pprofListen,
	)
	// The hostname is also how the process finds its own pod, so a mismatch
	// explains an unresolved self-metadata gauge.
	host, _ := os.Hostname()
	log.Info("effective identity",
		"namespace", selfmeta.Namespace(),
		"serviceName", serviceName,
		"instance", host,
		"selfMetricsInterval", *selfMetricsIntv,
	)
	log.Info("effective limits",
		"waitTimeout", *maxWait,
		"maxBlockedLookups", *maxWaiters,
		"cacheTTL", *cacheTTL,
		"metadataCacheTTL", *metaCacheTTL,
		"resync", *resync,
		"apiserverProbeInterval", *apiserverProbeInterval,
	)
}

// syncGate is one informer cache readiness waits for, named so that a stuck
// rollout can say which resource is missing (often its RBAC rule).
type syncGate struct {
	name   string
	synced cache.InformerSynced
}

// The grace covers a cold cluster's initial LIST. Vars so a test can shorten them.
var (
	cacheSyncGrace  = 30 * time.Second
	cacheSyncReWarn = 2 * time.Minute
)

// waitForCaches closes ready once every gate has synced, reporting the pending
// ones while it waits. /readyz latches on ready, so a gate that never syncs is a
// 503 for the process lifetime.
func waitForCaches(ctx context.Context, gates []syncGate, st *store.Store, log *slog.Logger, ready chan<- struct{}) {
	synced, waited := cli.WatchGates(ctx, log, cli.GateWatch{
		Pending:      func() []string { return pendingGates(gates) },
		Poll:         min(100*time.Millisecond, cacheSyncGrace),
		Grace:        cacheSyncGrace,
		ReWarn:       cacheSyncReWarn,
		NotReady:     "not ready: informer caches have not synced, so /readyz is 503 and this replica has no Service endpoints",
		Note:         "a cache that never syncs is usually a missing RBAC rule for that resource; the reflector retries it forever",
		ShuttingDown: "shutting down before the informer caches synced",
	})
	if !synced {
		return
	}
	pods, containers := st.Stats()
	log.Info("informer caches synced", "pods", pods, "containers", containers,
		"elapsed", waited.Round(time.Millisecond))
	close(ready)
}

// gatesSynced returns a channel closed once every named gate has synced, and never
// closed if ctx ends first. It is for a consumer that needs one cache: waiting on
// all of them would let an unrelated informer stuck on RBAC block it forever.
// An unknown name is not waited for. waitForCaches does the reporting.
func gatesSynced(ctx context.Context, gates []syncGate, names ...string) <-chan struct{} {
	var want []syncGate
	for _, g := range gates {
		if slices.Contains(names, g.name) {
			want = append(want, g)
		}
	}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(min(100*time.Millisecond, cacheSyncGrace))
		defer t.Stop()
		for len(pendingGates(want)) > 0 {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
		close(done)
	}()
	return done
}

// pendingGates is the unsynced gates in registration order.
func pendingGates(gates []syncGate) []string {
	var out []string
	for _, g := range gates {
		if !g.synced() {
			out = append(out, g.name)
		}
	}
	return out
}

// gateStates adapts the gates to obs.RegisterReadiness, which makes a stuck cache
// visible for a replica that has no Service endpoints to curl.
func gateStates(gates []syncGate) func() map[string]bool {
	return func() map[string]bool {
		out := make(map[string]bool, len(gates))
		for _, g := range gates {
			out[g.name] = g.synced()
		}
		return out
	}
}

// parseNamespaceList is parseNamespaceSet's ordered twin, so the summary line is
// stable between restarts.
func parseNamespaceList(s string) []string {
	nss := cli.SplitList(s)
	if len(nss) == 0 {
		return []string{"(all)"}
	}
	return nss
}
