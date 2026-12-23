// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// gateMetadata is satisfied by the first successful node-metadata fetch.
const gateMetadata = "metadata-service"

// readiness tracks the startup gates /readyz reports on. A rolling update advances
// on it, so it must be 200 only once the agent can do its job, or a bad rollout
// marches across the fleet.
type readiness struct {
	mu    sync.Mutex
	gates map[string]bool
}

func newReadiness() *readiness { return &readiness{gates: map[string]bool{}} }

func (r *readiness) require(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.gates[name]; !ok {
		r.gates[name] = false
	}
}

// done marks a gate satisfied. Idempotent, and safe from any goroutine.
func (r *readiness) done(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gates[name] = true
}

// gate registers a gate and returns the func that satisfies it, so a
// require/done pair cannot name two different gates.
func (r *readiness) gate(name string) func() {
	r.require(name)
	return func() { r.done(name) }
}

func (r *readiness) pending() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for name, ok := range r.gates {
		if !ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// states is every registered gate and whether it is satisfied, for
// obs.RegisterReadiness.
func (r *readiness) states() map[string]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.gates)
}

// The grace covers normal startup on a cold cluster, where a warning would teach
// operators to ignore this one. Vars so a test can shorten them.
var (
	readinessGrace  = 30 * time.Second
	readinessReWarn = 2 * time.Minute
)

// watch reports readiness once, and warns about gates that will not clear. It
// returns when all are satisfied (they never go back) or on shutdown.
func (r *readiness) watch(ctx context.Context, log *slog.Logger) {
	ready, waited := cli.WatchGates(ctx, log, cli.GateWatch{
		Pending:      r.pending,
		Poll:         min(time.Second, readinessGrace),
		Grace:        readinessGrace,
		ReWarn:       readinessReWarn,
		NotReady:     "not ready: /readyz is 503, so a rolling update will not advance past this pod",
		ShuttingDown: "shutting down before becoming ready",
	})
	if ready {
		log.Info("ready", "elapsed", waited.Round(time.Second), "gates", strings.Join(r.names(), ","))
	}
}

// names is every registered gate, sorted.
func (r *readiness) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(maps.Keys(r.gates))
}
