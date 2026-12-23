// SPDX-License-Identifier: MIT

package route

// Reoffer: whether a split payload's DEFAULT share may be held back while a route share
// fails.
//
// With -buffer-dir the default chain "succeeds" by SPOOLING, so during a route outage
// every retry of a producer that re-offers its batch would spool another copy of the
// default share, spending the buffer every producer shares.
//
// Withholding it is safe only for such a producer: a single-shot one (promscrape) never
// re-sends and would lose the default tenant's data. So it is opt-in per payload. For a
// marked payload the route shares go FIRST, and a TRANSIENT failure among them
// withholds the default share; a permanent rejection withholds nothing.
//
// The cost: a marked payload's default share is delayed while a route fails, and a
// producer that has not yet committed any position loses the held share if it restarts.
//
// Who marks (the records of a failed export must come back until delivered or
// permanently rejected):
//
// - agent/tailer: a failed flush rewinds its files and the next sweep re-sends the same
//   records.
// - agent/events: a failed export retains the batch, and the persisted position is a
//   lower bound on what was delivered.
// - agent/journald: flushRetry re-sends the SAME payload; the cursor commits only after
//   success.
// - agent/azurediag: deliver retries each signal in place, and offsets commit only
//   after both are acked.
//
// Who must NOT mark:
//
// - agent/promscrape, agent/cumagg, internal/metrics, agent/cgroupstats: a failed chunk
//   is dropped or re-rendered as NEW points.
// - agent/otlpingest: the SENDER retries, on a budget of its own; past it a withheld
//   default share is lost.
// - agent/tailbuffer: its drain retries a bounded number of times and then drops.

import "context"

type reofferKey struct{}

// Reoffer marks ctx as carrying a payload whose producer re-offers the records of a
// failed export until they are delivered or permanently rejected. See the top of this
// file for who may mark.
func Reoffer(ctx context.Context) context.Context {
	if Reoffered(ctx) {
		return ctx
	}
	return context.WithValue(ctx, reofferKey{}, true)
}

func Reoffered(ctx context.Context) bool {
	v, _ := ctx.Value(reofferKey{}).(bool)
	return v
}
