// SPDX-License-Identifier: MIT

package logchain

// Only the PERMANENT arm is shared. Producers count transient failures
// differently (azurediag's metrics failures are already counted by the client),
// so each keeps its own transient arm.

import (
	"log/slog"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// SettleCounters is one producer's loss accounting. Each producer passes its own
// counters, so an operator can see which one lost data.
type SettleCounters struct {
	// Batches counts payloads dropped.
	Batches *metrics.RegCounter
	// Records counts the records in them.
	Records *metrics.RegCounter
}

// SettlePermanent counts, warns and returns true when err is a permanent
// rejection: the caller must then advance past the batch, since retrying it
// would wedge the pipeline. false means transient, and the caller owns both the
// retry and its counting.
//
// what names the payload in the warning; context is logged ahead of the shared
// fields.
func SettlePermanent(err error, log *slog.Logger, what string, records int, c SettleCounters, context ...any) bool {
	if !otlpexport.IsPermanent(err) {
		return false
	}
	c.Batches.Inc()
	c.Records.Add(float64(records))
	log.Warn(what+" permanently rejected, skipping past it",
		append(context, "records", records, "error", err)...)
	return true
}
