// SPDX-License-Identifier: MIT

package obs

import (
	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// Disk buffer and positions (agent).
var (
	// A record torn by a crash mid-append is not counted: it was never published or acked.
	BufferTruncated = Registry.CounterVec("kubescrape_buffer_truncated_bytes_total",
		"Bytes the disk buffer lost to damage discovered at open (truncated, dropped or foreign segments).", "signal")

	// Data loss is counted per batch and per record: a batch is 1 to 1024 records,
	// so a batch count alone cannot say how much was lost. With -buffer-dir the
	// tailer sees only the enqueue verdict, so the collector's permanent
	// rejections of logs show here and not on
	// kubescrape_log_permanent_dropped_total.
	BufferDroppedBatches = Registry.CounterVec("kubescrape_buffer_dropped_batches_total",
		"Buffered batches dropped after a permanent collector rejection (bad payload, auth, unimplemented).", "signal")
	BufferDroppedRecords = Registry.CounterVec("kubescrape_buffer_dropped_records_total",
		"Records lost with those batches: log records, metric data points or spans, by signal. A batch whose payload no longer DECODES is counted in kubescrape_buffer_dropped_batches_total only — its record count is not recoverable — so this is a lower bound whenever kubescrape_buffer_read_errors_total is also moving.", "signal")
	BufferRequeued = Registry.CounterVec("kubescrape_buffer_requeued_total",
		"Buffered batches moved to the back of the queue after repeated transient failures (keeps one stuck batch from blocking the signal).", "signal")
	BufferFull = Registry.CounterVec("kubescrape_buffer_full_total",
		"Batches the disk buffer refused: the undelivered backlog is at its cap, or one batch exceeds the whole cap. Back-pressure for logs (the tailer rewinds and re-reads). A lost batch for scrape and self-metrics payloads, though the next one carries their current values again. Log-metrics treats a full backlog as transient and re-offers the samples on its next export, losing only what its re-offer buffer cannot hold; a batch larger than the whole cap is permanent for it and dropped (both land on kubescrape_log_metrics_dropped_undelivered_total). Counted per refusal, not per batch: the tailer's in-flush retries can refuse one batch up to three times.", "signal")
	// BufferEnqueueErrors counts write-side refusals that are not capacity: a
	// latched fsync failure, a closed queue, or ENOSPC. Scrape and self-metrics
	// payloads are lost; log-metrics re-offers its samples.
	BufferEnqueueErrors = Registry.CounterVec("kubescrape_buffer_enqueue_errors_total",
		"Batches the disk buffer refused for a reason other than capacity (I/O error, closed queue, no space left on device).", "signal")
	BufferReadErrors = Registry.CounterVec("kubescrape_buffer_read_errors_total",
		"Disk-buffer read failures while draining. lost=true is reported corruption the queue advanced past (its Stats carry the magnitude); lost=false left the queue in place for a retry.", "signal", "lost")
	PositionsCorrupt = Registry.Counter("kubescrape_positions_corrupt_total",
		"Positions files that failed to parse at startup (whatever decoded is kept; the affected inputs re-read "+
			"their window). Recurring bumps across restarts point at a failing disk, not a one-off crash.")
	PositionsSaveErrors = Registry.Counter("kubescrape_positions_save_errors_total",
		"Failed writes of the positions file (committed offsets and the journald cursor are not being persisted). Any sustained rate means a bad path, a read-only mount or a full disk.")
)

// RegisterBufferStats exposes the disk buffer's per-signal backlog as gauges, the
// leading indicator for the counters above, which move only once data is already
// dropped or refused.
//
// stats is sampled once per export or scrape (metrics.PerPass), so the three
// families describe one instant.
func RegisterBufferStats(stats func() map[string]BufferStat) {
	stats = metrics.PerPass(Registry, stats)
	Registry.GaugeFuncVec("kubescrape_buffer_backlog_bytes",
		"Undelivered bytes currently queued in the disk buffer, per signal (what -buffer-max-bytes caps). signal=\"traces\" exists only on the trace tier with tail sampling on — the one trace payload this agent owns rather than forwards.",
		"signal", perSignal(stats, func(st BufferStat) float64 { return float64(st.Backlog) }))
	Registry.GaugeFuncVec("kubescrape_buffer_max_bytes",
		"Configured disk-buffer cap per signal (0 = uncapped); backlog/max is the utilisation to alert on.",
		"signal", perSignal(stats, func(st BufferStat) float64 { return float64(st.Cap) }))
	Registry.GaugeFuncVec("kubescrape_buffer_segments",
		"Disk-buffer segment files on disk per signal. Physical footprint can exceed the backlog by up to one segment (a delivered but unreclaimed prefix).",
		"signal", perSignal(stats, func(st BufferStat) float64 { return float64(st.Segments) }))
}

func perSignal(stats func() map[string]BufferStat, field func(BufferStat) float64) func() map[string]float64 {
	return func() map[string]float64 {
		out := map[string]float64{}
		for sig, st := range stats() {
			out[sig] = field(st)
		}
		return out
	}
}

// BufferStat is one signal's disk-buffer occupancy.
type BufferStat struct {
	Backlog  int64
	Cap      int64
	Segments int
}
