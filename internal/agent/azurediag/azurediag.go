// SPDX-License-Identifier: MIT

// Package azurediag consumes Azure diagnostic-settings output (resource logs and platform
// metrics) from Event Hubs over its Kafka surface and exports it as OTLP.
//
// It runs in the singleton Deployment, but needs no leader election: the consumer group
// gives each partition one owner.
//
// Delivery is at-least-once: offsets are committed only after every signal of a poll is
// acknowledged, or permanently rejected and counted. Only a partition without a usable
// commit is committed before that, at the exact offset it starts from.
package azurediag

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Start modes for a consumer group with no committed offsets.
const (
	// StartEnd begins at the first record since the process started (skip the
	// backlog).
	StartEnd = "end"
	// StartBeginning replays everything the hub retains.
	StartBeginning = "start"
)

func ValidateStartMode(mode string) error {
	switch mode {
	case "", StartEnd, StartBeginning:
		return nil
	}
	return fmt.Errorf("invalid azure start mode %q (want end or start)", mode)
}

type Config struct {
	// Kafka is resolved by ResolveSources in production and filled directly by tests.
	Kafka KafkaConfig

	// MetricPrefix prefixes converted Azure metric names (default "azure.").
	MetricPrefix string

	// Chain is the per-record log chain. Unlike in journald and events, the chain itself
	// scrubs: the record body is the raw envelope.
	Chain logchain.Config

	Attrs *attrs.Builder

	Exporter otlpexport.Exporter
	Logger   *slog.Logger
	// Ready is called once, when the reader has proved that it can work: a
	// record was received, the broker accepted a commit for every assigned
	// partition, or the group gave this member none. A later rebalance or
	// rebuilt consumer does not take it back.
	Ready func()
	// RetryBackoff is the initial delay before retrying a failed export or
	// poll, doubled to a 30s cap.
	RetryBackoff time.Duration
}

// source is the Kafka consumer; tests replace it.
type source interface {
	// poll blocks for the next fetch. proven reports that the consumer has
	// proved that it can work (Config.Ready); becoming so ends the wait
	// without a message.
	poll(ctx context.Context) (msgs [][]byte, proven bool, err error)
	commit(ctx context.Context) error
	close()
}

// Reader consumes diagnostics and exports them. All fields are owned by the
// single Run goroutine.
type Reader struct {
	cfg Config
	log *slog.Logger
	// open creates the source; tests replace it.
	open func() (source, error)
	// emptySettle is a field so tests can change it.
	emptySettle time.Duration
	decodeWarn  logdedupe.Throttle
	commitWarn  logdedupe.Throttle
	// One outage per signal, for the recovery line (exportSettled).
	logsExport, metricsExport logdedupe.Outage

	scratch [][]byte // GetPaths output, reused across records
}

func New(cfg Config) *Reader {
	if cfg.MetricPrefix == "" {
		cfg.MetricPrefix = "azure."
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	r := &Reader{cfg: cfg, log: cfg.Logger, emptySettle: defaultEmptySettle}
	started := time.Now()
	r.open = func() (source, error) { return newKafkaSource(&r.cfg, started, r.emptySettle) }
	return r
}

// Run consumes until ctx is done. The source is (re)opened with backoff on
// unrecoverable consumer errors; per-poll export failures retry in place
// without disturbing the group membership.
func (r *Reader) Run(ctx context.Context) {
	bo := backoff.New(r.cfg.RetryBackoff)
	for ctx.Err() == nil {
		src, err := r.open()
		if err != nil {
			r.log.Warn("opening the event hubs consumer", "error", err, "backoff", bo.Delay())
			bo.Sleep(ctx)
			continue
		}
		started := time.Now()
		err = r.consume(ctx, src)
		src.close()
		if ctx.Err() != nil {
			return
		}
		bo.ResetIfHealthy(started)
		// The rebuild follows a refused credential, so the cached one must not be used
		// again.
		r.cfg.Kafka.invalidateCredentials()
		r.log.Warn("event hubs consumer stopped; reopening", "error", err, "backoff", bo.Delay())
		bo.Sleep(ctx)
	}
}

// consume is the poll → convert → export → commit loop over one source.
func (r *Reader) consume(ctx context.Context, src source) error {
	for ctx.Err() == nil {
		msgs, proven, err := src.poll(ctx)
		if err != nil {
			return err
		}
		if proven && r.cfg.Ready != nil {
			r.cfg.Ready()
			r.cfg.Ready = nil
		}
		if len(msgs) == 0 {
			continue
		}
		recs := r.decode(msgs)
		// No final flush at shutdown: an interrupted poll is not committed, so it replays.
		if len(recs) > 0 && !r.deliver(ctx, recs) {
			return ctx.Err()
		}
		// Commit even an all-undecodable poll: poison data must not wedge
		// the partition.
		if err := r.commit(ctx, src); err != nil {
			obs.AzureCommitErrors.Inc()
			// A Warn, not an Error: a failed commit costs duplicates, not loss.
			if r.commitWarn.Allow(commitWarnEvery) {
				r.log.Warn("committing event hubs offsets failed; the records were delivered, so a redelivery produces duplicates and a restart re-consumes from the last committed offset",
					"error", err)
			}
		}
	}
	return ctx.Err()
}

// commit runs on a context of its own: the records are delivered, and at
// shutdown ctx is already cancelled.
func (r *Reader) commit(ctx context.Context, src source) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	return src.commit(cctx)
}

// decode splits every message into records. Undecodable ones are counted, logged and
// committed past, so that one malformed producer does not stall the hub. A syntax error
// mid-array keeps the records already decoded.
func (r *Reader) decode(msgs [][]byte) []record {
	var recs []record
	each := func(raw []byte) error {
		rec, scratch, err := decodeRecord(raw, r.scratch)
		r.scratch = scratch
		if err != nil {
			obs.AzureDecodeErrors.Inc()
			r.reportDecodeError("record", len(raw), err)
			return nil // skip the record, keep the rest of the envelope
		}
		if rec.metric {
			obs.AzureRecords.WithLabelValues("metrics").Inc()
		} else {
			obs.AzureRecords.WithLabelValues("logs").Inc()
		}
		recs = append(recs, rec)
		return nil
	}
	for _, msg := range msgs {
		if err := splitEnvelope(msg, each); err != nil {
			obs.AzureDecodeErrors.Inc()
			r.reportDecodeError("envelope", len(msg), err)
		}
	}
	return recs
}

// commitTimeout bounds one commit. A commit that times out is covered by the
// next poll's.
const commitTimeout = 5 * time.Second

const commitWarnEvery = time.Minute

const decodeWarnEvery = 5 * time.Minute

// reportDecodeError logs the size of undecodable data, never its bytes: a diagnostic record
// is customer data.
func (r *Reader) reportDecodeError(what string, size int, err error) {
	r.log.Debug("skipping undecodable event hubs data", "reason", what, "bytes", size, "error", err)
	if !r.decodeWarn.Allow(decodeWarnEvery) {
		return
	}
	r.log.Warn("event hubs data could not be decoded as azure diagnostics JSON; it is skipped and committed past, so it is not retried",
		"reason", what, "bytes", size, "error", err)
}

// deliver converts and exports both signals, retrying transient failures in place. It
// returns false only when ctx ended.
//
// The exports may be marked route.Reoffer because each signal is retried until it settles,
// and the offsets are committed only after both (route/reoffer.go).
func (r *Reader) deliver(ctx context.Context, recs []record) bool {
	ctx = route.Reoffer(ctx)
	ld := r.convertLogs(recs)
	md := r.convertMetrics(recs)
	logsDone := ld.LogRecordCount() == 0
	metricsDone := md.DataPointCount() == 0
	bo := backoff.New(r.cfg.RetryBackoff)
	for !logsDone || !metricsDone {
		if ctx.Err() != nil {
			return false
		}
		if !logsDone {
			logsDone = r.export(ctx, "logs", ld.LogRecordCount(), &r.logsExport, func() error { return r.cfg.Exporter.ExportLogs(ctx, ld) })
		}
		if !metricsDone {
			metricsDone = r.export(ctx, "metrics", md.DataPointCount(), &r.metricsExport, func() error { return r.cfg.Exporter.ExportMetrics(ctx, md) })
		}
		if !logsDone || !metricsDone {
			bo.Sleep(ctx)
		}
	}
	return true
}

// export sends one signal once and reports whether it is done: delivered, or permanently
// rejected and dropped, because a refused payload would wedge the partition. The Warn is
// not throttled: deliver's back-off spaces the attempts.
func (r *Reader) export(ctx context.Context, signal string, count int, outage *logdedupe.Outage, send func() error) bool {
	err := send()
	if err == nil {
		obs.AzureExported.WithLabelValues(signal).Add(float64(count))
		r.exportSettled(signal, outage)
		return true
	}
	if logchain.SettlePermanent(err, r.log, "azure payload", count,
		logchain.SettleCounters{Batches: obs.AzureDropped, Records: obs.AzureDroppedRecords.WithLabelValues(signal)},
		"signal", signal) {
		r.exportSettled(signal, outage)
		return true
	}
	if ctx.Err() == nil {
		now := time.Now()
		outage.Fail(now, 0)
		// Not kubescrape_log_export_failures_total: that counts the tailer's rewound files.
		obs.AzureExportFailures.WithLabelValues(signal).Inc()
		r.log.Warn("exporting azure diagnostics", "signal", signal, "error", err,
			"failures", outage.Failures(), "outage", outage.Lasted(now))
	}
	return false
}

func (r *Reader) exportSettled(signal string, outage *logdedupe.Outage) {
	if failures, lasted, ok := outage.Recover(time.Now()); ok {
		r.log.Info("azure diagnostics export recovered", "signal", signal,
			"failures", failures, "outage", lasted)
	}
}
