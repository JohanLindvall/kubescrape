// SPDX-License-Identifier: MIT

// Package journald reads the systemd journal through libsystemd (cgo, so the image must
// provide it) and exports the entries as OTLP log records.
//
// Delivery is at-least-once: the starting position is persisted as soon as the journal is
// open, and the cursor of the newest entry only after a successful export. A source failure
// re-reads from the last committed position; an export failure retries the batch in place
// (flushRetry).
package journald

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

type LogExporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
}

type Config struct {
	// Dir reads a specific journal directory; "" opens the default system
	// journal.
	Dir string
	// Units restricts to these systemd units (matched on _SYSTEMD_UNIT);
	// empty reads everything.
	Units []string
	// Positions persists the position across restarts; with nil every start begins at the
	// tail. Writes are rate-limited, so a hard kill replays up to positionPersistEvery of
	// entries (savePosition).
	Positions *positions.Store

	BatchSize     int           // flush after this many entries
	FlushInterval time.Duration // flush at least this often
	MaxEntryBytes int           // cap on one journal message
	// MaxBatchBytes flushes before the batch's summed message bodies exceed it (default 1
	// MiB). It bounds memory only; the exporter splits a payload over the collector's
	// receive limit (otlpexport.Config.MaxSendBytes).
	MaxBatchBytes int

	// Chain is the per-record log chain. Its Scrub is applied where the batch entry is
	// built (stream), not by the chain.
	Chain logchain.Config

	// Attrs builds the exported resource attributes (nil = defaults).
	Attrs *attrs.Builder
	// NodeInfo supplies the agent node's metadata for attribute templates.
	NodeInfo func() *attrs.NodeInfo

	Exporter LogExporter
	Logger   *slog.Logger

	// RestartBackoff is the initial delay before restarting a failed reader or retrying a
	// failed export, doubled up to 30s (default 1s).
	RestartBackoff time.Duration
}

// rawEntry is the fields of one journal entry that the converter consumes.
type rawEntry struct {
	message   string
	unit      string // _SYSTEMD_UNIT
	ident     string // SYSLOG_IDENTIFIER
	priority  string
	pid       string // _PID
	transport string // _TRANSPORT (journal/stdout/kernel/syslog/audit/driver)
	cursor    string
	realtime  time.Time
}

// source streams journal entries in order and supports cursor resume.
type source interface {
	// next returns the next entry, blocking until one is available or ctx is
	// done. ok is false with a nil error when the source ends cleanly.
	next(ctx context.Context) (rawEntry, bool, error)
	close() error
}

// position is where reading resumes: just after the entry cursor names or, when
// cursor is empty, at the first entry stamped since or later. The zero position
// is a first start.
type position struct {
	cursor string
	since  uint64 // realtime, microseconds
}

// openFunc opens a source at from and returns the position it starts at, which
// for the zero position is a new one the reader must keep. It is a field so
// tests can inject a fake journal.
type openFunc func(cfg Config, from position) (source, position, error)

// Reader reads the journal and exports its entries. Its fields are owned by the single Run
// goroutine.
type Reader struct {
	cfg Config
	log *slog.Logger
	// defectWarn throttles the read-side repair warnings, with one gate per defect class:
	// the classes co-occur, and a shared gate would let one hide another.
	defectWarn map[string]*logdedupe.Throttle
	// unitDebug bounds the per-unit Debug line. It needs a bound because a key can be a
	// syslog identifier, which the producer chooses.
	unitDebug *logdedupe.Table
	// unitCounts is debugBatch's scratch, reused across batches.
	unitCounts map[string]unitTally
	// exportOutage is the run of failed export attempts of the current batch.
	exportOutage logdedupe.Outage
	open         openFunc

	batch      []entry
	batchBytes int // summed body sizes of the buffered entries
	// pos is behind the last successfully exported entry or, before the first
	// export, where the first start began.
	pos         position
	batchCursor string // cursor of the newest buffered entry
	// saved is the position the positions file holds, as far as this reader knows. The
	// fields after it pace the writes (savePosition); tests replace them.
	saved                position
	lastPositionSave     time.Time
	positionPersistEvery time.Duration
	now                  func() time.Time
	positionOutage       logdedupe.Outage
	// pending is the batch's OTLP rendering, held across export retries and cleared with
	// the batch.
	pending logchain.Pending
}

type unitTally struct {
	name    string // the name the group's resource carries (entry.groupUnit)
	entries int
}

type entry struct {
	unit      string // _SYSTEMD_UNIT; see groupUnit for the resource's name
	body      string
	ts        time.Time
	severity  plog.SeverityNumber
	sevText   string
	pid       int64
	ident     string // SYSLOG_IDENTIFIER
	transport string // _TRANSPORT; distinguishes kernel/stdout/syslog streams
	// origLen is the message's byte length before truncation, or 0 if it was not truncated.
	origLen int
}

func New(cfg Config) *Reader {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1024
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}
	if cfg.MaxEntryBytes <= 0 {
		cfg.MaxEntryBytes = 1 << 20
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 1 << 20
	}
	if cfg.RestartBackoff <= 0 {
		cfg.RestartBackoff = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Reader{
		cfg: cfg, log: cfg.Logger, open: openJournal,
		positionPersistEvery: positionPersistEvery, now: time.Now,
		// A class without a gate is counted but not logged (reportDefect).
		defectWarn: map[string]*logdedupe.Throttle{
			defectInvalidUTF8:       {},
			defectInvalidIdentifier: {},
			defectNoTimestamp:       {},
		},
		unitDebug:  logdedupe.New(maxDebugUnits, unitDebugEvery),
		unitCounts: make(map[string]unitTally, 16),
	}
}

// Run reads until ctx is done, restarting the reader on any failure.
func (r *Reader) Run(ctx context.Context) {
	r.loadPosition()
	// Say where the reader starts: at the tail nothing already in the journal is exported,
	// which otherwise looks like a broken reader.
	r.log.Info("journal reader starting", "start", r.startLabel(), "dir", r.cfg.Dir,
		"units", len(r.cfg.Units), "interval", r.cfg.FlushInterval,
		"positionPersisted", r.cfg.Positions != nil)
	bo := backoff.New(r.cfg.RestartBackoff)
	for ctx.Err() == nil {
		// No batch reaches this point: stream retries a failed export in place.
		started := time.Now()
		err := r.stream(ctx)
		if ctx.Err() != nil {
			break
		}
		bo.ResetIfHealthy(started)
		obs.JournalRestarts.Inc()
		r.log.Warn("journal reader stopped; restarting", "error", err, "backoff", bo.Delay())
		bo.Sleep(ctx)
	}
	// The final flush runs on a detached context, bounded so that an unreachable collector
	// does not hold up the agent's remaining shutdown work. WithoutCancel keeps the values
	// on ctx (the otlpexport ownership marker). A batch that misses the deadline is read
	// again after the restart, except without a positions store, where the next start is at
	// the tail.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), logchain.ShutdownFlushBudget)
	defer cancel()
	if err := r.flush(fctx); err != nil {
		r.log.Warn("final journal flush failed", "error", err)
	}
	// Safe whatever the flush did: r.pos holds only the start or a settled batch's cursor.
	r.savePosition(true)
}

// positionPersistEvery is how often a changed position is written (savePosition).
const positionPersistEvery = 10 * time.Second

// The bounds of the per-unit Debug report (Reader.unitDebug). A node runs tens of units, so
// only syslog identifiers reach the cap. The window is short because the lines are watched
// during an incident, where a long silence reads as a unit that stopped.
const (
	maxDebugUnits  = 256
	unitDebugEvery = time.Minute
)

// stream reads one journal source until it ends, fails or ctx is done. An export failure
// does not end it (flushRetry).
func (r *Reader) stream(ctx context.Context) error {
	src, start, err := r.open(r.cfg, r.pos)
	if err != nil {
		return err
	}
	defer func() { _ = src.close() }()
	// Name the units, because libsystemd applies the matches: an entry of another unit
	// never reaches this process.
	if r.log.Enabled(ctx, slog.LevelDebug) {
		r.log.Debug("journal source opened", "start", r.startLabel(), "dir", r.cfg.Dir,
			"units", strings.Join(r.cfg.Units, ","))
	}
	// A first start's position is kept at once: entries written from here on
	// are owed, across a reopen and a restart, before anything was exported.
	r.pos = start
	r.savePosition(false)

	// This source reads again from the committed position, so nothing of the previous batch
	// may remain: its payload would be exported and then the new batch's cursor committed.
	r.resetBatch()

	// A goroutine reads the source, so that the flush ticker fires while no entries arrive.
	// It must exit before src.close: the journal handle is not safe for concurrent use.
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	entries := make(chan rawEntry)
	readErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(entries)
		for {
			e, ok, err := src.next(cctx)
			if err != nil {
				readErr <- err
				return
			}
			if !ok {
				return
			}
			select {
			case entries <- e:
			case <-cctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); <-done }()

	// flushNow resets the ticker, so that the interval is measured from the last flush: a
	// fixed-period tick comes just before the interval has passed, which doubles it.
	ticker := time.NewTicker(r.cfg.FlushInterval)
	defer ticker.Stop()
	flushNow := func() error {
		if err := r.flushRetry(ctx); err != nil {
			return err
		}
		ticker.Reset(r.cfg.FlushInterval)
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if len(r.batch) > 0 {
				if err := flushNow(); err != nil {
					return err
				}
			} else {
				// A quiet journal settles no batch, so a write that failed or
				// was held back by the rate limit is retried here.
				r.savePosition(false)
			}
		case e, ok := <-entries:
			if !ok {
				if err := flushNow(); err != nil {
					return err
				}
				select {
				case err := <-readErr:
					return fmt.Errorf("reading journal: %w", err)
				default:
					return errors.New("journal source ended")
				}
			}
			body, origLen := r.sanitize(e.message, e.unit)
			if r.cfg.Chain.Scrub != nil {
				// Scrub before anything copies from the body.
				body = r.cfg.Chain.Scrub.Scrub(body)
			}
			// Flush before the entry that would pass the byte cap. Entries are never split,
			// so one that is over the cap by itself is exported alone.
			if len(r.batch) > 0 && r.batchBytes+len(body) > r.cfg.MaxBatchBytes {
				if err := flushNow(); err != nil {
					return err
				}
			}
			r.ingest(e, body, origLen)
			if len(r.batch) >= r.cfg.BatchSize {
				if err := flushNow(); err != nil {
					return err
				}
			}
		}
	}
}

// ingest adds one journal entry to the batch; body is already sanitized and scrubbed.
func (r *Reader) ingest(re rawEntry, body string, origLen int) {
	e := entry{
		unit:      re.unit,
		ident:     r.repairIdent(re.ident, re.unit),
		transport: re.transport,
		body:      body,
		ts:        re.realtime,
		origLen:   origLen,
	}
	if e.ts.IsZero() {
		// Reported, because the exported time looks as authoritative as a real one, and a
		// backlog appears to have happened all at once.
		r.reportDefect(defectNoTimestamp, re.unit)
		e.ts = time.Now()
	}
	e.severity, e.sevText = severity(re.priority)
	if pid, err := strconv.ParseInt(re.pid, 10, 64); err == nil {
		e.pid = pid
	}
	if re.cursor != "" {
		r.batchCursor = re.cursor
	}
	r.batch = append(r.batch, e)
	r.batchBytes += len(body)
}

// flushRetry retries the same batch in place until it settles (delivered, all dropped or
// permanently rejected) or ctx is done. Reading the entries again instead would run the
// per-record chain again and count the configured log metrics twice.
//
// It never gives up, because that would lose the batch. The batch is bounded, and the
// journal buffers what follows.
func (r *Reader) flushRetry(ctx context.Context) error {
	bo := backoff.New(r.cfg.RestartBackoff)
	for {
		// Checked first, because the back-off returns early on a shutdown: another attempt
		// could only fail and be counted as an export failure. The batch is left for Run's
		// final flush.
		if err := ctx.Err(); err != nil {
			return err
		}
		err := r.flush(ctx)
		if err == nil {
			if failures, lasted, ok := r.exportOutage.Recover(time.Now()); ok {
				r.log.Info("journal export recovered", "failures", failures, "outage", lasted)
			}
			return nil
		}
		now := time.Now()
		r.exportOutage.Fail(now, 0) // every attempt is loud: the backoff spaces them
		if ctx.Err() != nil {
			// Cancelled during the attempt; skip the back-off.
			return err
		}
		// Not throttled: the back-off spaces the attempts.
		r.log.Warn("journal export failed; retrying the same batch (re-reading it would re-observe its log metrics)",
			"entries", len(r.batch), "error", err, "backoff", bo.Delay(),
			"failures", r.exportOutage.Failures(),
			"outage", r.exportOutage.Lasted(now))
		bo.Sleep(ctx)
	}
}

// flush exports the batch once. On success, or when the collector permanently rejects the
// batch, its newest cursor is committed: retrying a poison batch forever would wedge the
// reader. A transient failure leaves the batch and its payload intact.
func (r *Reader) flush(ctx context.Context) error {
	if len(r.batch) == 0 {
		return nil
	}
	// Rendered once per batch, not per attempt: converting again would count the log
	// metrics again.
	ld := r.pending.Render(r.convert)
	if ld.LogRecordCount() == 0 {
		// The rules dropped every entry. An empty payload would still cost an RPC or an
		// fsync'd disk-buffer frame.
		r.settleBatch(ctx, 0)
		return nil
	}
	// Reoffer, because flushRetry sends this same payload until it settles
	// (route/reoffer.go).
	if err := r.cfg.Exporter.ExportLogs(route.Reoffer(ctx), ld); err != nil {
		if logchain.SettlePermanent(err, r.log, "journal batch", ld.LogRecordCount(),
			logchain.SettleCounters{Batches: obs.JournalDropped, Records: obs.JournalDroppedRecords},
			"entries", len(r.batch)) {
			r.settleBatch(ctx, 0)
			return nil
		}
		// Not kubescrape_log_export_failures_total: that counts the tailer's rewound files.
		obs.JournalExportFailures.Inc()
		return fmt.Errorf("exporting journal batch: %w", err)
	}
	// Delivered records: the rules may have dropped some entries.
	obs.JournalEntries.Add(float64(ld.LogRecordCount()))
	r.settleBatch(ctx, ld.LogRecordCount())
	return nil
}

// settleBatch counts the batch's truncations, clears it and commits its newest cursor.
func (r *Reader) settleBatch(ctx context.Context, delivered int) {
	// Counted here because every batch settles exactly once, and over every entry, because
	// truncation happens before the rules drop any.
	truncated := 0
	for i := range r.batch {
		if r.batch[i].origLen > 0 {
			truncated++
		}
	}
	if truncated > 0 {
		obs.JournalTruncated.Add(float64(truncated))
	}
	// Reported here, so that a retried export does not report its batch again.
	r.debugBatch(ctx, delivered, truncated)
	cursor := r.batchCursor
	r.resetBatch()
	if cursor != "" {
		// Committed in memory at once, and durably at savePosition's cadence.
		r.pos = position{cursor: cursor}
		persisted := r.savePosition(false)
		// The cursor is opaque and unbounded, so its length stands in for it.
		r.log.Debug("journal cursor committed", "cursorLen", len(cursor),
			"persisted", persisted)
	}
}

// resetBatch empties the batch and everything that describes it. A payload that outlived
// its batch would be exported in place of the next one.
func (r *Reader) resetBatch() {
	clear(r.batch)
	r.batch = r.batch[:0]
	r.batchBytes = 0
	r.batchCursor = ""
	r.pending.Discard()
}

// startLabel names where the source opens: at the kept cursor, at the time a
// first start found no match, or — with neither — at the journal TAIL,
// so nothing already in the journal is exported (see Run).
func (r *Reader) startLabel() string {
	switch {
	case r.pos.cursor != "":
		return "cursor"
	case r.pos.since != 0:
		return "time"
	}
	return "tail"
}

// debugBatch reports one settled batch and the units in it, at Debug.
func (r *Reader) debugBatch(ctx context.Context, delivered, truncated int) {
	if !r.log.Enabled(ctx, slog.LevelDebug) {
		return
	}
	clear(r.unitCounts)
	for i := range r.batch {
		// Keyed as convert groups, so that one line here is one resource there.
		name, key := r.batch[i].groupUnit()
		t := r.unitCounts[key]
		t.name, t.entries = name, t.entries+1
		r.unitCounts[key] = t
	}
	r.log.Debug("journal batch settled", "entries", len(r.batch), "records", delivered,
		"units", len(r.unitCounts), "bytes", r.batchBytes, "truncated", truncated)
	for key, t := range r.unitCounts {
		allow, saturated := r.unitDebug.Allow(key)
		if saturated {
			// Reached only through syslog identifiers that a producer keeps minting.
			r.log.Debug("journal per-unit reporting is truncated; further units are not named",
				"count", maxDebugUnits)
		}
		if allow {
			r.log.Debug("journal unit active", "unit", t.name, "entries", t.entries)
		}
	}
}

func (r *Reader) loadPosition() {
	if r.cfg.Positions != nil {
		r.pos = position{cursor: r.cfg.Positions.JournalCursor(), since: r.cfg.Positions.JournalStart()}
	}
	r.saved = r.pos
}

// savePosition persists the position and reports whether the store now holds it.
//
// It is rate-limited unless forced, because a write rewrites and fsyncs the whole shared
// positions file under the mutex that the tailer's saves take. That costs replay, never
// loss: the stored position stays a lower bound on what was delivered. The exception is a
// store without a position, where the next start would skip to the tail: the first write is
// not limited until it lands.
func (r *Reader) savePosition(force bool) bool {
	if r.cfg.Positions == nil {
		return false
	}
	switch r.pos {
	case position{}:
		return false
	case r.saved:
		return true
	}
	now := r.now()
	if !force && r.saved != (position{}) && now.Sub(r.lastPositionSave) < r.positionPersistEvery {
		return false
	}
	r.lastPositionSave = now
	var err error
	if r.pos.cursor != "" {
		err = r.cfg.Positions.SetJournalCursor(r.pos.cursor)
	} else {
		err = r.cfg.Positions.SetJournalStart(r.pos.since)
	}
	if err != nil {
		if _, loud := r.positionOutage.Fail(now, positionWarnEvery); loud {
			r.log.Warn("writing journal position to positions file", "error", err)
		}
		return false
	}
	if failures, lasted, ok := r.positionOutage.Recover(now); ok {
		r.log.Info("journal position write recovered", "failures", failures, "outage", lasted)
	}
	r.saved = r.pos
	return true
}

const positionWarnEvery = time.Minute
