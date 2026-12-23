// SPDX-License-Identifier: MIT

// Package tailer tails log files selected by configurable sources and exports
// the entries as OTLP logs. Containerd sources take their resource attributes
// from the kubescrape metadata service; plain sources from static config.
//
// One sweep goroutine reads every file (bounded bytes per file per sweep),
// feeds the github.com/JohanLindvall/multiline pipeline (CRI fragment
// rejoining, then multi-line joining) and exports inline. Offsets commit only
// after a successful export, never past lines still buffered in the pipeline;
// a failed export rewinds the files to the committed offsets. That gives
// at-least-once delivery with no unbounded in-memory queue.
//
// A file's identity is its inode plus a fingerprint of its head, so a
// checkpoint never resumes into a different file that reuses the inode. A
// rotated or removed file is drained through its open fd before it is let go;
// in-place truncation restarts at offset zero.
package tailer

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/positions"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// maxReadWarnPaths bounds the paths the read-failure warning is keyed by. Past
// it logdedupe suppresses new paths, so sweep logs the saturation itself.
const maxReadWarnPaths = 256

// Throttle windows for warnings about conditions that persist until their cause
// is fixed. The line carries the context; the counter beside it is the rate.
const (
	metaWarnEvery       = time.Minute
	exportWarnEvery     = time.Minute
	unresolvedWarnEvery = 5 * time.Minute
	// unresolvedWarnAfter is how long a file may sit unresolved before it is
	// worth a warning: every file is unresolved for its first sweep, so warning
	// on the state itself would fire on every pod start.
	unresolvedWarnAfter = 2 * time.Minute
)

// LogExporter sends one OTLP logs payload.
type LogExporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
}

// MetadataSource resolves container metadata.
type MetadataSource interface {
	Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error)
}

// Config configures the tailer.
type Config struct {
	// Dir is the containerd log directory the default source tails when
	// Sources is empty (/var/log/containers).
	Dir string
	// Sources selects which files to tail and how.
	Sources []Source
	// Positions persists committed offsets; nil disables persistence.
	Positions *positions.Store
	// Watch triggers reads and discovery from fsnotify events; polling remains
	// as a fallback for missed events.
	Watch bool
	// FingerprintBytes is the length of the file-head hash used, with the
	// inode, as the file identity. 0 means 1024; negative relies on the inode
	// alone.
	FingerprintBytes int
	PollInterval     time.Duration
	FlushInterval    time.Duration
	BatchSize        int // flush after this many entries
	MaxEntryBytes    int // cap on one assembled log entry
	MaxBytesPerSweep int // per file; keeps one chatty container from starving others
	// Multiline joins application-level multi-line entries (stack traces);
	// CRI partial-line rejoining is always on.
	Multiline bool
	// Chain is the per-record log chain every producer runs (see
	// logchain.Config). A dropped record advances offsets like an exported one.
	// A pod's own kubescrape.io/logs rules run before Chain's rules.
	Chain logchain.Config
	// FileAttributes stamps log.file.name (the basename) and log.file.position
	// (the record's START byte offset) on every record.
	FileAttributes bool
	// MultilineTimeout flushes fragment runs and multi-line groups that have
	// not completed within this duration.
	MultilineTimeout time.Duration
	// ExcludeNamespaces lists namespaces whose container logs are not tailed,
	// such as the collector's own, which would form a feedback loop.
	ExcludeNamespaces []string
	// RateLimit caps each file at this many lines per second (0 disables). By
	// default an exhausted file is PAUSED with its backlog left on disk; a
	// rotation drain bypasses the limiter. RateDrop discards the excess instead.
	RateLimit float64
	// RateBurst is the token bucket size (default 2x RateLimit, floored at 1).
	RateBurst float64
	// RateDrop discards lines over the limit instead of pausing the file.
	RateDrop bool

	// IdleClose closes the fd of a fully-caught-up file after this much
	// inactivity (0 = off, the default). It bounds fds by active files but
	// FORFEITS THE ZERO-LOSS GUARANTEE: the fd is the only handle to a rotated
	// or unlinked inode, so lines written between the close and the removal are
	// unrecoverable.
	IdleClose time.Duration

	// UnknownFiles decides where a file present at startup WITHOUT a
	// checkpoint starts: "end" (skip as history), "start" (read whole), or
	// "auto" (default: "start" when the store already has entries, since the
	// file appeared while the agent was down, else "end"). With "auto" and
	// "start", adding a source to a running deployment ingests its files'
	// existing content.
	UnknownFiles string
	// Transform applies the log transform to a just-built batch IN PLACE, once,
	// before the retry loop (nil = none). Exporter must then be the chain BELOW
	// the transform layer (transform.Wrapper.Inner()), or every retry re-runs
	// the script. A batch transformed to nothing commits without a send; a
	// script error behaves like a failed export. dropped is counted only when
	// the batch commits or is permanently rejected, never on a rewind, whose
	// re-read drops the same records again.
	Transform func(ld plog.Logs) (dropped int, err error)
	// ParseLine is the transforms file's parse: hook, consulted per line only
	// for sources flagged parseScript. ok=false leaves the line untouched.
	ParseLine func(line string) (ParsedLine, bool)
	// Attrs builds the exported resource attributes (nil = defaults).
	Attrs *attrs.Builder
	// NodeInfo supplies the agent node's metadata for attribute templates
	// (nil = omitted).
	NodeInfo     func() *attrs.NodeInfo
	MetadataWait time.Duration
	Metadata     MetadataSource
	Exporter     LogExporter
	Logger       *slog.Logger
}

// Tailer tails the files matched by its configured sources. Every method except
// Status runs on the single Run goroutine; Status reads an atomically published
// snapshot and is safe from any goroutine.
type Tailer struct {
	cfg      Config
	log      *slog.Logger
	sources  []*compiledSource
	scanDirs map[string]struct{} // fixed base dirs of all include globs, watched for new files
	files    map[string]*file    // by path
	// readWarn throttles the "reading log file" warning by path: an unreadable
	// file fails on every sweep.
	readWarn *logdedupe.Table
	// metaWarn throttles the failed-lookup warning. Keyless: the condition is
	// the metadata service, not the file. The rate is
	// kubescrape_metadata_requests_total.
	metaWarn logdedupe.Throttle
	// budgetWarn throttles the resolve-budget warning. Not shared with metaWarn:
	// the two conditions co-occur, and whichever fired first would suppress the
	// other.
	budgetWarn logdedupe.Throttle
	// unresolvedWarn throttles publishStatus's "files waiting for metadata"
	// warning.
	unresolvedWarn logdedupe.Throttle
	// exportOutage narrates a run of failed flushes: first Error, throttled
	// restatement, one recovery Info.
	exportOutage logdedupe.Outage
	// skipped is the previous discovery pass's declined files (path -> reason),
	// diffed by reportSkips so each is reported once.
	skipped map[string]string
	// positionsOutage narrates a run of failed positions-file writes. A run
	// rather than a bare throttle, so a second outage opening soon after the
	// first still announces itself.
	positionsOutage logdedupe.Outage
	// statErrWarn throttles the Warn for unstattable log files. Keyless: a
	// wrongly-mounted directory fails every file in it for the same reason.
	statErrWarn logdedupe.Throttle
	// unmappedWarn throttles traceEmitFunc's discarded-entry Warn. Keyless: a
	// broken multiline Lines contract is a property of the build, not of a file.
	unmappedWarn logdedupe.Throttle
	batch        []entry
	// flushed is the batch the current flush is exporting, swapped out of batch
	// so batch is empty as soon as the export starts, which every caller's read
	// loop requires. It is walked again after the outcome (file.observed). The
	// two slices ping-pong to avoid allocation; flushed is cleared after every
	// flush so it pins no bodies.
	flushed       []entry
	readBuf       []byte // reusable read scratch (single sweep goroutine)
	warnedListing bool   // a glob-failure warning was already emitted
	// lastListingOK reports whether the most recent scan listed every source.
	// Checkpoint pruning is gated on it: a failed glob must not destroy the
	// offsets of files it could not see.
	lastListingOK bool
	// checkpoints holds the STORED positions not yet matched to a discovered
	// file. Every scan consults it, not just the first: files found only after a
	// failed startup glob must still resume at their stored offsets. Applying an
	// entry consumes it, and a successful listing that did not see the path
	// drops it; a stale entry applied to a recreated path would skip its first
	// bytes as if they had shipped.
	checkpoints map[string]checkpoint

	// hadStoredCheckpoints records whether the store held any entry at startup
	// (-logs-unknown-files=auto). Captured once, because checkpoints is consumed
	// as files are discovered.
	hadStoredCheckpoints bool

	// hopsUnsaved: a rotation hop this sweep recorded a segment that no save has
	// persisted. The sweep saves once at its end (see noteHop).
	hopsUnsaved bool

	// goneDrains lists the vanished files drained this sweep, settled together
	// after ONE flush. Cleared after each sweep, so it pins no file.
	goneDrains []goneDrain

	// discoveryUnsaved: discovery claimed a file whose entry no save has
	// persisted yet; housekeeping saves it once discoverySaveWindow has elapsed.
	discoveryUnsaved bool

	lastIdleScan   time.Time
	lastFlush      time.Time
	lastCheckpoint time.Time
	retryBackoff   time.Duration // initial export retry backoff
	dirScanEvery   time.Duration // discovery pass cadence (defaultDirScanEvery)
	resolveBudget  time.Duration // ceiling on one sweep's metadata resolutions
	shutdownBudget time.Duration // ceiling on the final sweep+drain+flush
	// stallLimit bounds how long a segment's replay, a vanished file's drain or
	// an incomplete archive may make no progress before its remainder is given
	// up on (stallSpent). A duration, not a pass count: the sweep rate varies
	// with load.
	stallLimit time.Duration
	// drainCap bounds one drainReader call (see defaultDrainCap).
	drainCap int64
	// goneGrace is how long a gone verdict must hold before drainGone acts on it.
	goneGrace time.Duration
	// stopping is set for the final sweep: a vanished file is drained and settled
	// at once rather than after goneGrace, because nothing sweeps again.
	stopping bool
	// See rateLimitedCounter.
	rateLimited *metrics.RegCounter
	// initialScanned, when non-nil, is closed right after the startup discovery
	// pass. TEST hook: a file written afterwards is certainly new.
	initialScanned chan struct{}

	// status is the published snapshot for /debug/tailer, read from HTTP handlers.
	status      atomic.Pointer[[]FileStatus]
	lastStatus  time.Time
	statusEvery time.Duration // snapshot cadence (10s; tests shorten it)

	// Event-driven mode (nil watcher = pure polling).
	watcher   *fsnotify.Watcher
	watchRefs map[string]int // watched target directories, refcounted
	// watchedScan tracks which discovery directories hold an OS watch, to log
	// transitions once (see retryScanWatches).
	watchedScan map[string]struct{}
	// byTargetDir indexes files by watched target directory, so an event does
	// not scan the whole files map.
	byTargetDir map[string]map[*file]struct{}
}

// scratch returns the read buffer shared by every file; only the sweep goroutine
// may use it.
func (t *Tailer) scratch() []byte {
	if t.readBuf == nil {
		t.readBuf = make([]byte, 64*1024)
	}
	return t.readBuf
}

// defaultResolveBudget caps how long one sweep may spend resolving metadata
// before it gets on with reading the files it already knows about.
const defaultResolveBudget = 5 * time.Second

// defaultStallLimit is generous: an EMFILE, an EACCES from a runtime
// mid-rotation or a slow compressor is worth waiting out, because giving up
// loses the lines.
const defaultStallLimit = 2 * time.Minute

// defaultDirScanEvery is how long a new file waits to be noticed when no
// fsnotify event reports it.
const defaultDirScanEvery = 2 * time.Second

// defaultDrainCap bounds ONE drainReader call, so a source that outruns the
// drain cannot pin the sweep goroutine. It does not limit what is recovered: a
// capped drain is UNFINISHED and its remainder is replayed or re-drained.
const defaultDrainCap = 1 << 30

// defaultGoneGrace is how long a file's absence must persist before drainGone
// closes its pipeline. A rename rotation leaves the path absent until the runtime
// creates the new file; closing in that gap would split the multiline group
// straddling the rotation.
const defaultGoneGrace = time.Second

// New creates a Tailer.
func New(cfg Config) *Tailer {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1024
	}
	if cfg.MaxEntryBytes <= 0 {
		cfg.MaxEntryBytes = 1 << 20
	}
	if cfg.MaxBytesPerSweep <= 0 {
		cfg.MaxBytesPerSweep = 1 << 20
	}
	if cfg.RateLimit > 0 && cfg.RateBurst <= 0 {
		cfg.RateBurst = 2 * cfg.RateLimit
	}
	if cfg.RateLimit > 0 && cfg.RateBurst < 1 {
		// allowLine grants only whole tokens and caps the bucket at RateBurst, so
		// a bucket that cannot hold one token would never grant. Fractional RATES
		// stay exact; only the burst is lifted.
		cfg.RateBurst = 1
	}
	if cfg.MultilineTimeout <= 0 {
		cfg.MultilineTimeout = time.Second
	}
	if cfg.FingerprintBytes == 0 {
		cfg.FingerprintBytes = 1024
	} else if cfg.FingerprintBytes < 0 {
		cfg.FingerprintBytes = 0
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	sources := compileSources(cfg.Sources, cfg.Dir, cfg.Multiline)
	scanDirs := map[string]struct{}{}
	for _, s := range sources {
		for _, d := range s.scanBaseDirs() {
			scanDirs[d] = struct{}{}
		}
	}
	t := &Tailer{
		cfg: cfg,
		log: log,
		// A save before any scan must not copy the whole stored map back.
		lastListingOK:  true,
		sources:        sources,
		scanDirs:       scanDirs,
		files:          make(map[string]*file),
		readWarn:       logdedupe.New(maxReadWarnPaths, time.Minute),
		retryBackoff:   time.Second,
		dirScanEvery:   defaultDirScanEvery,
		resolveBudget:  defaultResolveBudget,
		shutdownBudget: logchain.ShutdownFlushBudget,
		stallLimit:     defaultStallLimit,
		drainCap:       defaultDrainCap,
		goneGrace:      defaultGoneGrace,
		statusEvery:    10 * time.Second,
	}
	if cfg.RateLimit > 0 {
		t.rateLimitedCounter()
	}
	return t
}

// rateLimitedCounter is kubescrape_log_rate_limited_total for the configured
// action, resolved once because in drop mode it moves per discarded line. New
// binds it only when rate limiting is configured: binding publishes the series at
// zero, which a package-level var would do from every agent.
func (t *Tailer) rateLimitedCounter() *metrics.RegCounter {
	if t.rateLimited == nil {
		action := "pause"
		if t.cfg.RateDrop {
			action = "drop"
		}
		t.rateLimited = obs.LogRateLimited.WithLabelValues(action)
	}
	return t.rateLimited
}

// Run tails until ctx is done, then flushes what it has.
func (t *Tailer) Run(ctx context.Context) {
	if t.cfg.Watch {
		if w, err := fsnotify.NewWatcher(); err != nil {
			t.log.Warn("fsnotify unavailable, falling back to polling", "error", err)
		} else {
			t.watcher = w
			t.watchRefs = make(map[string]int)
			t.watchedScan = make(map[string]struct{})
			defer func() { _ = w.Close() }()
			for dir := range t.scanDirs {
				if err := w.Add(dir); err != nil {
					t.log.Warn("watching log directory failed; retrying on discovery passes", "dir", dir, "error", err)
					continue
				}
				t.watchedScan[dir] = struct{}{}
			}
			if len(t.watchedScan) == 0 {
				// Keep the watcher: an include base that does not exist yet is
				// retried on every discovery pass (retryScanWatches).
				t.log.Warn("no log directories watched yet; polling until one can be watched")
			}
		}
	}
	var events <-chan fsnotify.Event
	var watchErrs <-chan error
	if t.watcher != nil {
		events = t.watcher.Events
		watchErrs = t.watcher.Errors
	}

	t.scanDir(t.loadCheckpoints(), true)
	if t.initialScanned != nil {
		close(t.initialScanned)
	}
	t.lastFlush = time.Now()

	dirTicker := time.NewTicker(t.dirScanEvery)
	defer dirTicker.Stop()
	poll := time.NewTicker(t.cfg.PollInterval)
	defer poll.Stop()
	// debounce coalesces bursts of write events into one dirty sweep. It is NOT
	// re-armed by later events: under sustained writes that would postpone the
	// sweep indefinitely, and a rename rotation faster than the poll interval
	// would lose its segment.
	debounce := time.NewTimer(0)
	if !debounce.Stop() {
		<-debounce.C
	}
	defer debounce.Stop()
	debouncePending := false

	for {
		select {
		case <-ctx.Done():
			// Bounded, because everything that salvages in-memory state (the final
			// log-metrics window, self-metrics, the buffer drain) runs AFTER this
			// returns, inside the kubelet's grace period. Work that does not fit
			// is re-read after the restart.
			sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), t.shutdownBudget)
			t.stopping = true
			t.sweep(sctx, true)
			// Drain the pipelines before the final flush, so the emitted entries'
			// offsets commit with it.
			for _, f := range t.files {
				t.stopPipeline(sctx, f)
			}
			t.flush(sctx)
			t.saveCheckpoints()
			scancel()
			return
		case <-dirTicker.C:
			t.scanDir(nil, false)
		case ev := <-events:
			if t.handleEvent(ev) && !debouncePending {
				debouncePending = true
				debounce.Reset(50 * time.Millisecond)
			}
		case err := <-watchErrs:
			t.log.Warn("fsnotify", "error", err)
		case <-debounce.C:
			debouncePending = false
			t.sweep(ctx, false)
			t.housekeeping(ctx)
		case <-poll.C:
			t.sweep(ctx, true)
			t.housekeeping(ctx)
		}
	}
}

// housekeeping flushes, checkpoints and publishes status on their intervals.
func (t *Tailer) housekeeping(ctx context.Context) {
	if len(t.batch) > 0 && time.Since(t.lastFlush) >= t.cfg.FlushInterval {
		t.flush(ctx)
	}
	if t.checkpointing() && (time.Since(t.lastCheckpoint) >= 10*time.Second || t.discoverySaveDue()) {
		t.saveCheckpoints()
	}
	if time.Since(t.lastStatus) >= t.statusEvery {
		t.publishStatus()
	}
	t.closeIdleFiles()
}

// closeIdleFiles releases the fds of files inactive for Config.IdleClose. Only
// files with nothing unread, buffered or uncommitted may close: a held fd is
// the only access to a rotated-away inode's remainder.
func (t *Tailer) closeIdleFiles() {
	if t.cfg.IdleClose <= 0 {
		return
	}
	// Housekeeping runs on every debounced sweep; scan far less often.
	now := time.Now()
	scanEvery := min(t.cfg.IdleClose/4, 30*time.Second)
	if now.Sub(t.lastIdleScan) < scanEvery {
		return
	}
	t.lastIdleScan = now
	for _, f := range t.files {
		if f.f == nil || f.compressed || f.dirty || f.limited {
			continue
		}
		// Compare fedEnd, not readPos: trailing bytes that never entered the
		// pipeline (a blank line, a rate-dropped tail) can never commit, so
		// readPos would keep such a file open forever.
		if len(f.pending) > 0 || f.fedEnd() > f.committed || len(f.segments) > 0 {
			continue
		}
		if _, buffered := f.watermark(); buffered {
			continue
		}
		if f.lastMod.IsZero() || now.Sub(f.lastMod) < t.cfg.IdleClose {
			continue
		}
		// Re-stat so a write the sweep has not consumed keeps its fd. Compare
		// size with readPos (bytes READ), not fedEnd: consumed-but-never-fed
		// bytes are not new activity.
		st, err := os.Stat(f.path)
		if err != nil || st.Size() != f.readPos || !st.ModTime().Equal(f.lastMod) {
			continue
		}
		_ = f.f.Close()
		f.f = nil // readFile reopens (identity re-verified) on evidence of activity
		f.idleClosed = true
	}
}

// sweep reads newly appended data from every file (all, the polling fallback) or
// only from files marked dirty by events.
func (t *Tailer) sweep(ctx context.Context, all bool) {
	// Counted on the way OUT: a sweep that wedges inside must not count.
	defer obs.LogSweeps.Inc()
	// Set lazily, on the first unresolved file.
	var resolveDeadline time.Time
	// Files not even asked about because the resolve budget ran out. No request
	// is issued, so kubescrape_metadata_requests_total cannot show them.
	var budgetSkipped int
	now := time.Now()
	cutoff := now.Add(-t.cfg.MultilineTimeout)
	for path, f := range t.files {
		if f.gone {
			// Regular files only: a FIFO at the vanished path must stay on the
			// gone path, where the old inode drains from our fd.
			if st, err := os.Stat(f.path); err == nil && st.Mode().IsRegular() {
				// The path is alive again: a listing raced a rename+recreate
				// rotation. Dropping the file would lose its tailing state;
				// readFile's rotation detection handles the identity change.
				f.resurrect()
			} else {
				// The remaining bytes live only behind our fd. Keep it until the
				// offsets commit, since a failed export must re-read them; the
				// flush and the settling happen once per sweep (settleGone).
				t.goneDrains = append(t.goneDrains, goneDrain{
					path: path, f: f, gen: f.rewindGen, committedBefore: f.committed,
				})
				t.drainGone(ctx, f)
				continue
			}
		}
		if !all && !f.dirty {
			continue
		}
		if !f.resolved {
			// One budget for the whole sweep's resolutions: each can block for
			// -metadata-wait on this goroutine, ahead of reading any other file.
			// Files not reached are retried next sweep.
			if resolveDeadline.IsZero() {
				resolveDeadline = time.Now().Add(t.resolveBudget)
			}
			if time.Now().After(resolveDeadline) {
				budgetSkipped++
				continue
			}
			if !t.resolveMetadata(ctx, f) {
				continue
			}
		} else {
			t.refreshNodeAttrs(f)
		}
		if f.excluded {
			// Stays tracked, so rediscovery does not resolve it again.
			t.dropExcludedBacklog(f)
			f.dirty = false
			continue
		}
		f.dirty = false
		if err := t.readFile(ctx, f); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				// The gone-detection for files discovery does not stat (claimPath),
				// and for a dangling /var/log/containers symlink, which a glob
				// keeps listing forever. If the path was only momentarily absent,
				// the next sweep resurrects the file.
				f.gone = true
			} else {
				obs.LogReadErrors.Inc()
				// Past the table's cap new paths are suppressed outright, so the
				// saturation must be logged or the condition becomes invisible.
				if allow, saturated := t.readWarn.Allow(path); allow {
					t.log.Warn("reading log file", "path", path, "error", err)
				} else if saturated {
					t.log.Warn("too many distinct unreadable log files to warn about individually; "+
						"further paths are suppressed (kubescrape_log_read_errors_total still counts them)",
						"tracked", maxReadWarnPaths)
				}
			}
		}
		// Age out fragment runs and multi-line groups that never completed. The
		// pipeline stamps lines with the LOG's own clock, so while lines are
		// arriving the cutoff must follow that clock: a wall-clock cutoff would
		// split every group whenever the tailer lags. Once the file has been quiet
		// for the timeout, the wall clock releases an abandoned group.
		fc := cutoff
		if !f.lastLineTime.IsZero() && now.Sub(f.lastFed) < t.cfg.MultilineTimeout {
			if lc := f.lastLineTime.Add(-t.cfg.MultilineTimeout); lc.Before(fc) {
				fc = lc
			}
		}
		if f.criStage != nil {
			_ = f.criStage.FlushBefore(ctx, fc)
		}
		if f.traces != nil {
			_ = f.traces.FlushBefore(ctx, fc)
		}
		// The backstop for entries the flushes above emitted; consume checks the
		// threshold per record for its own. A rewind here needs no handling: this
		// file's iteration is over.
		_ = t.maybeFlush(ctx, f)
	}
	t.settleGone(ctx)
	if budgetSkipped > 0 {
		// Once per SWEEP, so the rate compares with the sweep cadence.
		obs.LogMetadataBudgetExhausted.Inc()
		if t.budgetWarn.Allow(metaWarnEvery) {
			t.log.Warn("the metadata-resolution budget ran out this sweep; these files are tracked but not read until a later sweep",
				"files", budgetSkipped, "budget", t.resolveBudget, "wait", t.cfg.MetadataWait)
		}
	}
	if t.hopsUnsaved {
		// One save for every rotation this sweep handled (see noteHop).
		t.saveCheckpoints()
	}
}

// dropExcludedBacklog drops the checkpoint-restored segments of an excluded file.
// The sweep never reads such a file, so they would never retire, and a deletion
// would hand them to drainGone, EXPORTING content the workload opted out of.
// Intent, not loss: no counter moves. The immediate save removes their stored
// entries. Nothing else needs discarding, because no byte is read before the
// exclusion is known.
func (t *Tailer) dropExcludedBacklog(f *file) {
	if len(f.segments) == 0 {
		return
	}
	n := len(f.segments)
	f.closeSegments()
	t.log.Info("dropping the restored backlog of an excluded file", "path", f.path, "segments", n)
	if t.checkpointing() {
		t.saveCheckpoints()
	}
}

// ParsedLine is what the parse hook produced for one plain-source line. It mirrors
// transform.Parsed so the tailer does not depend on that package.
type ParsedLine struct {
	Body         string
	HasBody      bool
	SeverityText string
	TimeUnixNano int64
}
