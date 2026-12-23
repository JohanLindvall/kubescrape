// SPDX-License-Identifier: MIT

// Package events watches Kubernetes Events and exports them as OTLP log records under the
// involved object's resource identity, so that an event correlates with that pod's logs and
// metrics.
//
// Exactly one replica may run it (internal/leader): N watchers would emit N copies.
// Delivery is at-least-once: the position advances only after the collector acknowledges a
// batch.
//
// The position is a resourceVersion, which the API server can resume from only for minutes.
// Past that the watch fails Gone, and the backlog is listed again and filtered by the
// persisted watermark. A checkpoint therefore covers restarts and leader handover, not a
// long outage; events themselves also expire (--event-ttl, an hour by default).
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/leader"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Start modes for a cold start (no stored position).
const (
	// StartEnd skips the backlog: take a resourceVersion and watch from there.
	StartEnd = "end"
	// StartBeginning replays everything still within the event TTL.
	StartBeginning = "start"
	// StartAuto resumes a stored position, else behaves like StartEnd.
	StartAuto = "auto"
)

type LogExporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
}

// MetadataSource is implemented by metaclient.Client.
type MetadataSource interface {
	PodByName(ctx context.Context, namespace, name string) (*kubemeta.Pod, error)
}

type Config struct {
	Client    kubernetes.Interface
	Positions PositionStore
	// StartMode is auto | end | start (see the Start* constants).
	StartMode string
	// Namespace restricts the watch (empty = cluster-wide).
	Namespace string
	// StopBudget bounds the final flush and position write after ctx is cancelled. It must
	// stay below the lease renew deadline, or a slow shutdown is reported as "did not stop"
	// and fails the process. Zero uses half the leader default.
	StopBudget time.Duration

	// BatchSize caps the batch by count only: events are small, and the exporter splits a
	// payload over the wire limit (otlpexport.Config.MaxSendBytes).
	BatchSize     int
	FlushInterval time.Duration
	// PersistInterval rate-limits position writes to the API server. It bounds what a hard
	// kill replays; a graceful stop always writes.
	PersistInterval time.Duration

	// Meta resolves the involved pod so events share its resource identity.
	Meta MetadataSource
	// Chain is the per-record log chain. Its Scrub is applied at ingest, not by the chain.
	Chain logchain.Config

	Attrs *attrs.Builder

	Exporter LogExporter
	Logger   *slog.Logger
	// RestartBackoff is the initial delay before re-establishing a failed
	// watch, doubled to a 30s cap.
	RestartBackoff time.Duration
}

// Reader watches events and exports them. Its fields are owned by the single Run goroutine.
type Reader struct {
	cfg Config
	log *slog.Logger

	batch []entry
	// pending is the batch's OTLP rendering, kept across export retries and dropped with
	// the batch or on a stream restart that re-reads it (dropRendering).
	pending logchain.Pending
	// rendered is how many leading batch entries the pending payload covers. A restart with
	// redelivers=false appends entries past it, which settle must keep: advancing the
	// position over them would lose them.
	rendered int
	// committed is the position every exported batch has reached; pendingRV is the newest
	// bookmark that no export has covered yet.
	committed Position
	pendingRV string
	// seenRV is the highest revision this process has observed, acknowledged or not: the
	// resume point of a restart before the first commit. It is never persisted, so the
	// stored position stays ack-gated.
	seenRV string
	// now is the clock behind every pacing decision; tests replace it.
	now         func() time.Time
	lastPersist time.Time
	// lastSaved is the position this leadership term last wrote, if savedThisTerm; persist
	// skips a write that would record nothing new.
	lastSaved     Position
	savedThisTerm bool
	// flushTicker is reset after every flush, so that the interval is measured from the
	// last flush: a fixed-period tick comes just before the interval has passed, which
	// doubles it. It is nil during replayBacklog.
	flushTicker *time.Ticker
	// flushFailedAt is when the last export attempt failed, or zero. It paces the retries:
	// a retained batch keeps the count trigger true for every event.
	flushFailedAt time.Time
	// exportOutage narrates a run of failed exports (tryFlush).
	exportOutage logdedupe.Outage
	// replaying is set while the stream reads the backlog list, the only time the watermark
	// filter applies (wanted).
	//
	// A commit must not clear it, or the rest of the backlog is exported again. It must be
	// cleared before the watch opens, or every event of a reporter whose clock trails the
	// watermark is dropped.
	replaying bool
	// replayFrom is the watermark the current replay filters against, frozen when the
	// stream started. The live one does not do: the list is not in time order, so the first
	// acknowledged batch would raise it past events still to come, which would be lost
	// uncounted.
	replayFrom time.Time
	// relist makes the next stream replay the backlog, because the position expired
	// (expire) or could not be read (loadPosition).
	relist bool
	// replaySecured is whether the current replay's backlog is known to be fully exported;
	// it is true when there is no replay. Until then settle holds the position and collects
	// heldWatermark: the backlog arrives in store order, so a commit midway would skip
	// entries not delivered yet. Dying mid-replay costs a full replay, never loss.
	//
	// The proof is the list's end with replayOwed at zero. It must not depend on a watch
	// bookmark: kube-apiserver sends none for core/v1 events, so the position would be held
	// forever. One that does arrive also secures the replay.
	replaySecured bool
	// replayRV is the revision of the replay's list snapshot: what the replay commits, and
	// where the watch after it starts. The items' maximum is no such boundary, because a
	// list arrives in key order.
	replayRV string
	// replayOwed is how many leading batch entries came from the replay list and have not
	// settled. They are always a prefix, because the batch is emptied before the list
	// starts.
	replayOwed int
	// heldWatermark is the watermark of what an unsecured replay has exported; secureReplay
	// commits it. It survives stream restarts, because it covers only exported entries.
	heldWatermark time.Time
	// overflowWarned limits the shedOldest warning to one per outage; the flush that
	// recovers re-arms it.
	overflowWarned bool
	unresolvedWarn logdedupe.Throttle
	oddObjectWarn  logdedupe.Throttle
	// lookupTimeout replaces podLookupTimeout in tests. podLookupsPausedUntil is set when a
	// lookup times out (lookupPod).
	lookupTimeout         time.Duration
	podLookupsPausedUntil time.Time
	lookupPauseWarn       logdedupe.Throttle
	persistOutage         logdedupe.Outage
	// resCache memoizes the involved objects' resources by resourceKey (resource).
	resCache map[string]resEntry
	// observed is the batch entries that the per-record chain has already run over
	// (obsKey).
	observed map[obsKey]struct{}
}

type entry struct {
	body     string
	ts       time.Time
	severity plog.SeverityNumber
	sevText  string
	// resKey is the grouping key; see resource.
	resKey string
	res    pcommon.Resource
	meta   eventMeta
	// rv and ts are the event's contribution to the position flush commits.
	rv string
	// okey identifies the occurrence for the observed set (see obsKey).
	okey obsKey
}

func New(cfg Config) *Reader {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 512
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}
	if cfg.PersistInterval <= 0 {
		cfg.PersistInterval = 10 * time.Second
	}
	if cfg.RestartBackoff <= 0 {
		cfg.RestartBackoff = time.Second
	}
	if cfg.StartMode == "" {
		cfg.StartMode = StartAuto
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	// No replay is in flight, so nothing holds the position.
	return &Reader{cfg: cfg, log: cfg.Logger, now: time.Now, replaySecured: true}
}

// publishMetrics gives every counter of this pipeline a series at zero, so that alerts on
// them match on a healthy leader. Run calls it, because a follower must not publish series
// for a reader it does not run.
func publishMetrics() {
	obs.EventsExported.Add(0)
	obs.EventsDropped.Add(0)
	obs.EventsDroppedRecords.Add(0)
	obs.EventsOverflowDropped.Add(0)
	obs.EventsExportFailures.Add(0)
	obs.EventWatchRestarts.Add(0)
	for _, t := range eventTypeLabels {
		obs.EventsObserved.WithLabelValues(t).Add(0)
	}
	for _, stage := range []string{stageWatch, stageReplay} {
		obs.EventRelists.WithLabelValues(stage).Add(0)
	}
	// Only the watch stage: an expiry during a replay always has a relist to fall back on.
	obs.EventGapDiscarded.WithLabelValues(stageWatch).Add(0)
	for _, op := range []string{opLoad, opSave} {
		obs.EventPositionErrors.WithLabelValues(op).Add(0)
	}
	for _, reason := range unresolvedReasons {
		obs.EventsUnresolved.WithLabelValues(reason).Add(0)
	}
}

func ValidateStartMode(mode string) error {
	switch mode {
	case "", StartAuto, StartEnd, StartBeginning:
		return nil
	}
	return fmt.Errorf("invalid events start mode %q (want auto, end or start)", mode)
}

// Run watches until ctx is done, then flushes and persists what it has. It is
// the leader-only work: it must return when ctx is cancelled.
func (r *Reader) Run(ctx context.Context) {
	publishMetrics()
	// A new term writes its first position whatever it holds, so Holder names
	// this leader (persist).
	r.savedThisTerm = false
	r.loadPosition(ctx)
	bo := backoff.New(r.cfg.RestartBackoff)
	for ctx.Err() == nil {
		started := time.Now()
		err := r.stream(ctx)
		if ctx.Err() != nil {
			break
		}
		lasted := time.Since(started)
		bo.ResetIfHealthy(started)
		obs.EventWatchRestarts.Inc()
		if routineWatchClose(err, lasted) {
			// The API server ends every watch after a random 30-60 minutes
			// (--min-request-timeout), so this is steady state, and the resume loses
			// nothing.
			r.log.Debug("the api server closed the event watch; resuming", "lasted", lasted.Round(time.Second), "backoff", bo.Delay())
		} else {
			r.log.Warn("event watch stopped; restarting", "error", err, "backoff", bo.Delay())
		}
		// Also after a routine close: an API server that accepts watches and closes them at
		// once would otherwise cause a hot loop.
		bo.Sleep(ctx)
	}
	// The final flush runs on a detached context, because ctx is cancelled. WithoutCancel
	// keeps the context values the export chain relies on (otlpexport.Own).
	//
	// The flush and the position write get separate slices of the budget: export retries
	// could otherwise leave no time for the write, and the successor would replay up to
	// PersistInterval of events.
	base := context.WithoutCancel(ctx)
	budget := r.shutdownBudget()
	flushBudget := budget * 2 / 3
	fctx, cancel := context.WithTimeout(base, flushBudget)
	err := r.flush(fctx)
	cancel()
	if err != nil {
		r.log.Warn("final event flush failed", "error", err)
	}
	// Started after the flush, so that the flush cannot use up its time.
	pctx, pcancel := context.WithTimeout(base, budget-flushBudget)
	defer pcancel()
	r.persist(pctx, true)
}

// errWatchClosed is a clean close by the API server, or a connection that ended with a
// probable EOF, which client-go does not tell apart.
var errWatchClosed = errors.New("watch channel closed")

// routineWatchClose reports a clean close of a watch that ran for at least backoff.Cap. A
// server that closes watches at once is worth a Warn.
func routineWatchClose(err error, lasted time.Duration) bool {
	return errors.Is(err, errWatchClosed) && lasted >= backoff.Cap
}

// shutdownBudget is the ceiling on the final flush and position write. Nothing here ties it
// to the caller's renew deadline: whoever sets leader.Config.RenewDeadline must set
// Config.StopBudget below it.
func (r *Reader) shutdownBudget() time.Duration {
	d := r.cfg.StopBudget
	if d <= 0 {
		d = leader.DefaultRenewDeadline / 2
	}
	return d
}

// noteSeen advances the in-process resume point. It is not ack-gated: resuming too early
// costs duplicates, too late loses events.
func (r *Reader) noteSeen(rv string) {
	if rv != "" && newerRV(rv, r.seenRV) {
		r.seenRV = rv
	}
}

// newerRV reports whether a is a later resourceVersion than b. They are officially opaque
// but are decimal integers in etcd. One that does not parse is never newer, so that a guess
// cannot move the position.
func newerRV(a, b string) bool {
	if b == "" {
		return true
	}
	ai, aerr := strconv.ParseUint(a, 10, 64)
	bi, berr := strconv.ParseUint(b, 10, 64)
	if aerr != nil || berr != nil {
		return false
	}
	return ai > bi
}

func (r *Reader) stream(ctx context.Context) error {
	start, err := r.startResourceVersion(ctx)
	if err != nil {
		return err
	}
	r.replaying = start.replay
	r.replaySecured = !start.replay
	r.replayRV, r.replayOwed = "", 0
	// A snapshot (see replayFrom), with slack for the reporters' clocks (replaySlack).
	r.replayFrom = r.committed.Watermark
	if !r.replayFrom.IsZero() {
		r.replayFrom = r.replayFrom.Add(-replaySlack)
	}
	if start.redelivers && len(r.batch) > 0 {
		// This stream delivers the buffered entries again, so keeping them would duplicate
		// the batch on every restart and grow it without bound. After an expired revision a
		// replay lists only each event's latest state, so an earlier occurrence still in
		// the batch is lost. With redelivers=false the stream starts past the buffered
		// entries, and they must be kept.
		clear(r.batch)
		r.batch = r.batch[:0]
		clear(r.resCache)
		// The observed set is not cleared: it keeps the re-delivered entries from being
		// counted again. forgetObserved retires them as they settle or are shed.
		r.dropRendering()
		r.pendingRV = "" // a bookmark from the dead stream vouches only for its own deliveries
	}
	rv := start.rv
	if start.replay {
		if rv, err = r.replayBacklog(ctx); err != nil {
			return err
		}
	}
	w, err := r.cfg.Client.CoreV1().Events(r.cfg.Namespace).Watch(ctx, metav1.ListOptions{
		ResourceVersion: rv,
		// Bookmarks keep the position fresh on an idle cluster. Nothing may depend on one:
		// core/v1 events get none (replaySecured).
		AllowWatchBookmarks: true,
	})
	if err != nil {
		if isExpired(err) {
			r.expire(stageWatch)
			return fmt.Errorf("watch from %q expired: %w", rv, err)
		}
		return err
	}
	defer w.Stop()

	ticker := time.NewTicker(r.cfg.FlushInterval)
	r.flushTicker = ticker
	defer func() {
		ticker.Stop()
		r.flushTicker = nil
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if len(r.batch) > 0 {
				r.tryFlush(ctx)
			}
			// Also with an empty batch: a bookmark may have moved the position.
			r.persist(ctx, false)
		case ev, ok := <-w.ResultChan():
			if !ok {
				return errWatchClosed
			}
			if err := r.handle(ctx, ev); err != nil {
				return err
			}
		}
	}
}

// startPoint is where one stream begins.
type startPoint struct {
	// rv positions the watch. It is empty only with replay, where replayBacklog finds it.
	rv string
	// redelivers reports whether the new stream re-sends everything already buffered.
	redelivers bool
	// replay reports that the backlog must be read before the watch (replayBacklog).
	replay bool
}

// startResourceVersion resolves where this stream begins.
func (r *Reader) startResourceVersion(ctx context.Context) (startPoint, error) {
	if r.committed.ResourceVersion != "" {
		return startPoint{rv: r.committed.ResourceVersion, redelivers: true}, nil
	}
	if r.relist {
		// Starting at the current revision would lose every event since the expired one.
		// The flag is not consumed here: a stream that fails before the replay is secured
		// must replay again.
		return startPoint{redelivers: true, replay: true}, nil
	}
	if r.cfg.StartMode == StartBeginning {
		return startPoint{redelivers: true, replay: true}, nil
	}
	if r.seenRV != "" {
		// Resume where this process's previous stream stopped. Taking the current revision
		// again would lose the events in between, on every restart until the first
		// acknowledged export. The buffered entries are older than this revision, so they
		// are not delivered again and must be kept.
		return startPoint{rv: r.seenRV}, nil
	}
	// Skip the backlog: take a resourceVersion without the items.
	list, err := r.cfg.Client.CoreV1().Events(r.cfg.Namespace).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return startPoint{}, err
	}
	r.log.Info("starting events at the current revision", "resourceVersion", list.ResourceVersion)
	r.seenRV = list.ResourceVersion
	return startPoint{rv: list.ResourceVersion}, nil
}

func (r *Reader) handle(ctx context.Context, ev watch.Event) error {
	switch ev.Type {
	case watch.Error:
		err := apierrors.FromObject(ev.Object)
		if isExpired(err) {
			r.expire(stageWatch)
		}
		return fmt.Errorf("watch error: %w", err)
	case watch.Bookmark:
		// A bookmark is ahead of the buffered records, so with any buffered it must wait
		// for the flush that covers them.
		if o, ok := ev.Object.(*corev1.Event); ok && o.ResourceVersion != "" {
			r.pendingRV = o.ResourceVersion
			r.noteSeen(o.ResourceVersion)
			if len(r.batch) == 0 {
				r.applyPendingBookmark()
			}
		}
		return nil
	case watch.Deleted:
		// TTL expiry, not an occurrence.
		return nil
	case watch.Added, watch.Modified:
		// Kubernetes aggregates repeats into one object with a growing count, so a Modified
		// is a new occurrence.
	default:
		return nil
	}
	e, ok := ev.Object.(*corev1.Event)
	if !ok {
		// Should not happen, but it would stop the export while the watch looks healthy.
		if r.oddObjectWarn.Allow(oddObjectWarnEvery) {
			r.log.Warn("the event watch delivered an object that is not a core/v1 Event; it is ignored, so nothing from this stream is being exported",
				"type", fmt.Sprintf("%T", ev.Object), "eventType", string(ev.Type))
		}
		return nil
	}
	// Never filtered by the watermark here: see wanted.
	r.noteSeen(e.ResourceVersion)
	r.ingest(ctx, e)
	r.flushIfFull(ctx)
	return nil
}

const oddObjectWarnEvery = 5 * time.Minute

func isExpired(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
}
