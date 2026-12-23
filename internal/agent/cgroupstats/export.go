// SPDX-License-Identifier: MIT

package cgroupstats

// The export path: rendering each window into its distribution, retiring
// finished containers, rebuilding identities and sending one payload.

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// stats is the distribution one window of one signal measured.
type stats struct{ stddev, max, min, mean float64 }

// stats is meaningful from two samples up; see measured.
func (w *window) stats() stats {
	return stats{stddev: w.stddev(), max: w.max, min: w.min, mean: w.mean}
}

// held is the last distribution exported for one signal of one container, and
// how many consecutive windows have re-stated it (at most maxHeldWindows).
type held struct {
	ok bool
	n  int
	stats
}

// signalOut is one signal's rendered contribution to one export.
//
// samples is always THIS window's own count, never the held one: below two it is
// what tells a re-stated distribution (see finish) from a fresh one.
type signalOut struct {
	emit bool
	stats
	samples int64
}

// values is the signal's gauge values, in the order of cpuGauges and memGauges.
func (o signalOut) values() [gaugesPerSignal]float64 {
	return [gaugesPerSignal]float64{o.stddev, o.max, o.min, o.mean, float64(o.samples)}
}

// windowPair is one container's finished window, copied out from under the lock.
// It carries ids, not a resource, because the resource is rebuilt per export.
type windowPair struct {
	id     string
	podUID string
	cpu    signalOut
	mem    signalOut
}

// exportLoop ships one window per tick. It does not export on cancellation: the
// last window is FinalExport's, once the sampler has stopped writing to it.
func (s *Sampler) exportLoop(ctx context.Context, exp Exporter, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var narr exportNarration
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.exportTick(ctx, exp, &narr)
		}
	}
}

func (s *Sampler) exportTick(ctx context.Context, exp Exporter, narr *exportNarration) {
	sent, err := s.exportWindow(ctx, exp)
	narr.note(s.log, sent, err)
}

// exportReWarnEvery restates a persisting export failure.
const exportReWarnEvery = 5 * time.Minute

// exportNarration logs the export loop's outcomes as transitions: the first failure
// warns, repeats are restated every exportReWarnEvery (Debug in between), and the
// next successful send reports recovery.
type exportNarration struct {
	outage logdedupe.Outage
}

// note records one tick. sent is whether a payload was offered to the exporter:
// an export with nothing to send neither extends nor ends an outage.
func (n *exportNarration) note(log *slog.Logger, sent bool, err error) {
	switch {
	case err != nil:
		now := time.Now()
		if _, loud := n.outage.Fail(now, exportReWarnEvery); loud {
			log.Warn("cgroup-stats export failed; each failed window is lost, not re-offered, and counted in "+
				`kubescrape_cgroup_windows_dropped_total{reason="export_failed"}`,
				"error", err, "failures", n.outage.Failures(), "outage", n.outage.Lasted(now))
			return
		}
		log.Debug("cgroup-stats export failed", "error", err, "failures", n.outage.Failures())
	case sent && n.outage.Failing():
		failures, lasted, _ := n.outage.Recover(time.Now())
		log.Info("cgroup-stats export recovered", "failures", failures, "outage", lasted)
	}
}

// snapshot renders every window and resets it, under the lock, and retires the
// containers that are gone or have been unreadable for maxDeadWindows windows.
//
// Windows are reset here, not after a successful send: one carried forward would
// silently stretch the interval the next claims to cover. The caller must count
// every window it then discards in obs.CgroupWindowsDropped.
//
// The caller holds exportSem, which makes reusing s.snap safe.
func (s *Sampler) snapshot() []windowPair {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap = s.snap[:0]
	for id, c := range s.tracked {
		var cpu, mem signalOut
		if c.gone {
			cpu, mem = s.finalWindowLocked(c)
		} else {
			cpu = s.finish(&c.cpu, &c.heldCPU)
			mem = s.finish(&c.mem, &c.heldMem)
		}
		if cpu.emit || mem.emit {
			s.snap = append(s.snap, windowPair{id: c.id, podUID: c.podUID, cpu: cpu, mem: mem})
			c.described = true
		}
		c.cpu.reset()
		c.mem.reset()
		switch {
		case c.gone:
			c.release()
			delete(s.tracked, id)
		case c.endWindow():
			s.retireUnreadableLocked(id, c)
		}
	}
	s.publishCountsLocked()
	return s.snap
}

// finalWindowLocked renders a GONE container's last window. Caller holds mu.
//
// It never holds (see finish): a dead container's last datapoint must have been
// read, not re-stated.
//
// A container that leaves without any window of its life described is counted as
// too_short. That is usually a short-lived container, but also one discovered
// only as it went, or one whose reads all failed (then
// kubescrape_cgroup_read_errors_total moves too). Not counted: a container
// described before (ordinary terminations would flood the signal), and this
// process's own shutdown. Cgroups never seen or never resolved do not reach here,
// so the count is a lower bound; see DefaultDiscoverInterval. Do not count the
// unresolved ones: every terminated pod's sandbox is among them.
func (s *Sampler) finalWindowLocked(c *container) (cpu, mem signalOut) {
	cpu, mem = measured(&c.cpu), measured(&c.mem)
	if !cpu.emit && !mem.emit && !c.described && !c.atShutdown {
		s.c.droppedTooShort.Inc()
	}
	return cpu, mem
}

// retireUnreadableLocked drops a container that is still listed but unreadable
// (maxDeadWindows) and quarantines it. Caller holds mu.
func (s *Sampler) retireUnreadableLocked(id string, c *container) {
	c.release()
	delete(s.tracked, id)
	obs.CgroupContainersRetired.Inc()
	s.quarantineLocked(c)
	if s.retireWarn.Allow(readWarnEvery) {
		s.log.Warn("cgroup sampler retired a container that is still listed but has answered no read for several export windows (throttled); its descriptors are released and it is no longer counted as sampled",
			"dir", c.dir, "id", c.id, "windows", c.deadWindows)
	}
}

// quarantineLocked puts a retired container back into the pending set, already
// given up on. Caller holds mu.
//
// The cgroup is still listed, so a merely dropped one would be rediscovered,
// resolved and reopened by the next pass. Here it is retried once per
// abandonRetryEvery. The pending cap is not consulted, since refusing the entry
// would restart that churn; the overshoot is bounded by maxContainers.
func (s *Sampler) quarantineLocked(c *container) {
	now := s.now()
	s.pending[c.id] = &pendingContainer{
		cgroupRef: c.cgroupRef,
		firstFail: now, lastTry: now, nextTry: now.Add(abandonRetryEvery), gaveUp: true,
		unreadable: true,
	}
}

// measured renders one signal's window without the hold: a distribution of at
// least two samples, or nothing.
func measured(w *window) signalOut {
	if w.n < 2 {
		return signalOut{}
	}
	return signalOut{emit: true, stats: w.stats(), samples: int64(w.n)}
}

// finish renders one signal's window, applying the sparse-window hold.
//
// Fewer than two samples are not a distribution, so the last one measured is
// re-emitted instead, for at most maxHeldWindows windows, and nothing after that.
// The rule is per signal because CPU runs one sample behind memory: a rate needs
// two readings.
//
// A held window carries no marker beyond its sample count. An attribute would
// change the series identity and break the join to the cadvisor series.
// obs.CgroupHeldWindows counts holds and expiries.
func (s *Sampler) finish(w *window, h *held) signalOut {
	if out := measured(w); out.emit {
		*h = held{ok: true, stats: out.stats}
		return out
	}
	if !h.ok {
		return signalOut{}
	}
	if h.n >= maxHeldWindows {
		// Cleared, so that expiry is counted once and a later real window starts a
		// fresh hold budget.
		*h = held{}
		s.c.heldExpired.Inc()
		return signalOut{}
	}
	h.n++
	s.c.heldWindows.Inc()
	// samples is this window's count, not the held one's; see signalOut.
	return signalOut{emit: true, stats: h.stats, samples: int64(w.n)}
}

// export snapshots, rebuilds every identity and sends one window.
func (s *Sampler) export(ctx context.Context, exp Exporter) error {
	_, err := s.exportWindow(ctx, exp)
	return err
}

// exportWindow is export, also reporting whether a payload was offered to the
// exporter at all.
func (s *Sampler) exportWindow(ctx context.Context, exp Exporter) (sent bool, err error) {
	select {
	case s.exportSem <- struct{}{}:
	case <-ctx.Done():
		// The holder is already shipping the window; do not spend the caller's
		// shutdown budget waiting for it.
		return false, ctx.Err()
	}
	defer func() { <-s.exportSem }()

	snap := s.snapshot()
	if len(snap) == 0 {
		return false, nil
	}
	md := s.build(ctx, snap, s.now())
	if md.DataPointCount() == 0 {
		return false, nil
	}
	if err := exp.ExportMetrics(ctx, md); err != nil {
		s.c.droppedExport.Add(float64(md.ResourceMetrics().Len()))
		return true, err
	}
	return true, nil
}

// FinalExport ships the last window. ctx carries the caller's shutdown budget and
// must be detached with WithoutCancel, not a bare Background: the otlpexport
// ownership and transform handoff markers travel on it.
//
// It is safe to call while Run is still going (exportSem); a bounded shutdown join
// can time out.
func (s *Sampler) FinalExport(ctx context.Context, exp Exporter) error {
	return s.export(ctx, exp)
}

// build rebuilds each container's identity and renders one ResourceMetrics per
// container that still has one. Never call it on the sampler goroutine or under mu:
// an identity lookup can block.
func (s *Sampler) build(ctx context.Context, snap []windowPair, now time.Time) pmetric.Metrics {
	md := pmetric.NewMetrics()
	ts := pcommon.NewTimestampFromTime(now)
	rctx, cancel := context.WithTimeout(ctx, s.exportBudget)
	defer cancel()
	for i := range snap {
		w := &snap[i]
		res := pcommon.NewResource()
		if !s.resolveExport(rctx, res, w) {
			continue
		}
		rm := md.ResourceMetrics().AppendEmpty()
		res.MoveTo(rm.Resource())
		sm := rm.ScopeMetrics().AppendEmpty()
		sm.Scope().SetName(scopeName)
		sm.Scope().SetVersion(obs.ScopeVersion)
		putSignal(sm, &cpuGauges, w.cpu, ts)
		putSignal(sm, &memGauges, w.mem, ts)
	}
	return md
}

// resolveExport rebuilds one container's resource, reporting whether it may be
// exported. In the steady state the resolver answers from the one-minute cache the
// cadvisor scrape shares.
//
// A container that does not resolve, or whose lookup the pass deadline cut short,
// is not exported and its window is counted as lost. answered is ignored: it only
// governs the retry cadence of pending cgroups.
func (s *Sampler) resolveExport(ctx context.Context, res pcommon.Resource, w *windowPair) bool {
	ok, _ := s.resolver.FillContainerResource(ctx, res, w.id, w.podUID)
	if !ok {
		s.c.droppedUnresolved.Inc()
		s.c.unresolvedExport.Inc()
		return false
	}
	return true
}

// putSignal renders one signal's gauges, or none for a signal that measured
// nothing. specs and signalOut.values pair by position.
func putSignal(sm pmetric.ScopeMetrics, specs *[gaugesPerSignal]gaugeSpec, o signalOut, ts pcommon.Timestamp) {
	if !o.emit {
		return
	}
	vals := o.values()
	for i := range specs {
		putGauge(sm, &specs[i], vals[i], ts)
	}
}

func putGauge(sm pmetric.ScopeMetrics, g *gaugeSpec, v float64, ts pcommon.Timestamp) {
	m := sm.Metrics().AppendEmpty()
	m.SetName(g.name)
	m.SetDescription(g.desc)
	if g.unit != "" {
		m.SetUnit(g.unit)
	}
	dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(ts)
	dp.SetDoubleValue(v)
}
