// SPDX-License-Identifier: MIT

package tailer

// Batch building and export: grouping records into OTLP payloads and committing
// or rewinding their offsets.

import (
	"context"
	"maps"
	"path/filepath"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// logGrouper places records into ResourceLogs/ScopeLogs by file and line-derived
// attributes. plain is the case without any, which needs no key formatting.
type logGrouper struct {
	ld     plog.Logs
	plain  map[*file]group
	scopes map[scopeKey]group
}

// group is one destination. It carries the resource because a log-derived
// metric must land on the same resource as the records it counts, line-lifted
// attributes included.
type group struct {
	sl  plog.ScopeLogs
	res pcommon.Map
}

// bindKey identifies one bound resource for the log-metrics cache. No scope: scope
// attributes never change the resource.
type bindKey struct {
	f   *file
	res string
}

type scopeKey struct {
	f          *file
	res, scope string
}

func (g *logGrouper) scope(f *file, resAttrs, scopeAttrs []logattrs.Attr) group {
	return g.scopeKeyed(f, logattrs.Key(resAttrs), resAttrs, scopeAttrs)
}

// scopeKeyed is scope with resKey, which must be logattrs.Key(resAttrs), already
// computed: Key allocates and buildRecord needs it too.
func (g *logGrouper) scopeKeyed(f *file, resKey string, resAttrs, scopeAttrs []logattrs.Attr) group {
	if len(resAttrs) == 0 && len(scopeAttrs) == 0 {
		if gr, ok := g.plain[f]; ok {
			return gr
		}
		gr := g.newScope(f, nil, nil)
		g.plain[f] = gr
		return gr
	}
	key := scopeKey{f: f, res: resKey, scope: logattrs.Key(scopeAttrs)}
	if gr, ok := g.scopes[key]; ok {
		return gr
	}
	gr := g.newScope(f, resAttrs, scopeAttrs)
	g.scopes[key] = gr
	return gr
}

// ScopeName is the instrumentation scope stamped on every record the tailer
// exports. Wire-visible: changing it splits log streams in backends that group
// on it. Exported for the -test-config harness.
const ScopeName = "github.com/JohanLindvall/kubescrape/agent/tailer"

func (g *logGrouper) newScope(f *file, resAttrs, scopeAttrs []logattrs.Attr) group {
	rl := g.ld.ResourceLogs().AppendEmpty()
	f.resource.CopyTo(rl.Resource())
	logattrs.Put(rl.Resource().Attributes(), resAttrs)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName(ScopeName)
	sl.Scope().SetVersion(obs.ScopeVersion)
	logattrs.Put(sl.Scope().Attributes(), scopeAttrs)
	return group{sl: sl, res: rl.Resource().Attributes()}
}

// recordBuilder turns batch entries into grouped OTLP records. It is the chain's
// Producer through methods, because a closure per record would allocate.
type recordBuilder struct {
	t     *Tailer
	g     *logGrouper
	now   pcommon.Timestamp
	chain *logchain.Chain[bindKey]
	kept  int

	// e and ext are the current entry, re-pointed before each Emit.
	e   entry
	ext logattrs.Result
	// parsedSev is the parse hook's severity for the current entry, applied in Stamp
	// so that enrichment and rules see it.
	parsedSev string
	// materialised records that a group was created before the rules ran, so the
	// flush must prune.
	materialised bool
	// gr is the current entry's group when buildRecord already resolved it
	// (haveGr, re-armed per record).
	gr     group
	haveGr bool
}

func (t *Tailer) newRecordBuilder(ld plog.Logs) *recordBuilder {
	// anyPodRules is O(files), so it is evaluated once per flush.
	return &recordBuilder{
		t:     t,
		g:     &logGrouper{ld: ld, plain: map[*file]group{}, scopes: map[scopeKey]group{}},
		now:   pcommon.NewTimestampFromTime(time.Now()),
		chain: logchain.NewChain[bindKey](t.cfg.Chain, t.cfg.Chain.Rules == nil && t.anyPodRules()),
	}
}

// Dest is the group the current record lands in. The chain calls it only for a
// kept record, so a rules drop materialises no group here.
func (b *recordBuilder) Dest() plog.LogRecordSlice {
	if b.haveGr {
		return b.gr.sl.LogRecords()
	}
	return b.g.scope(b.e.file, b.ext.Resource, b.ext.Scope).sl.LogRecords()
}

func (b *recordBuilder) Stamp(lr plog.LogRecord) {
	e := b.e
	if !e.time.IsZero() {
		// A zero time means the line carried none: leave Timestamp
		// unset, OTLP's "unknown", rather than stamp an absurd date.
		lr.SetTimestamp(pcommon.NewTimestampFromTime(e.time))
	}
	lr.SetObservedTimestamp(b.now)
	lr.Body().SetStr(e.body)
	if b.parsedSev != "" {
		lr.SetSeverityText(b.parsedSev)
	}
	if e.stream != "" {
		lr.Attributes().PutStr("log.iostream", e.stream)
	}
	if e.truncated {
		lr.Attributes().PutBool(logchain.AttrTruncated, true)
	}
	if e.match != "" {
		lr.Attributes().PutStr("log.multiline.match", e.match)
	}
	if b.t.cfg.FileAttributes {
		lr.Attributes().PutStr("log.file.name", filepath.Base(e.file.path))
		lr.Attributes().PutInt("log.file.position", e.start.off)
	}
}

// anyPodRules reports whether any tracked file carries annotation rules.
func (t *Tailer) anyPodRules() bool {
	for _, f := range t.files {
		if f.podRules != nil {
			return true
		}
	}
	return false
}

// buildRecord renders one batch entry through the shared chain.
func (t *Tailer) buildRecord(b *recordBuilder, e entry) {
	// Before anything rewrites the body: the observed identity is the entry as
	// the batch holds it.
	observed := e.file.alreadyObserved(e)
	b.parsedSev = ""
	if t.cfg.ParseLine != nil && e.file.source.parseScript {
		if p, ok := t.cfg.ParseLine(e.body); ok {
			if p.HasBody {
				e.body = p.Body
			}
			if p.TimeUnixNano > 0 {
				e.time = time.Unix(0, p.TimeUnixNano)
			}
			b.parsedSev = p.SeverityText
		}
	}
	// Before grouping: the lifted attributes decide where the record lands.
	body, ext := b.chain.Line(e.body, observed)
	e.body = body
	b.e, b.ext = e, ext
	// When the line lifts resource attributes, the metric must use the group's
	// resource and key, or two variants of one file share a bound resource. The
	// common path must not allocate.
	res, key := e.file.resource.Attributes(), bindKey{f: e.file}
	b.haveGr = false
	if len(ext.Resource) > 0 {
		rk := logattrs.Key(ext.Resource)
		b.gr, b.haveGr = b.g.scopeKeyed(e.file, rk, ext.Resource, ext.Scope), true
		res, key = b.gr.res, bindKey{f: e.file, res: rk}
		b.materialised = true
	}
	if b.chain.Emit(b, logchain.Input[bindKey]{
		Body:     body,
		Lifted:   ext,
		Resource: res,
		BoundKey: key,
		PodRules: e.file.podRules,
		Observed: observed,
	}) {
		b.kept++
	}
}

// proposeCandidates folds one entry's end into the per-segment commit candidates.
// Segments the entry traversed are proposed through their recorded end, but only
// when fed: a budget-cut replay leaves part of one unread, and committing it would
// lose those lines. Test segment.fed, not segmentsFed, which is false during every
// mid-replay flush: the claim is never offered again, so the segment could not
// retire.
func proposeCandidates(cands map[*file]map[int]int64, e entry) {
	c := cands[e.file]
	if c == nil {
		c = make(map[int]int64)
		cands[e.file] = c
	}
	if e.end.off > c[e.end.seg] {
		c[e.end.seg] = e.end.off
	}
	if e.start.seg != e.end.seg {
		for _, sg := range e.file.segments {
			if sg.id >= e.start.seg && sg.id < e.end.seg && sg.fed && sg.to > c[sg.id] {
				c[sg.id] = sg.to
			}
		}
	}
}

// maybeFlush ships the batch once it has reached Config.BatchSize, and reports
// whether that flush failed and rewound f. The caller must then stop its read loop,
// which would only re-feed the same bytes to a failing exporter.
func (t *Tailer) maybeFlush(ctx context.Context, f *file) bool {
	if len(t.batch) < t.cfg.BatchSize {
		return false
	}
	gen := f.rewindGen
	t.flush(ctx)
	return f.rewindGen != gen
}

func (t *Tailer) flush(ctx context.Context) {
	if len(t.batch) == 0 {
		t.lastFlush = time.Now()
		return
	}
	ld := plog.NewLogs()
	b := t.newRecordBuilder(ld)
	cands := make(map[*file]map[int]int64)
	for _, e := range t.batch {
		t.buildRecord(b, e)
		proposeCandidates(cands, e)
	}
	if b.materialised {
		logchain.Prune(ld)
	}
	kept := b.kept

	// Clamp to the watermark: a newer segment commits nothing yet, the same one
	// clamps to its offset, older ones are unconstrained.
	highs := make(map[*file]map[int]int64, len(cands))
	for f, c := range cands {
		for seg, off := range f.exportedHighs {
			if off > c[seg] {
				c[seg] = off
			}
		}
		// Before the clamp rewrites c in place.
		highs[f] = maps.Clone(c)
		if wm, buffered := f.watermark(); buffered {
			for seg, off := range c {
				switch {
				case wm.seg < seg:
					delete(c, seg)
				case wm.seg == seg && wm.off < off:
					c[seg] = wm.off
				}
			}
		}
	}

	inf := &batchInfo{
		kept:  kept,
		cands: cands, highs: highs,
	}
	// Swap rather than copy: callers append to t.batch once flush returns, while
	// file.observe still needs the entries.
	t.flushed, t.batch = t.batch, t.flushed[:0]
	t.lastFlush = time.Now()
	// An all-dropped batch has nothing to send but its offsets still commit.
	var err error
	transformDropped := 0
	if kept > 0 {
		// Once per batch, before the retry loop. A script error rewinds, so the
		// re-read runs the possibly reloaded program.
		if t.cfg.Transform != nil {
			transformDropped, err = t.cfg.Transform(ld)
		}
		if err == nil {
			// The offsets commit for the transform's drops too.
			inf.kept = ld.LogRecordCount()
			if inf.kept > 0 {
				err = t.exportWithRetry(ctx, ld)
			}
		}
	}
	// Count the script's drops only when the batch settles: a re-read drops the
	// same records again.
	switch {
	case err == nil:
		t.commitBatch(inf)
		countTransformDropped(transformDropped)
	case otlpexport.IsPermanent(err):
		// Retrying a definitive rejection would wedge the file at its committed
		// offset forever, and pin its fd.
		t.log.Error("dropping a permanently rejected log batch and advancing",
			"records", inf.kept, "error", err)
		obs.LogPermanentDropped.Add(float64(inf.kept))
		// Not commitBatch: these records were never exported. Nor does
		// obs.LogExportFailures move: nothing was rewound.
		t.advanceBatch(inf)
		countTransformDropped(transformDropped)
	default:
		t.failBatch(inf, err)
	}
	// After the outcome, because reReadable reads the frontiers just moved.
	for f := range inf.cands {
		f.pruneObserved()
	}
	for i := range t.flushed {
		t.flushed[i].file.observe(&t.flushed[i])
	}
	// Unpin the bodies and files.
	clear(t.flushed)
}

func countTransformDropped(n int) {
	if n > 0 {
		obs.TransformDropped.WithLabelValues("logs").Add(float64(n))
	}
}

// exportWithRetry sends one batch with bounded retries. route.Reoffer tells the
// router that a failed batch is sent again next sweep, so it need not spool a copy
// per attempt.
func (t *Tailer) exportWithRetry(ctx context.Context, ld plog.Logs) error {
	ctx = route.Reoffer(ctx)
	return otlpexport.Retry(ctx, 3, t.retryBackoff, func() error {
		return t.cfg.Exporter.ExportLogs(ctx, ld)
	})
}

type batchInfo struct {
	kept int
	// cands maps each file to its per-segment commit candidates, clamped to the
	// watermark. A segment id that no longer resolves commits nothing.
	cands map[*file]map[int]int64
	// highs is the same before the clamp: what could commit once nothing is
	// buffered (see file.exportedHighs).
	highs map[*file]map[int]int64
}

// commitBatch counts a delivered batch and advances its offsets.
func (t *Tailer) commitBatch(inf *batchInfo) {
	obs.LogEntries.Add(float64(inf.kept))
	if t.exportOutage.Failing() {
		failures, lasted, _ := t.exportOutage.Recover(time.Now())
		t.log.Info("log export recovered", "failures", failures, "outage", lasted)
	}
	t.advanceBatch(inf)
}

// advanceBatch moves a settled batch's offsets without counting its records as
// exported, and retires segments whose whole range is committed.
func (t *Tailer) advanceBatch(inf *batchInfo) {
	for f, c := range inf.cands {
		for seg, off := range c {
			if seg == f.tail {
				if off > f.committed {
					f.committed = off
				}
				continue
			}
			if s := f.segmentByID(seg); s != nil && off > s.committed {
				s.committed = off
				// to < 0 is open-ended. Without this check the first commit would
				// retire the segment and lose the rest of its range.
				if s.to >= 0 && s.committed >= s.to {
					f.retire(s)
				}
			}
		}
		// Withheld positions are offered again by a later flush.
		f.exportedHighs = nil
		for seg, off := range inf.highs[f] {
			// Drop dead ids, or they would be re-offered forever.
			if committed, ok := f.committedIn(seg); ok && off > committed {
				if f.exportedHighs == nil {
					f.exportedHighs = make(map[int]int64, 1)
				}
				f.exportedHighs[seg] = off
			}
		}
		// This commit may have covered the last fed line ahead of skipped bytes.
		// On a quiet file nothing else would move committed past them.
		f.absorbSkipped()
	}
}

// failBatch rewinds a failed batch's files to their committed offsets, to be
// re-read.
func (t *Tailer) failBatch(inf *batchInfo, err error) {
	obs.LogExportFailures.Inc()
	// An outage fails every flush, so log its first failure and throttled repeats.
	now := time.Now()
	switch first, loud := t.exportOutage.Fail(now, exportWarnEvery); {
	case first:
		t.log.Error("exporting logs failed, rewinding", "records", inf.kept, "error", err,
			"files", len(inf.cands))
	case loud:
		t.log.Error("exporting logs is still failing, rewinding", "records", inf.kept, "error", err,
			"files", len(inf.cands), "failures", t.exportOutage.Failures(),
			"outage", t.exportOutage.Lasted(now))
	}
	for f := range inf.cands {
		t.rewind(f)
	}
}
