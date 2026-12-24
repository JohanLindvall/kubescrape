// SPDX-License-Identifier: MIT

package metrics

import (
	"iter"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/haste/xxh3"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

const leLabel = "le"

// drops counts the observations one store REFUSED. Every rejection must bump one of
// these or the series' own cappedDrops, since the log lines are throttled. They are
// per store so that two stores in one process do not merge their counts.
type drops struct {
	nan      atomic.Uint64
	negative atomic.Uint64
	retained atomic.Uint64
}

// NaN counts observations rejected as not finite: NaN or +/-Inf.
func (d *drops) NaN() uint64 { return d.nan.Load() }

// Negative counts observations rejected as negative on a monotonic series; see
// series.refuseNegative.
func (d *drops) Negative() uint64 { return d.negative.Load() }

// Retained counts undelivered samples that were lost: evicted from the full
// re-offer buffer, or in a chunk the collector rejected permanently.
func (d *drops) Retained() uint64 { return d.retained.Load() }

func (d *drops) addRetained(n uint64) { d.retained.Add(n) }

// seriesKind selects how observations accumulate and how the series exports.
type seriesKind int

const (
	kindCounter   seriesKind = iota // monotonic sum
	kindGauge                       // last value wins
	kindHistogram                   // bucketed distribution
	kindSummary                     // running sum + count
)

// seriesRole names which product owns a series, for the refusal lines only. A
// log-derived refusal points at a rule and a published counter; a self-metric one is
// a bug in this repo, its count unpublished.
type seriesRole uint8

const (
	// roleLogMetric is the DynamicMetricSet's.
	roleLogMetric seriesRole = iota
	// roleSelfMetric is the Registry's.
	roleSelfMetric
)

func (r seriesRole) what() string {
	if r == roleSelfMetric {
		return "self-metric"
	}
	return "log-metric"
}

// dropNote is the remedy a refused non-finite value carries, naming where the
// running total is published, if anywhere.
func (r seriesRole) dropNote() string {
	if r == roleSelfMetric {
		return "this is one of this process's OWN metrics, so the value came from code in kubescrape rather than from a logMetrics rule; " +
			"the running total is process-local and deliberately unpublished (a registry has no cardinality cap and its label sets come from code)"
	}
	return "check the rule's value/valueRegexp against the lines it matches; the running total is kubescrape_log_metrics_dropped_nan_total"
}

// negativeNote is dropNote for the negative-value refusal.
func (r seriesRole) negativeNote() string {
	if r == roleSelfMetric {
		return "this is one of this process's OWN metrics: a counter or summary here must never be given a negative value (see RegCounter.Add), so this is a bug in kubescrape and not a configuration error; " +
			"the running total is process-local and deliberately unpublished"
	}
	return "a signed quantity belongs on type: gauge (action: add/sub, or a min/max/avg/sum window) or on type: histogram with bounds covering it; " +
		"the running total is kubescrape_log_metrics_dropped_negative_total"
}

// gaugeAction selects how a gauge folds each observation; other kinds always
// accumulate.
type gaugeAction int

const (
	actionSet gaugeAction = iota // gauge = value (default)
	actionInc                    // gauge += 1
	actionDec                    // gauge -= 1
	actionAdd                    // gauge += value
	actionSub                    // gauge -= value
	// The following aggregate values over a window: the aggregate is emitted on
	// every export and kept while no new value arrives; the next value after an
	// export starts a fresh window. actionMin must stay first of this group
	// (aggregating() tests action >= actionMin). The set is deliberately closed:
	// anything derivable from these belongs in backend recording rules.
	actionMin   // window minimum (value)
	actionMax   // window maximum (value)
	actionAvg   // window mean (value = running sum, count = n)
	actionSum   // window total (value = running sum)
	actionCount // number of matching lines in the window (count; value ignored)
)

// aggregating reports whether the series is a windowed-aggregation gauge.
func (s *series) aggregating() bool { return s.kind == kindGauge && s.action >= actionMin }

// aggregateValue renders a window's stored state into the value to emit.
func (s *series) aggregateValue(samp *sample) float64 {
	n := float64(samp.count)
	switch s.action {
	case actionAvg:
		if samp.count > 0 {
			return samp.value / n
		}
		return 0
	case actionCount:
		return n
	default: // min, max, sum
		return samp.value
	}
}

// sample is one (resource, label combination) live value, both serialized via
// labels.String.
type sample struct {
	value    float64
	labels   string
	resource string
	count    uint64
	// counts is a histogram's CUMULATIVE count per finite bound (series.bounds);
	// +Inf is value/count. One sample per label set, not per bucket, so that a
	// family cannot be partially admitted and maxCardinality counts label sets.
	// Nil for other kinds.
	counts []uint64
	// start is the epoch second this stream began accumulating (streamStart), or a
	// gauge's last idle reset. It becomes StartTimeUnixNano.
	//
	// It must not be the export time: start == time encodes a RESET, so
	// cumulative-to-delta consumers would report the whole total as each
	// interval's delta, and Google Cloud rejects the point.
	start   int64
	initial bool
	// sealed marks an aggregation window as already emitted; the next observed
	// value starts a fresh one.
	sealed bool
	// final is set only on an EMITTED copy: the store no longer holds this value,
	// or, for a window's first emission, the next observation replaces it. A failed
	// export must retain final samples (DynamicMetricSet.retain); any other is
	// re-read from the store.
	final bool

	// key is the FULL 128-bit identity, compared by find and used by rearm to
	// locate the live sample of an emitted copy.
	key xxh3.Uint128
}

type expiringSample struct {
	sample
	when int64 // epoch seconds of the last observation
	// exported reports whether the CURRENT value has reached an export. maxAge may
	// be shorter than the export interval, so snapshot must emit an unexported
	// value before going quiet on it. A failed export clears it (rearm).
	exported bool
	// endedAt is the first whole epoch second AFTER the newest point emitted from this
	// sample. Deleting the sample folds it into series.endedAt.
	endedAt int64

	// next chains the samples whose keys share a low half (see sample.key).
	next *expiringSample
}

// series holds the live values of one metric, each expiring after inactivity and
// capped in number.
type series struct {
	mu sync.Mutex
	// db is the live samples, bucketed by the LOW HALF of the 128-bit key because
	// Go's map[uint64] probe is much faster than a 16-byte key's. The full key is
	// compared on every hit and collisions are chained, so none merges or drops
	// a series. len(db) is therefore not the series count; count is.
	//
	// The key includes the resource, so one rule matching N pods shares one
	// maxSize pool between them. Do not drop the resource from it: every entry
	// retains a serialized resource, and the cap would no longer bound memory.
	db    map[uint64]*expiringSample
	count int
	// cappedDrops counts observations REFUSED at the cardinality cap. Per series, so
	// that refusals share no lock across a set. Atomic because
	// DroppedCappedByMetric reads it without mu.
	cappedDrops atomic.Uint64
	name        string
	desc        string
	kind        seriesKind
	role        seriesRole
	// refuseNegative is set for the kinds exported as MONOTONIC (counter, summary):
	// a decrease on an unchanged start timestamp is an undeclared counter reset to
	// rate(). A gauge may be negative, and so may a histogram, whose bounds the
	// operator may have set to cover signed values.
	refuseNegative bool

	// drops is the owning store's refusal counters, never nil.
	drops *drops
	// now is the clock, in epoch seconds; nil takes the package's coarse clock.
	now func() int64

	action     gaugeAction // gauge fold mode; ignored for other kinds
	maxSize    int         // cap on count
	expiration int64       // seconds of inactivity before a combination expires
	lastWarn   int64       // epoch second of the last cardinality warning (see hourly)
	// lastNonFinite and lastNegative throttle their own notices (see hourly).
	lastNonFinite int64
	lastNegative  int64
	// log is the logger for refusal lines; nil means slog.Default() AT THE CALL.
	// Never resolve it at construction: Registry series are built at package init,
	// before main installs its handler.
	log *slog.Logger

	// created is the epoch second this series was built. It floors a counter's
	// declared start (counterBaselineSeconds).
	created int64
	// endedAt is the latest endedAt of any deleted sample, and floors the start of every
	// stream admitted afterwards (streamStart). One value for the whole series: one per
	// deleted label set would escape the cap that bounds db.
	endedAt int64

	// bounds are a histogram's FINITE bucket bounds, nil for other kinds.
	bounds []float64
}

// seriesSpec configures a new series.
type seriesSpec struct {
	name, desc string
	kind       seriesKind
	// role selects the refusal lines' vocabulary. roleLogMetric is the zero value,
	// so only the Registry can forget it.
	role       seriesRole
	action     gaugeAction
	maxSize    int
	expiration time.Duration
	buckets    []float64
	log        *slog.Logger
	// drops is the owning store's refusal counters; nil gets a private set.
	drops *drops
	// now overrides the coarse clock.
	now func() int64
}

var defaultBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// expirationSeconds is the stored form of a configured maxAge, rounded UP so that a
// sub-second window does not become "expire on every export".
func expirationSeconds(d time.Duration) int64 { return int64(math.Ceil(d.Seconds())) }

func newSeries(spec seriesSpec) *series {
	dr := spec.drops
	if dr == nil {
		dr = &drops{}
	}
	if spec.now == nil {
		startEpochClock()
	}
	s := &series{
		db:             make(map[uint64]*expiringSample),
		drops:          dr,
		now:            spec.now,
		name:           spec.name,
		desc:           spec.desc,
		kind:           spec.kind,
		role:           spec.role,
		refuseNegative: spec.kind == kindCounter || spec.kind == kindSummary,
		action:         spec.action,
		maxSize:        spec.maxSize,
		expiration:     expirationSeconds(spec.expiration),
		log:            spec.log,
	}
	s.created = s.epoch()
	if spec.kind == kindHistogram {
		s.bounds = slices.Clone(effectiveBuckets(spec.buckets))
	}
	return s
}

// logger resolves slog.Default() at the call; see series.log.
func (s *series) logger() *slog.Logger {
	if s.log != nil {
		return s.log
	}
	return slog.Default()
}

// effectiveBuckets is the bounds a histogram gets: defaultBuckets when none are
// configured.
func effectiveBuckets(b []float64) []float64 {
	if len(b) == 0 {
		return defaultBuckets
	}
	return b
}

// sameBuckets reports whether registering this kind with these bounds would produce
// the buckets this series already has.
func (s *series) sameBuckets(kind seriesKind, buckets []float64) bool {
	if kind != kindHistogram {
		return true
	}
	return slices.Equal(s.bounds, effectiveBuckets(buckets))
}

// epoch reads the series' clock.
func (s *series) epoch() int64 {
	if s.now != nil {
		return s.now()
	}
	return coarseEpoch()
}

// refusalOrigin says where a refused value came from, for the line's remedy.
type refusalOrigin uint8

const (
	// originFeed is a logMetrics rule, or code for a Registry series.
	originFeed refusalOrigin = iota
	// originScript is a transform script's emit_metric (EmitDirect).
	originScript
)

// refuse reports whether value must not be admitted, counting it and naming the
// reason at most hourly. It is the ONE value guard for every observe door.
//
// -Inf is reported as non-finite, the sharper diagnosis, so that test comes first.
func (s *series) refuse(value float64, from refusalOrigin) bool {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		// Inf too: ParseFloat accepts it from a log line, and a single one pins a
		// sum at Inf for the whole maxAge.
		s.noteRefused(&s.drops.nan, &s.lastNonFinite, value, "non-finite",
			"the value is NaN or Inf, which would poison every aggregate this metric feeds",
			s.dropNote(from))
		return true
	}
	if value < 0 && s.refuseNegative {
		// Warn: nothing downstream could detect the undeclared counter reset.
		s.noteRefused(&s.drops.negative, &s.lastNegative, value, "negative",
			"this metric exports a MONOTONIC sum, and folding a decrease into it on an unchanged start timestamp is a counter reset that rate() would read as one and add on top of everything already counted",
			s.negativeNote(from))
		return true
	}
	return false
}

// dropNote is the remedy a refused non-finite value carries.
func (s *series) dropNote(from refusalOrigin) string {
	if from == originScript {
		return "the value was passed to a transform script's emit_metric(...), not extracted by a rule, so check what the script computes for this metric; " +
			"the running total is kubescrape_log_metrics_dropped_nan_total"
	}
	return s.role.dropNote()
}

func (s *series) negativeNote(from refusalOrigin) string {
	if from == originScript {
		return "the value was passed to a transform script's emit_metric(...), not extracted by a rule; a signed quantity belongs on a metric declared " +
			"type: gauge or type: histogram with bounds covering it; the running total is kubescrape_log_metrics_dropped_negative_total"
	}
	return s.role.negativeNote()
}

// observe records value for the given data-point labels, resource and extra resource
// labels, which together identify the series. The per-line path uses observeFold,
// which keys the same series from a resource resolved once.
func (s *series) observe(lbls labels, value float64, resAccum xxh3.Uint128, res pcommon.Map, resLabels labels) {
	s.observeFold(lbls, value, resourceFold{res: res, accum: resAccum}, resLabels)
}

// observeFold is observe against a resource whose derivations the caller resolved
// once (Bind).
func (s *series) observeFold(lbls labels, value float64, res resourceFold, resLabels labels) {
	if s.refuse(value, originFeed) {
		return
	}
	now := s.epoch()
	// A histogram's caller-supplied "le" is refused at the doors it can arrive
	// through (rejectHistogramLe, EmitDirect), not here.
	base := lbls.hashAccum()
	rk := res.accum
	if len(resLabels) > 0 {
		// A resource label can override a resource key, whose hash must then be
		// cancelled out.
		rk = xor128(rk, resLabelsAccum(res.identity(), resLabels))
	}
	base = xor128(base, rk)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordSingle(mixHash(base), value, lbls, now, res.res, resLabels)
}

// observePreHashed is the registry fast path, for a fixed label set whose hash was
// computed at construction.
func (s *series) observePreHashed(lbls labels, hash xxh3.Uint128, value float64, res pcommon.Map) {
	if s.refuse(value, originFeed) {
		return
	}
	now := s.epoch()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordSingle(hash, value, lbls, now, res, nil)
}

// recordSingle folds one observation into its sample, admitting it on first sight.
// The caller holds s.mu.
func (s *series) recordSingle(hash xxh3.Uint128, value float64, lbls labels, now int64, res pcommon.Map, resLabels labels) {
	samp := s.find(hash)
	if samp == nil {
		samp = s.admit(hash, lbls, now, res, resLabels)
		if samp == nil {
			return
		}
	}
	s.record(samp, value)
	samp.when = now
}

// materialize admits the sample for a fixed label set at ZERO, without an
// observation, so that "never happened" differs from "does not exist". Idempotent.
// For the Registry only: a log-derived series nothing has observed must not exist.
func (s *series) materialize(lbls labels, hash xxh3.Uint128) {
	now := s.epoch()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.find(hash) != nil {
		return
	}
	s.admit(hash, lbls, now, emptyResource, nil)
}

// admit inserts a new sample for an unseen label combination, or returns nil when
// the cardinality cap is reached. The caller holds s.mu.
func (s *series) admit(hash xxh3.Uint128, lbls labels, now int64, res pcommon.Map, resLabels labels) *expiringSample {
	if s.maxSize > 0 && s.count >= s.maxSize {
		s.warnCapped(lbls, now, res, resLabels)
		return nil
	}
	samp := &expiringSample{
		sample: sample{labels: lbls.String(), resource: resourceString(res, resLabels), initial: true, start: s.streamStart(now)},
		when:   now,
	}
	if s.kind == kindHistogram {
		samp.counts = make([]uint64, len(s.bounds))
	}
	s.link(samp, hash)
	return samp
}

// link inserts samp under its full key. The caller holds s.mu.
func (s *series) link(samp *expiringSample, hash xxh3.Uint128) {
	samp.key = hash
	samp.next = s.db[hash.Lo]
	s.db[hash.Lo] = samp
	s.count++
}

// find returns the sample with this exact 128-bit key, or nil.
func (s *series) find(hash xxh3.Uint128) *expiringSample {
	samp := s.db[hash.Lo]
	for samp != nil && samp.key != hash {
		samp = samp.next
	}
	return samp
}

// unlink removes samp from its bucket chain. The caller holds s.mu and must not use
// samp.next afterwards.
func (s *series) unlink(samp *expiringSample) {
	head := s.db[samp.key.Lo]
	if head == samp {
		if samp.next == nil {
			delete(s.db, samp.key.Lo)
		} else {
			s.db[samp.key.Lo] = samp.next
		}
	} else {
		for p := head; p != nil; p = p.next {
			if p.next == samp {
				p.next = samp.next
				break
			}
		}
	}
	samp.next = nil
	s.count--
}

// all iterates every live sample. For cold paths; observing uses find.
func (s *series) all() iter.Seq[*expiringSample] {
	return func(yield func(*expiringSample) bool) {
		for _, head := range s.db {
			// Read next BEFORE the yield: snapshot unlinks the sample it is given,
			// which clears its next pointer.
			for samp := head; samp != nil; {
				next := samp.next
				if !yield(samp) {
					return
				}
				samp = next
			}
		}
	}
}

// counterBaselineSeconds backdates a COUNTER's declared start so that the synthetic
// zeros renderNumber emits one and two minutes before the first value fall strictly
// after it; a point at its own start encodes a reset.
//
// streamStart floors it at the series' construction. Otherwise, after a restart, the
// zeros would land before the old process's last samples of the same series: refused
// as out of order, or stored as a fake reset that increase() counts twice. For the same
// reason it floors every kind at endedAt, after the last points of deleted streams.
const counterBaselineSeconds = 3 * 60

// streamStart is the start stamp of a stream admitted at now.
func (s *series) streamStart(now int64) int64 {
	start := now
	if s.kind == kindCounter {
		start = max(now-counterBaselineSeconds, s.created)
	}
	return max(start, s.endedAt)
}

// warnCapped counts the refused observation and logs the cap at most hourly (caller
// holds the lock). The resource is on the line because the cap counts (resource,
// label set) pairs, so the pods matched may be what consumed it.
func (s *series) warnCapped(lbls labels, now int64, res pcommon.Map, resLabels labels) {
	s.cappedDrops.Add(1)
	if hourly(&s.lastWarn, now) {
		// Warn: the cap frees slots only through idleness, so the metric stays
		// blind to new series for maxAge plus the grace period.
		s.logger().Warn("max series count reached for log metric; further label combinations are refused until existing ones idle out",
			"metric", s.name, "labels", lbls.String(), "resource", resourceString(res, resLabels),
			"series", s.count, "maxSeries", s.maxSize)
	}
}

// hourly reports whether a refusal line throttled on *last may be written at now, and
// claims the hour when it may (caller holds mu). Each line has its own stamp,
// because the conditions co-occur and one must not silence another.
//
// Not logdedupe.Throttle: the stamp is in epoch seconds and guarded by mu, like the
// other stamps here.
func hourly(last *int64, now int64) bool {
	if now-*last < 3600 {
		return false
	}
	*last = now
	return true
}

// noteRefused counts a refused observation on n and names the metric at most hourly
// (throttled on *last). The caller must not hold mu. dropped is the owning store's
// total, not this metric's.
func (s *series) noteRefused(n *atomic.Uint64, last *int64, value float64, adjective, why, note string) {
	n.Add(1)
	now := s.epoch()
	s.mu.Lock()
	warn := hourly(last, now)
	s.mu.Unlock()
	if !warn {
		return
	}
	s.logger().Warn("dropping a "+adjective+" "+s.role.what()+" observation; "+why,
		"metric", s.name, "value", strconv.FormatFloat(value, 'g', -1, 64),
		"dropped", n.Load(), "note", note)
}

// record folds one observation into a sample. The caller holds s.mu.
func (s *series) record(samp *expiringSample, value float64) {
	samp.exported = false // an export must carry it before it may be reset
	if s.aggregating() {
		// A brand-new sample, or the first value after an emit, starts a fresh
		// window; the rest fold in.
		if samp.sealed || samp.count == 0 {
			samp.sealed = false
			samp.value = value
			samp.count = 1
			return
		}
		switch s.action {
		case actionMin:
			if value < samp.value {
				samp.value = value
			}
		case actionMax:
			if value > samp.value {
				samp.value = value
			}
		case actionAvg, actionSum:
			samp.value += value
		case actionCount:
		}
		samp.count++
		return
	}
	if s.kind == kindGauge {
		switch s.action {
		case actionInc:
			samp.value++
		case actionDec:
			samp.value--
		case actionAdd:
			samp.value += value
		case actionSub:
			samp.value -= value
		default:
			samp.value = value
		}
		samp.count++
		return
	}
	samp.value += value
	samp.count++
	if s.kind == kindHistogram {
		for i, bound := range s.bounds {
			if value <= bound {
				samp.counts[i]++
			}
		}
	}
}

// emit copies a sample out. A histogram's counts must be cloned: the live array keeps
// counting after s.mu is released, and retention holds samples across exports.
func (samp *expiringSample) emit() sample {
	out := samp.sample
	if out.counts != nil {
		out.counts = slices.Clone(out.counts)
	}
	return out
}

// emitFinal is emit for a value the store is about to stop holding (sample.final).
func (samp *expiringSample) emitFinal() sample {
	out := samp.emit()
	out.final = true
	return out
}

// snapshot returns the live samples, for an export that stamps their points at ts. A
// combination idle past its expiration stops being exported and is deleted after four
// more minutes; a GAUGE is also zeroed when it goes idle.
func (s *series) snapshot(ts time.Time) []sample {
	now := s.epoch()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]sample, 0, s.count)
	add := func(samp *expiringSample, emit sample) {
		samp.endedAt = ts.Unix() + 1
		// Also when the start, and with it the baseline, is omitted: a zero after this
		// value would read as a counter reset.
		samp.initial = false
		out = append(out, emit)
	}
	for samp := range s.all() {
		idle := now - samp.when - s.expiration
		if idle >= 4*60 {
			// Emit first if this value never reached an export: with an interval
			// longer than maxAge plus the grace, it would vanish unseen.
			if !samp.exported {
				emit := samp.emitFinal()
				if s.aggregating() {
					emit.value = s.aggregateValue(&samp.sample)
				}
				add(samp, emit)
			}
			s.endedAt = max(s.endedAt, samp.endedAt)
			s.unlink(samp)
			continue
		}
		if s.aggregating() {
			// Emit the aggregate even when idle. Marking it exported keeps the
			// grace delete above from emitting it a second time.
			emit := samp.sample
			emit.value = s.aggregateValue(&samp.sample)
			// Only a window's FIRST emission is final: the next observation
			// replaces it, and a failed export already retained it.
			emit.final = !samp.sealed
			add(samp, emit)
			samp.sealed = true
			samp.exported = true
			continue
		}
		if idle > 0 {
			// Stop exporting it, but emit a value no export has carried first.
			if s.kind != kindGauge {
				// A cumulative kind keeps its value, count and start. Backends that
				// ignore the start timestamp would read a zeroed counter as running
				// backwards, and undercount. Only the grace delete resets one.
				if !samp.exported {
					add(samp, samp.emit())
				}
				samp.exported = true
				continue
			}
			// Zeroed, so that a running (inc/dec/add/sub) gauge that re-appears
			// starts from nothing.
			if !samp.exported {
				add(samp, samp.emitFinal())
			}
			samp.count = 0
			samp.value = 0
			samp.start = now
			samp.exported = true
			continue
		}
		add(samp, samp.emit())
		samp.exported = true
	}
	return out
}

// rearm hands a FAILED export's claims back to the live samples it read: without
// clearing `exported`, a series that then goes quiet is never emitted.
//
// baseline also makes the baseline zeros due again. It must be false when any of the
// payload was delivered: a value of this series may have arrived, and zeros after it
// read as a counter reset.
//
// Final samples are not in the store; the caller retains them. An aggregating series
// needs nothing: its window's first emission is final, and clearing `exported` would
// have the grace delete emit the window twice.
func (s *series) rearm(samples []sample, baseline bool) {
	if s.aggregating() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range samples {
		if samples[i].final {
			continue
		}
		if e := s.find(samples[i].key); e != nil {
			e.exported = false
			if baseline && samples[i].initial {
				e.initial = true
			}
		}
	}
}
