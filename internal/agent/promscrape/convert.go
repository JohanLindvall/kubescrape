// SPDX-License-Identifier: MIT

package promscrape

import (
	"math"
	"slices"
	"strings"
)

// maxExemplarsPerPoint bounds the exemplars on one histogram data point.
const maxExemplarsPerPoint = 16

// maxFamilyAccBytes bounds the heap a converter retains while accumulating one
// histogram/summary family, whose size the target chooses: a 524 KiB gzipped
// body can hold ~900k label sets and OOM the agent.
//
// One converter lives per in-flight scrape, so the process-wide worst case is
// Config.Concurrency (plus two kubelet scrapes) times this. It must stay above
// a legitimate large family, e.g. 6000 series x 6 exemplar buckets at ~11 MB.
const maxFamilyAccBytes = 16 << 20

// maxAccPresize caps converter.bucketHint/quantHint. Presized capacity is not
// charged to the family budget, so a target alternating wide and narrow series
// could otherwise park unseen slack.
const maxAccPresize = 64

// The charge constants approximate retained HEAP, unlike pointOverheadBytes and
// its siblings, which estimate the OTLP encoding. Each errs high.
const (
	// accOverheadBytes is one accumulator's fixed cost: the histAcc/summAcc
	// struct, its map entry, its c.order entry and the headers of its slices.
	accOverheadBytes = 192
	// labelRetainBytes is one []Label element (two string headers); the label
	// TEXT is charged once, as part of the key fingerprint.
	labelRetainBytes = 32
	// One cumBucket / one quantileValue.
	bucketRetainBytes   = 16
	quantileRetainBytes = 16
	// One retained Exemplar beside its (separately charged) labels.
	exemplarRetainBytes = 64
)

// exemplarRetained is one deep-copied exemplar's charge, labels included: the
// line bound alone would let one accumulator hold megabytes of them.
func exemplarRetained(e *Exemplar) int {
	n := exemplarRetainBytes
	for _, l := range e.Labels {
		n += labelRetainBytes + len(l.Name) + len(l.Value)
	}
	return n
}

// converter turns the sample stream into OTLP points. Gauges and counters pass
// straight through; histogram and summary component series are accumulated per
// label set and emitted when the family ends, bounded by maxFamilyAccBytes.
type converter struct {
	b sink
	// emit is called after every data point, so the caller can flush a full
	// chunk. Checking only per parsed sample would let one flushing family
	// overshoot the batch limits without bound.
	emit   func() error
	family string
	hists  map[string]*histAcc
	summs  map[string]*summAcc
	order  []string // first-seen emit order of label sets in the family
	keyBuf []byte   // reused fingerprint buffer (labelKey)
	keyLbl []Label  // reused sort scratch (labelKey)
	// Last-seen memo for labelKey: every component series of a point carries
	// the same labels bar le/quantile. lastLbl holds the previous call's
	// filtered labels AS FED (pre-sort, to compare with the next call's),
	// lastAcc* the accumulator they resolved to. Invalidated by flushFamily.
	lastLbl     []Label
	lastExcept  string
	lastHistAcc *histAcc
	lastSummAcc *summAcc
	// Freed accumulators are recycled across families with their slices.
	histFree []*histAcc
	summFree []*summAcc
	// bucketHint and quantHint presize a new accumulator from the previous
	// label set's count, since a family's series normally share a layout.
	bucketHint, quantHint int
	// malformed counts component samples that cannot take part in their family;
	// the caller adds it to the parser's malformed count.
	malformed int
	// accBytes is what the current family's accumulators are charged. dropped
	// counts samples refused because that budget was spent; it is separate from
	// malformed because the refusal is ours, not a defect in the exposition.
	accBytes int
	dropped  int
}

type histAcc struct {
	labels    []Label // without le
	meta      metricMeta
	ts        int64
	buckets   []cumBucket
	sum       float64
	hasSum    bool
	count     uint64
	hasCount  bool
	exemplars []Exemplar // deep-copied
}

type cumBucket struct {
	le  float64
	cum uint64
}

type summAcc struct {
	labels    []Label // without quantile
	meta      metricMeta
	ts        int64
	quantiles []quantileValue
	sum       float64
	hasSum    bool
	count     uint64
	hasCount  bool
}

type quantileValue struct {
	q, v float64
}

// newConverter creates a converter feeding b. emit may be nil.
func newConverter(b sink, emit func() error) *converter {
	return &converter{
		b:     b,
		emit:  emit,
		hists: make(map[string]*histAcc),
		summs: make(map[string]*summAcc),
	}
}

// charge reserves n bytes of the family's budget, reporting whether it fit. A
// refusal spends nothing, so a large exemplar cannot starve later buckets.
func (c *converter) charge(n int) bool {
	if c.accBytes+n > maxFamilyAccBytes {
		return false
	}
	c.accBytes += n
	return true
}

func (c *converter) check() error {
	if c.emit == nil {
		return nil
	}
	return c.emit()
}

// add consumes one sample. Labels/exemplar are only valid during the call.
//
// It flushes on every family change, so interleaved families are emitted as
// one point per run and a repeated series becomes two points: accepted costs of
// holding only the current family. TestKnownDuplicateDataPointDivergences pins
// the shapes.
func (c *converter) add(s Sample) error {
	if s.Family != c.family {
		if err := c.flushFamily(); err != nil {
			return err
		}
		c.family = s.Family
	}
	switch s.Role {
	case RoleHistogramBucket:
		if s.Name == s.Family {
			// The bare family name, which no bucket series carries. Refused before
			// the le parse: with an `le` label it would fold in as a bucket and
			// rewrite a real label set's counts.
			c.malformed++
			return nil
		}
		le, ok := labelFloat(s.Labels, "le")
		if !ok {
			c.malformed++ // bucket without le
			return nil
		}
		cum, ok := countOf(s.Value)
		if !ok {
			c.malformed++
			return nil
		}
		acc := c.hist(s)
		if acc == nil || !c.charge(bucketRetainBytes) {
			// Over the family's budget. Counted here and not in hist/summ, so a
			// refusal is one drop. A histogram that loses buckets still emits a
			// valid point: its overflow bucket absorbs the difference.
			c.dropped++
			return nil
		}
		acc.buckets = append(acc.buckets, cumBucket{le: le, cum: cum})
		// A refused exemplar is not a refused sample.
		if s.Exemplar != nil && len(acc.exemplars) < maxExemplarsPerPoint && c.charge(exemplarRetained(s.Exemplar)) {
			acc.exemplars = append(acc.exemplars, copyExemplar(*s.Exemplar))
		}
	case RoleHistogramSum:
		acc := c.hist(s)
		if acc == nil {
			c.dropped++
			return nil
		}
		acc.sum, acc.hasSum = s.Value, true
	case RoleHistogramCount:
		count, ok := countOf(s.Value)
		if !ok {
			c.malformed++
			return nil
		}
		acc := c.hist(s)
		if acc == nil {
			c.dropped++
			return nil
		}
		acc.count, acc.hasCount = count, true
	case RoleSummaryQuantile:
		q, ok := labelFloat(s.Labels, "quantile")
		if !ok || !validQuantile(q) {
			// Not emitted as a gauge instead: that would claim the family name and
			// block the family's real Summary metric.
			c.malformed++
			return nil
		}
		acc := c.summ(s)
		if acc == nil || !c.charge(quantileRetainBytes) {
			c.dropped++
			return nil
		}
		acc.quantiles = append(acc.quantiles, quantileValue{q: q, v: s.Value})
	case RoleSummarySum:
		acc := c.summ(s)
		if acc == nil {
			c.dropped++
			return nil
		}
		acc.sum, acc.hasSum = s.Value, true
	case RoleSummaryCount:
		count, ok := countOf(s.Value)
		if !ok {
			c.malformed++
			return nil
		}
		acc := c.summ(s)
		if acc == nil {
			c.dropped++
			return nil
		}
		acc.count, acc.hasCount = count, true
	case RoleCounter:
		c.b.addNumber(s, true)
		return c.check()
	default:
		c.b.addNumber(s, false)
		return c.check()
	}
	return nil
}

// finish emits the last family; call after the parse.
func (c *converter) finish() error {
	return c.flushFamily()
}

func (c *converter) flushFamily() error {
	var err error
	// The accumulators below are recycled, so the memo must not survive them.
	c.forgetLabelKey()
	for _, key := range c.order {
		// Delete as we emit: a family TYPE-redeclared mid-exposition puts a key in
		// order twice, and processing it again would emit a zeroed point and
		// recycle the accumulator twice, so two later label sets would share it.
		if acc, ok := c.hists[key]; ok {
			delete(c.hists, key)
			c.b.addHistogram(c.family, acc)
			// Cleared across the whole capacity: accBytes is released below, and
			// a bare [:0] would keep this family's strings alive uncharged.
			clear(acc.labels[:cap(acc.labels)])
			clear(acc.exemplars[:cap(acc.exemplars)])
			*acc = histAcc{labels: acc.labels[:0], buckets: acc.buckets[:0], exemplars: acc.exemplars[:0]}
			c.histFree = append(c.histFree, acc)
			// On error keep draining, so the accumulators are recycled and the
			// maps cleared, but stop flushing; the caller aborts the scrape.
			if err == nil {
				err = c.check()
			}
		}
		if acc, ok := c.summs[key]; ok {
			delete(c.summs, key)
			c.b.addSummary(c.family, acc)
			clear(acc.labels[:cap(acc.labels)]) // see the histogram arm
			*acc = summAcc{labels: acc.labels[:0], quantiles: acc.quantiles[:0]}
			c.summFree = append(c.summFree, acc)
			if err == nil {
				err = c.check()
			}
		}
	}
	clear(c.order) // drops the key text; [:0] alone would retain it
	c.order = c.order[:0]
	clear(c.hists)
	clear(c.summs)
	// Released together with the state it charged: a leftover charge would
	// refuse the next family's accumulators.
	c.accBytes = 0
	return err
}

func (c *converter) hist(s Sample) *histAcc {
	if c.labelKey(s.Labels, "le") && c.lastHistAcc != nil {
		acc := c.lastHistAcc
		if s.TimestampMs > acc.ts {
			acc.ts = s.TimestampMs
		}
		return acc
	}
	acc, ok := c.hists[string(c.keyBuf)]
	if !ok {
		if !c.charge(accOverheadBytes + len(c.keyBuf) + labelRetainBytes*len(s.Labels)) {
			// labelKey already recorded this label set as the last one seen, so
			// a stale lastHistAcc would fold the refused set's next component
			// into another series' point.
			c.lastHistAcc, c.lastSummAcc = nil, nil
			return nil
		}
		key := string(c.keyBuf)
		if n := len(c.histFree); n > 0 {
			acc = c.histFree[n-1]
			c.histFree = c.histFree[:n-1]
		} else {
			acc = &histAcc{}
		}
		if prev := c.lastHistAcc; prev != nil {
			c.bucketHint = min(len(prev.buckets), maxAccPresize)
		}
		acc.labels = appendLabelsExcept(slices.Grow(acc.labels[:0], len(s.Labels)), s.Labels, "le")
		acc.buckets = slices.Grow(acc.buckets[:0], c.bucketHint)
		acc.meta = sampleMeta(s)
		c.hists[key] = acc
		c.order = append(c.order, key)
	}
	c.lastHistAcc, c.lastSummAcc = acc, nil
	if s.TimestampMs > acc.ts {
		acc.ts = s.TimestampMs
	}
	return acc
}

func (c *converter) summ(s Sample) *summAcc {
	if c.labelKey(s.Labels, "quantile") && c.lastSummAcc != nil {
		acc := c.lastSummAcc
		if s.TimestampMs > acc.ts {
			acc.ts = s.TimestampMs
		}
		return acc
	}
	acc, ok := c.summs[string(c.keyBuf)]
	if !ok {
		if !c.charge(accOverheadBytes + len(c.keyBuf) + labelRetainBytes*len(s.Labels)) {
			c.lastHistAcc, c.lastSummAcc = nil, nil // see hist
			return nil
		}
		key := string(c.keyBuf)
		if n := len(c.summFree); n > 0 {
			acc = c.summFree[n-1]
			c.summFree = c.summFree[:n-1]
		} else {
			acc = &summAcc{}
		}
		if prev := c.lastSummAcc; prev != nil {
			c.quantHint = min(len(prev.quantiles), maxAccPresize)
		}
		acc.labels = appendLabelsExcept(slices.Grow(acc.labels[:0], len(s.Labels)), s.Labels, "quantile")
		acc.quantiles = slices.Grow(acc.quantiles[:0], c.quantHint)
		acc.meta = sampleMeta(s)
		c.summs[key] = acc
		c.order = append(c.order, key)
	}
	c.lastSummAcc, c.lastHistAcc = acc, nil
	if s.TimestampMs > acc.ts {
		acc.ts = s.TimestampMs
	}
	return acc
}

// labelKey builds an order-insensitive fingerprint of the labels, excluding one
// name, into c.keyBuf without allocating. It returns true when the labels are
// the previous call's in the same order: keyBuf already holds the fingerprint
// and the caller may reuse its cached accumulator.
func (c *converter) labelKey(labels []Label, except string) bool {
	// Resliced, not cleared, on this per-sample path: the tail holds only this
	// family's labels, because forgetLabelKey clears the whole capacity.
	c.keyLbl = appendLabelsExcept(c.keyLbl[:0], labels, except)
	if except == c.lastExcept && slices.Equal(c.keyLbl, c.lastLbl) {
		return true // keyBuf still fingerprints exactly this set
	}
	// Saved pre-sort, because the next call compares its own pre-sort list.
	c.lastExcept = except
	c.lastLbl = append(c.lastLbl[:0], c.keyLbl...)
	slices.SortFunc(c.keyLbl, func(a, b Label) int {
		if r := strings.Compare(a.Name, b.Name); r != 0 {
			return r
		}
		return strings.Compare(a.Value, b.Value)
	})
	// Length-prefixed: a quoted value may contain any delimiter, so a joined
	// key could be forged and merge two series into one point.
	c.keyBuf = c.keyBuf[:0]
	for _, l := range c.keyLbl {
		c.keyBuf = appendLP(c.keyBuf, l.Name)
		c.keyBuf = appendLP(c.keyBuf, l.Value)
	}
	return false
}

// forgetLabelKey invalidates the labelKey memo. It must run wherever the cached
// accumulators are recycled, or a stale pointer folds one label set's
// components into another's point.
func (c *converter) forgetLabelKey() {
	c.lastExcept = "" // never a real except-name, so it cannot match
	// Drop the string refs across the whole capacity: a bare [:0] keeps the
	// closing family's labels alive.
	clear(c.lastLbl[:cap(c.lastLbl)])
	c.lastLbl = c.lastLbl[:0]
	clear(c.keyLbl[:cap(c.keyLbl)])
	c.keyLbl = c.keyLbl[:0]
	c.lastHistAcc, c.lastSummAcc = nil, nil
}

// countOf converts a cumulative or bucket count to the uint64 OTLP takes. Both
// fronts use it, so a float count converts the same in either representation:
// rounded to nearest. A negative, NaN or >= 2^64 value is refused, because
// uint64() of it is implementation-dependent garbage.
func countOf(v float64) (uint64, bool) {
	if math.IsNaN(v) || v < 0 || v >= math.MaxUint64 {
		return 0, false
	}
	return uint64(math.Round(v)), true
}

// validQuantile bounds a summary's `quantile` label to the exposition format's
// [0,1]; OTLP cannot represent anything else.
func validQuantile(q float64) bool { return q >= 0 && q <= 1 }
