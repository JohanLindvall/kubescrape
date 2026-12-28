// SPDX-License-Identifier: MIT

package metrics

import (
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/logline"
)

// Metric type names, as written in the `type` field of a Dynamic.
const (
	CounterType   = "counter"
	GaugeType     = "gauge"
	HistogramType = "histogram"
	SummaryType   = "summary"
)

const (
	defaultMaxAge     = 24 * time.Hour
	maxMaxAge         = 24 * time.Hour
	maxCardinalityCap = 10000
	// maxStreamCap bounds a histogram's bucket slots (label sets x buckets), which
	// size both the store and the payload. It is the default histogram at the
	// cardinality cap; a wider one must lower maxCardinality.
	maxStreamCap = maxCardinalityCap * 15
)

// Dynamic declares one metric derived from log lines: which lines it matches,
// the labels it carries and the value it observes. It is loaded from YAML (see
// LoadDynamicMetrics / DynamicConfig).
type Dynamic struct {
	// Name and Description are the metric's OTLP name and description.
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// Type is counter (default), gauge, histogram or summary.
	Type string `json:"type,omitempty"`
	// Action, for a gauge, selects how each observation folds: set (default,
	// last value wins), inc (+1), dec (-1), add (+value), sub (-value), or a
	// windowed aggregation min/max/avg/sum/count.
	// Aggregations emit the aggregate on every export and keep it while no new
	// value arrives; the first value after an export starts a fresh window.
	// count only tallies matching lines (no value). Ignored for other types,
	// which always accumulate.
	Action string `json:"action,omitempty"`
	// Value names the numeric field to observe, or "1" to count matching lines.
	Value string `json:"value,omitempty"`
	// ValueRegexp instead extracts the observed value from the raw line via a
	// regex: capture group 1 (or the whole match) is parsed as a float, and a
	// line that does not match is skipped. Use it to pull a number out of an
	// unstructured line. Mutually exclusive with Value.
	ValueRegexp string `json:"valueRegexp,omitempty"`
	// Match are exact label selectors (key=value, or key!=value to negate);
	// MatchRegexp match the value against a regex. A line must satisfy all of
	// them. In the tailer selectors resolve against the log line's own fields
	// and the resource attributes (k8s metadata) alike. The synthetic key
	// `__line__` matches against the whole raw line.
	Match       []string `json:"match,omitempty"`
	MatchRegexp []string `json:"matchRegexp,omitempty"`
	// Labels are the metric's data-point labels, each `set=$get`: a literal
	// (set=value), a passthrough (set=$key), a masking pattern (set=$key(_xx))
	// or a regex replace (set=$key/re/repl/). A bare `key` both sets and reads
	// itself. In the regex form only `\/` and `\\` are DSL escapes (a literal
	// slash/backslash); every other backslash sequence passes through to the
	// regex engine unchanged, so `\d`, `\s` etc. work as written. A mask on a
	// line missing the source field drops the label (like the passthrough).
	Labels []string `json:"labels,omitempty"`
	// ResourceLabels are labels lifted onto the metric's OTLP resource instead
	// of its data points (same DSL as Labels). Use this to make a log-derived
	// attribute a resource attribute; the log line's own resource attributes are
	// always on the resource.
	ResourceLabels []string `json:"resourceLabels,omitempty"`
	// Buckets are the histogram boundaries (histogram type only).
	Buckets []float64 `json:"buckets,omitempty"`
	// MaxCardinality caps unique SERIES — (resource, label-combination) pairs,
	// not label combinations alone: the log line's resource attributes are part
	// of a series' identity, so one agent-wide set shared by every pod on the
	// node divides ONE pool of this size among the pods a rule matches
	// (default/hard cap 10000). MaxAge expires idle series (a Go duration,
	// default/cap 24h).
	MaxCardinality int    `json:"maxCardinality,omitempty"`
	MaxAge         string `json:"maxAge,omitempty"`
	// LabelPrefix is prepended to every set label name.
	LabelPrefix string `json:"labelPrefix,omitempty"`
}

// DynamicConfig is the log-derived-metrics config shape (the `logMetrics`
// section of the unified agent config, or a standalone file).
type DynamicConfig struct {
	Metrics []Dynamic `json:"metrics"`
}

// ValueFunc resolves a metric's VALUE key against the caller's attributes. ok is a
// numeric hit. present says the attributes held the key at all (as in
// logline.ResolveKey): a present but non-numeric value must not fall through to the
// line's own fields.
type ValueFunc func(key string) (v float64, ok, present bool)

// labelTemplate produces one metric label from a line's fields. getKey is the line
// field it reads, "" for a literal.
type labelTemplate struct {
	setKey string
	getKey string
	get    func(lookup func(string) string) string
}

// metricRule is a compiled Dynamic.
type metricRule struct {
	// declared is the name as written in the rule, before
	// -logs-metrics-name-prefix; EmitDirect matches on it.
	declared  string
	series    *series
	match     *logline.Selectors
	labels    []labelTemplate // data-point labels
	resLabels []labelTemplate // labels lifted onto the resource
	value     string
	valueRe   *regexp.Regexp // extracts the value from the raw line, if set
}

// needsValue reports whether the rule must read a value; gauge inc/dec/count only
// tally lines.
func (r *metricRule) needsValue() bool {
	if r.series.kind == kindGauge {
		switch r.series.action {
		case actionInc, actionDec, actionCount:
			return false
		}
	}
	return true
}

// readValue resolves the observed value and whether the line should be recorded.
func (r *metricRule) readValue(values func(string) (float64, bool), line string) (float64, bool) {
	if r.valueRe != nil {
		m := r.valueRe.FindStringSubmatch(line)
		if m == nil {
			return 0, false
		}
		s := m[0]
		if len(m) > 1 {
			s = m[1]
		}
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil
	}
	if r.value == "1" {
		return 1, true
	}
	if values == nil {
		return 0, false
	}
	return values(r.value) // a legitimate 0 records
}

// observe evaluates the rule against one line and records an observation when it
// matches. buf and rbuf are label scratch, returned because set may grow them.
func (r *metricRule) observe(values func(string) (float64, bool), lookup func(string) string, res resourceFold, line string, ctx *logline.MatchContext, buf, rbuf labels) (labels, labels) {
	if !r.match.Match(lookup, ctx) {
		return buf, rbuf
	}
	var value float64
	if r.needsValue() {
		v, ok := r.readValue(values, line)
		if !ok {
			return buf, rbuf
		}
		value = v
	} else if r.valueRe != nil {
		// ValueRegexp also FILTERS lines, even where the value is unused. Test the
		// match alone: the capture need not parse as a number here.
		if !r.valueRe.MatchString(line) {
			return buf, rbuf
		}
	}
	buf = buf[:0]
	for _, lt := range r.labels {
		buf = buf.set(lt.setKey, lt.get(lookup))
	}
	rbuf = rbuf[:0]
	for _, lt := range r.resLabels {
		rbuf = rbuf.set(lt.setKey, lt.get(lookup))
	}
	r.series.observeFold(buf, value, res, rbuf)
	return buf, rbuf
}

// gaugeAction resolves the fold action, which only a gauge may set.
func (d *Dynamic) gaugeAction(kind seriesKind) (gaugeAction, error) {
	if d.Action == "" {
		return actionSet, nil
	}
	if kind != kindGauge {
		return 0, fmt.Errorf("action is only valid for gauge metrics (got %q)", d.Type)
	}
	switch strings.ToLower(d.Action) {
	case "set":
		return actionSet, nil
	case "inc":
		return actionInc, nil
	case "dec":
		return actionDec, nil
	case "add":
		return actionAdd, nil
	case "sub":
		return actionSub, nil
	case "min":
		return actionMin, nil
	case "max":
		return actionMax, nil
	case "avg":
		return actionAvg, nil
	case "sum":
		return actionSum, nil
	case "count":
		return actionCount, nil
	default:
		return 0, fmt.Errorf("invalid gauge action %q (want set, inc, dec, add, sub, min, max, avg, sum or count)", d.Action)
	}
}

type setConfig struct {
	namePrefix string
	log        *slog.Logger
	drops      *drops
	permanent  func(error) bool
	now        func() int64
}

// Option configures a DynamicMetricSet.
type Option func(*setConfig)

// WithNamePrefix prepends prefix to every metric name.
func WithNamePrefix(prefix string) Option {
	return func(c *setConfig) { c.namePrefix = prefix }
}

// withClock overrides the coarse clock every series reads, for tests.
func withClock(now func() int64) Option {
	return func(c *setConfig) { c.now = now }
}

// WithLogger sets the set's logger; nil is ignored.
func WithLogger(l *slog.Logger) Option {
	return func(c *setConfig) {
		if l != nil {
			c.log = l
		}
	}
}

// DynamicMetricSet is a set of log-derived metrics evaluated per line.
type DynamicMetricSet struct {
	rules []*metricRule
	keys  logline.KeyIndex
	pool  sync.Pool
	log   *slog.Logger
	// drops counts the observations this set REFUSED.
	drops drops
	// hasResLabels reports whether any rule lifts labels onto the resource; see
	// Bind.
	hasResLabels bool
	// Count is the number of configured rules.
	Count int
	// retryBy/retryOrder hold undelivered samples the store no longer holds, by
	// resource, for the next Export (see retain). retainedSamples is their running
	// total. Guarded by exportMu, because the shutdown export can overlap Run's.
	exportMu        sync.Mutex
	permanent       func(error) bool
	retryBy         map[string][]seriesSamples
	retryOrder      []string
	retainedSamples int
	// exportOutage is the run of consecutive failed export cycles. Guarded by
	// exportMu.
	exportOutage logdedupe.Outage
	// These throttles are separate because the conditions co-occur, and one must
	// not silence another.
	evictWarn     logdedupe.Throttle
	permanentWarn logdedupe.Throttle
}

// DroppedUndelivered is an upper bound on lost samples. It counts re-offer buffer
// evictions and every sample in a permanently rejected chunk, even after partial delivery.
func (s *DynamicMetricSet) DroppedUndelivered() uint64 { return s.drops.Retained() }

// DroppedCappedByMetric reports this set's cap-refused observations per metric name.
// Only nonzero ones, so that the family stays absent until something has dropped.
func (s *DynamicMetricSet) DroppedCappedByMetric() map[string]float64 {
	out := map[string]float64{}
	seen := make(map[*series]bool, len(s.rules))
	for _, rule := range s.rules {
		sr := rule.series
		if sr == nil || seen[sr] {
			continue
		}
		seen[sr] = true
		if n := sr.cappedDrops.Load(); n > 0 {
			out[sr.name] += float64(n)
		}
	}
	return out
}

// DroppedNaN counts observations rejected as not finite (NaN or +/-Inf).
func (s *DynamicMetricSet) DroppedNaN() uint64 { return s.drops.NaN() }

// DroppedNegative counts observations rejected as negative on a monotonic metric
// (counter or summary). Separate from DroppedNaN because the remedy differs: usually
// a gauge, or a histogram whose bounds cover the value.
func (s *DynamicMetricSet) DroppedNegative() uint64 { return s.drops.Negative() }

// addContext is the per-line scratch state pooled across Add calls. labelFn and
// valueFn are bound once at construction, so that a line allocates no closures.
type addContext struct {
	ctx  logline.MatchContext
	buf  labels // data-point labels
	rbuf labels // resource labels
	line logline.Fields

	set     *DynamicMetricSet
	values  ValueFunc
	lookup  func(string) string
	raw     string
	labelFn func(string) string
	valueFn func(string) (float64, bool)
}

func (ac *addContext) labelLookup(key string) string {
	return logline.ResolveKey(key, ac.raw, ac.lookup, &ac.set.keys, &ac.line)
}

// valueLookup resolves a numeric key: the caller's attributes first, then the line's
// own fields. It must fall through on the same condition as labelLookup, or a
// metric's label and value would come from different places.
func (ac *addContext) valueLookup(key string) (float64, bool) {
	if ac.values != nil {
		v, ok, present := ac.values(key)
		if ok {
			return v, true
		}
		if present {
			return 0, false
		}
	}
	raw := ac.set.keys.Get(&ac.line, key)
	if raw == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(raw, 64)
	return f, err == nil
}

// NewDynamicMetricSet compiles a metric specification into an evaluatable set.
// Rules sharing a metric name share one underlying series.
func NewDynamicMetricSet(metrics []Dynamic, opts ...Option) (*DynamicMetricSet, error) {
	// log stays nil unless WithLogger sets it; see DynamicMetricSet.logger.
	cfg := setConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	set := &DynamicMetricSet{log: cfg.log, permanent: cfg.permanent}
	cfg.drops = &set.drops
	set.pool = sync.Pool{New: func() any {
		ac := &addContext{buf: make(labels, 0, 16), rbuf: make(labels, 0, 8), set: set}
		ac.labelFn = ac.labelLookup
		ac.valueFn = ac.valueLookup
		return ac
	}}
	byName := map[string]*series{}
	for i := range metrics {
		rule, err := compileRule(&metrics[i], &cfg, byName)
		if err != nil {
			return nil, err
		}
		set.rules = append(set.rules, rule)
		set.hasResLabels = set.hasResLabels || len(rule.resLabels) > 0
	}
	set.keys = buildKeyIndex(set.rules)
	set.Count = len(set.rules)
	return set, nil
}

// BoundResource is a DynamicMetricSet bound to one resource, for adding many lines
// that share it.
type BoundResource struct {
	set *DynamicMetricSet
	res resourceFold
}

// Bind precomputes the per-resource state for repeated Adds. Safe on a nil set.
func (s *DynamicMetricSet) Bind(resource pcommon.Map) BoundResource {
	b := BoundResource{set: s, res: resourceFold{res: resource}}
	switch {
	case s == nil || len(s.rules) == 0:
	case s.hasResLabels:
		// A lifted label may replace a resource key, and cancelling that key's hash
		// needs its rendered value. Resolve the identity once here, not per line.
		//
		// Both branches must yield the same accumulator, or the branch would decide
		// which series a line lands in.
		b.res.ident = resourceIdentity(resource, make(labels, 0, resource.Len()))
		b.res.accum = b.res.ident.resAccum()
	default:
		b.res.accum = resourceAccum(resource)
	}
	return b
}

// Add evaluates every rule against one line.
func (b BoundResource) Add(values ValueFunc, lookup func(string) string, line string) {
	if b.set == nil || len(b.set.rules) == 0 {
		return
	}
	b.set.add(values, lookup, b.res, line)
}

func (s *DynamicMetricSet) add(values ValueFunc, lookup func(string) string, resource resourceFold, line string) {
	ac := s.pool.Get().(*addContext)
	ac.ctx.Reset()
	ac.line.Reset(line)
	ac.values, ac.lookup, ac.raw = values, lookup, line

	for _, rule := range s.rules {
		ac.buf, ac.rbuf = rule.observe(ac.valueFn, ac.labelFn, resource, line, &ac.ctx, ac.buf, ac.rbuf)
	}
	ac.values, ac.lookup, ac.raw = nil, nil, "" // do not retain caller state in the pool
	// The Fields and the labels hold views of the line, up to ~1 MiB, which the
	// pooled context would otherwise pin.
	ac.line.Release()
	clear(ac.buf[:cap(ac.buf)])
	clear(ac.rbuf[:cap(ac.rbuf)])
	s.pool.Put(ac)
}

// EmitDirect records one observation into a DECLARED metric without line matching,
// for a transform script's emit_metric. An undeclared name is an error, because the
// declaration is where the type and the cardinality cap live. name is without
// -logs-metrics-name-prefix; the prefixed name is accepted as a fallback.
//
// A refused value (NaN, Inf, or a negative on a monotonic metric) is counted but is
// NOT an error: an error fails the export, so the tailer would rewind and re-run the
// same batch forever.
//
// The resource is read at call time and not retained: a script that edits it first
// gets the edited identity, and the caller may change it afterwards.
//
// A retried batch re-runs its script, so an observation may be recorded more than once.
func (s *DynamicMetricSet) EmitDirect(name string, value float64, lbls map[string]string, resource pcommon.Map) error {
	if s == nil {
		return fmt.Errorf("emit_metric %q: no logMetrics section is configured", name)
	}
	r := s.emitRule(name)
	if r == nil {
		return fmt.Errorf("emit_metric %q: no logMetrics rule declares this metric", name)
	}
	// The one runtime "le" check: a script's labels are arbitrary, and an "le" on
	// a histogram would mint one full distribution per value.
	if _, ok := lbls[leLabel]; ok && r.series.kind == kindHistogram {
		return fmt.Errorf("emit_metric %q: a histogram may not set a label named %q — "+
			"it is the bucket-bound label generated from the histogram's own buckets", name, leLabel)
	}
	if r.series.refuse(value, originScript) {
		return nil
	}
	buf := make(labels, 0, len(lbls))
	for k, v := range lbls {
		buf = buf.set(k, v)
	}
	r.series.observe(buf, value, resourceAccum(resource), resource, nil)
	return nil
}

// emitRule resolves emit_metric's name; see EmitDirect.
func (s *DynamicMetricSet) emitRule(name string) *metricRule {
	for _, r := range s.rules {
		if r.declared == name {
			return r
		}
	}
	for _, r := range s.rules {
		if r.series.name == name {
			return r
		}
	}
	return nil
}
