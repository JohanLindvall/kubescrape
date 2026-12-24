// SPDX-License-Identifier: MIT

package promscrape

import (
	"fmt"
	"math/bits"
	"regexp"
	"slices"
	"strings"
)

// FilterRule is one keep/drop decision.
type FilterRule struct {
	// Action is "keep" or "drop".
	Action string `json:"action"`
	// Metrics is an anchored regex on the series name; empty matches any.
	Metrics string `json:"metrics,omitempty"`
	// Labels maps label names to anchored regexes; all must match.
	Labels map[string]string `json:"labels,omitempty"`
}

// filterAllPipeline is the section prepended to every pipeline's own rules.
const filterAllPipeline = "all"

// filterPipelineNames are the sections accepted under pipelines. Adding a name
// here is the whole registration.
//
// pipelineSummary's rules see the OTLP metric name and the data point attributes
// as labels, so they can select on k8s.volume.name or fs.type.
var filterPipelineNames = []string{filterAllPipeline, pipelineTargets, pipelineCadvisor, pipelineNode, pipelineSummary}

// MetricFilters holds the compiled per-pipeline series filters; nil (or a
// nil filter for a pipeline) keeps everything.
type MetricFilters struct {
	// byPipeline holds an entry for EVERY scrape pipeline, nil included:
	// filterFor falls back to the targets filter for a missing name, so an
	// omitted nil would give that pipeline the targets rules.
	byPipeline map[string]*MetricFilter
}

// MetricsConfig is the `metrics` section of the agent config: per-pipeline
// series filters plus target splitters. The first matching rule decides, the
// "all" list before the pipeline's own; a series no rule matches is kept.
//
// Rules see the scraped series name (`foo_bucket`), before histogram grouping. A
// native histogram has no component series, so rules, metricRelabelings and
// splitters see its family name (`foo`) once per point.
type MetricsConfig struct {
	Pipelines map[string][]FilterRule `json:"pipelines,omitempty"`
	Splitters []SplitterConfig        `json:"splitters,omitempty"`
}

// compileAnchored compiles a regex fully anchored, as Prometheus does. Without
// the group, "^a|b$" matches any name starting with a or ending with b.
func compileAnchored(expr string) (*regexp.Regexp, error) {
	return regexp.Compile("^(?:" + expr + ")$")
}

// NewMetricFilters compiles the per-pipeline rules of a MetricsConfig (see
// MetricsConfig.Pipelines). An empty map compiles to nil: keep everything.
func NewMetricFilters(pipelines map[string][]FilterRule) (*MetricFilters, error) {
	for name := range pipelines {
		if !slices.Contains(filterPipelineNames, name) {
			return nil, fmt.Errorf("unknown pipeline %q (want one of %s)", name, strings.Join(filterPipelineNames, ", "))
		}
	}
	out := &MetricFilters{byPipeline: make(map[string]*MetricFilter, len(filterPipelineNames)-1)}
	anyRules := false
	for _, pipeline := range filterPipelineNames {
		if pipeline == filterAllPipeline {
			continue
		}
		f, err := newMetricFilter(slices.Concat(pipelines[filterAllPipeline], pipelines[pipeline]))
		if err != nil {
			return nil, err
		}
		out.byPipeline[pipeline] = f // nil included; see byPipeline
		anyRules = anyRules || f != nil
	}
	if !anyRules {
		return nil, nil
	}
	return out, nil
}

// filterFor picks the filter for a pipeline; nil keeps everything. An unknown
// name gets the targets filter.
func (f *MetricFilters) filterFor(pipeline string) *MetricFilter {
	if f == nil {
		return nil
	}
	if mf, ok := f.byPipeline[pipeline]; ok {
		return mf
	}
	return f.byPipeline[pipelineTargets]
}

// MetricFilter is an ordered first-match-wins series filter. It is immutable and
// shared; scrapes evaluate it through a session.
type MetricFilter struct {
	rules []compiledRule
}

type compiledRule struct {
	drop   bool
	name   *regexp.Regexp // nil matches any
	labels []labelMatcher // all must match
}

type labelMatcher struct {
	name string
	re   *regexp.Regexp
}

func newMetricFilter(rules []FilterRule) (*MetricFilter, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	f := &MetricFilter{rules: make([]compiledRule, 0, len(rules))}
	for i, r := range rules {
		var cr compiledRule
		switch r.Action {
		case "drop":
			cr.drop = true
		case "keep":
		default:
			return nil, fmt.Errorf("rule %d: action %q (want keep or drop)", i, r.Action)
		}
		if r.Metrics != "" {
			re, err := compileAnchored(r.Metrics)
			if err != nil {
				return nil, fmt.Errorf("rule %d metrics: %w", i, err)
			}
			cr.name = re
		}
		names := make([]string, 0, len(r.Labels))
		for name := range r.Labels {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			re, err := compileAnchored(r.Labels[name])
			if err != nil {
				return nil, fmt.Errorf("rule %d label %q: %w", i, name, err)
			}
			cr.labels = append(cr.labels, labelMatcher{name: name, re: re})
		}
		f.rules = append(f.rules, cr)
	}
	return f, nil
}

// session returns a per-scrape memoizing view of the filter: the rules whose
// name regex matches are cached per series name, so a large family pays the
// regex walk once. Safe on a nil receiver. The session is single-goroutine.
func (f *MetricFilter) session() *filterSession {
	if f == nil {
		return &filterSession{}
	}
	words := (len(f.rules) + 63) / 64
	s := &filterSession{f: f, words: words, offsets: make(map[string]int, 64), scratch: make([]uint64, words)}
	for _, r := range f.rules {
		if len(r.labels) > 0 {
			s.lblMatch = make(map[lblMatchKey]bool, 64)
			break
		}
	}
	return s
}

// maxMemoBytes bounds the key text the per-scrape memos retain. Their entry caps
// are not a memory bound, because the target chooses the text: 100k names of
// 16 KiB gzip to ~2 MiB and would retain 1.6 GB. Past the budget the memo stops
// growing, which costs regex walks and never changes a verdict.
const maxMemoBytes = 1 << 20

// memoBudget is one per-scrape memo holder's byte budget. admit both checks and
// charges, so no site can do one without the other.
type memoBudget struct{ bytes int }

// admit reports whether a memo holding entries (capped at maxEntries) may take
// one more retaining n bytes, and charges n when it may.
func (m *memoBudget) admit(entries, maxEntries, n int) bool {
	if entries >= maxEntries || m.bytes+n > maxMemoBytes {
		return false
	}
	m.bytes += n
	return true
}

type filterSession struct {
	f *MetricFilter
	// words is the bitset width in uint64s, one per 64 rules, so no rule count
	// disables the memo. offsets maps a series name to its run in maskWords;
	// one flat backing slice keeps a memo hit allocation-free.
	words     int
	offsets   map[string]int
	maskWords []uint64
	// scratch holds the mask of a name the budget refused, so that path does
	// not allocate either.
	scratch  []uint64
	lblMatch map[lblMatchKey]bool
	// budget covers both memos. Mask words are charged with the name: at 1000
	// rules a bitset is 128 bytes.
	budget memoBudget
}

// lblMatchKey memoizes one label matcher's verdict on one value.
type lblMatchKey struct {
	re    *regexp.Regexp
	value string
}

// Keep reports whether a series passes the filter.
func (s *filterSession) Keep(name string, labels []Label) bool {
	if s.f == nil {
		return true
	}
	mask := s.mask(name)
	for w, word := range mask {
		for word != 0 {
			i := w*64 + bits.TrailingZeros64(word)
			word &= word - 1
			if r := &s.f.rules[i]; s.labelsMatch(r, labels) {
				return !r.drop
			}
		}
	}
	return true
}

// mask returns the bitset of rules whose name regex matches. The slice aliases
// session-owned memory and is valid until the next call.
func (s *filterSession) mask(name string) []uint64 {
	if off, ok := s.offsets[name]; ok {
		return s.maskWords[off : off+s.words]
	}
	dst := s.scratch
	if s.budget.admit(len(s.offsets), maxTrackedFamilies, len(name)+s.words*8) {
		off := len(s.maskWords)
		for range s.words {
			s.maskWords = append(s.maskWords, 0)
		}
		dst = s.maskWords[off : off+s.words]
		s.offsets[name] = off
	} else {
		clear(dst)
	}
	for i, r := range s.f.rules {
		if r.name == nil || r.name.MatchString(name) {
			dst[i/64] |= 1 << (i % 64)
		}
	}
	return dst
}

// labelsMatch reports whether every label matcher of r accepts the sample (a
// missing label matches against "").
func (s *filterSession) labelsMatch(r *compiledRule, labels []Label) bool {
	for i := range r.labels {
		m := &r.labels[i]
		value := labelValue(labels, m.name)
		key := lblMatchKey{re: m.re, value: value}
		matched, ok := s.lblMatch[key]
		if !ok {
			matched = m.re.MatchString(value)
			if s.budget.admit(len(s.lblMatch), maxInternedValues, len(value)) {
				s.lblMatch[key] = matched
			}
		}
		if !matched {
			return false
		}
	}
	return true
}
