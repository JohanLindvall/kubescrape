// SPDX-License-Identifier: MIT

package metrics

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/JohanLindvall/kubescrape/internal/config"
	"github.com/JohanLindvall/kubescrape/internal/logline"
)

func (d *Dynamic) kind() (seriesKind, error) {
	switch strings.ToLower(d.Type) {
	case "", CounterType:
		return kindCounter, nil
	case GaugeType:
		return kindGauge, nil
	case HistogramType:
		return kindHistogram, nil
	case SummaryType:
		return kindSummary, nil
	default:
		return 0, fmt.Errorf("invalid metric type: %s", d.Type)
	}
}

// maxAge parses and clamps the expiration duration. Zero is not legal: every sample
// would go idle at the next export.
func (d *Dynamic) maxAge() (time.Duration, error) {
	age, err := config.Duration("maxAge", d.MaxAge, defaultMaxAge,
		config.Positive("every sample would go idle at the next export: a running gauge would be zeroed every interval, "+
			"turning it into a per-interval delta, and a counter, histogram or summary would be exported only when observed "+
			"and restart from zero after 4 idle minutes"))
	if err != nil {
		return 0, err
	}
	return min(age, maxMaxAge), nil
}

// validateBuckets checks that histogram bounds increase and that other types have none.
func (d *Dynamic) validateBuckets(kind seriesKind) error {
	if kind != kindHistogram {
		if len(d.Buckets) > 0 {
			return errors.New("buckets can only be set for histogram metrics")
		}
		return nil
	}
	for i := 1; i < len(d.Buckets); i++ {
		if d.Buckets[i] <= d.Buckets[i-1] {
			return fmt.Errorf("buckets must be increasing: %v", d.Buckets)
		}
	}
	return nil
}

// compileRule builds one rule, reusing (or creating) the named series in shared.
func compileRule(d *Dynamic, cfg *setConfig, shared map[string]*series) (*metricRule, error) {
	kind, err := d.kind()
	if err != nil {
		return nil, err
	}
	action, err := d.gaugeAction(kind)
	if err != nil {
		return nil, err
	}
	if err := d.validateBuckets(kind); err != nil {
		return nil, err
	}
	age, err := d.maxAge()
	if err != nil {
		return nil, err
	}

	rule := &metricRule{value: d.Value, declared: d.Name}
	if d.ValueRegexp != "" {
		if d.Value != "" {
			return nil, errors.New("value and valueRegexp are mutually exclusive")
		}
		if rule.valueRe, err = regexp.Compile(d.ValueRegexp); err != nil {
			return nil, fmt.Errorf("invalid valueRegexp: %w", err)
		}
	}
	if rule.match, err = logline.ParseSelectors(d.Match, d.MatchRegexp); err != nil {
		return nil, err
	}
	if rule.labels, err = parseLabelTemplates(d.Labels, d.LabelPrefix); err != nil {
		return nil, err
	}
	if rule.resLabels, err = parseLabelTemplates(d.ResourceLabels, d.LabelPrefix); err != nil {
		return nil, err
	}
	if err := rejectHistogramLe(d, kind, rule.labels, rule.resLabels); err != nil {
		return nil, err
	}
	if err := rejectUnresolvableKeys(d, rule); err != nil {
		return nil, err
	}

	// Checked on d.Name, because a prefix would make the concatenation non-empty.
	if d.Name == "" {
		return nil, errors.New("metric rule has no name")
	}
	name := cfg.namePrefix + d.Name
	if kind == kindHistogram {
		// A histogram's cost scales with label sets x buckets, +Inf included.
		streams := len(effectiveBuckets(d.Buckets)) + 1
		if series := cardinalityCap(d.MaxCardinality); series*streams > maxStreamCap {
			return nil, fmt.Errorf("metric %q: maxCardinality %d x %d buckets = %d bucket slots, above the %d-slot budget — lower maxCardinality or use fewer buckets",
				d.Name, series, streams, series*streams, maxStreamCap)
		}
	}
	if existing, ok := shared[name]; ok {
		if existing.kind != kind || existing.action != action {
			return nil, fmt.Errorf("metric %q declared with conflicting type/action", d.Name)
		}
		// Rules sharing a name share the FIRST one's series, so a later rule's
		// differing field could not take effect: refuse it. An unset field means
		// "whatever the name already has".
		if kind == kindHistogram && len(d.Buckets) > 0 && !slices.Equal(existing.bounds, d.Buckets) {
			return nil, fmt.Errorf("metric %q declared with conflicting buckets", d.Name)
		}
		if series := cardinalityCap(d.MaxCardinality); d.MaxCardinality != 0 && series != existing.maxSize {
			return nil, fmt.Errorf("metric %q declared with conflicting maxCardinality (%d, already %d)", d.Name, series, existing.maxSize)
		}
		if secs := expirationSeconds(age); d.MaxAge != "" && secs != existing.expiration {
			return nil, fmt.Errorf("metric %q declared with conflicting maxAge (%ds, already %ds)", d.Name, secs, existing.expiration)
		}
		if d.Description != "" && d.Description != existing.desc {
			return nil, fmt.Errorf("metric %q declared with conflicting description (%q, already %q)", d.Name, d.Description, existing.desc)
		}
		rule.series = existing
	} else {
		rule.series = newSeries(seriesSpec{
			name:       name,
			desc:       d.Description,
			kind:       kind,
			action:     action,
			maxSize:    cardinalityCap(d.MaxCardinality),
			expiration: age,
			buckets:    d.Buckets,
			log:        cfg.log,
			drops:      cfg.drops,
			now:        cfg.now,
			role:       roleLogMetric,
		})
		shared[name] = rule.series
	}
	// Without a value source such a rule would silently record nothing.
	if rule.needsValue() && rule.value == "" && rule.valueRe == nil {
		return nil, fmt.Errorf("metric %q: type %q needs a value source — set `value` or `valueRegexp`", d.Name, d.Type)
	}
	return rule, nil
}

// rejectUnresolvableKeys refuses two keys that would compile and then never match:
//
//   - logline.SeverityKey, which only logs.rules resolves although it shares the
//     selector language;
//   - logline.LineKey as the observed VALUE, which only the label tier resolves.
func rejectUnresolvableKeys(d *Dynamic, rule *metricRule) error {
	reject := func(where string) error {
		return fmt.Errorf("metric %q: %s reads %s, which only logs.rules resolves — a log-metric sees record/resource attributes and line fields, so it would match nothing; select on the line's own level field instead",
			d.Name, where, logline.SeverityKey)
	}
	if slices.Contains(rule.match.LabelKeys(), logline.SeverityKey) {
		return reject("match")
	}
	for _, lt := range rule.labels {
		if lt.getKey == logline.SeverityKey {
			return reject("label " + lt.setKey)
		}
	}
	for _, lt := range rule.resLabels {
		if lt.getKey == logline.SeverityKey {
			return reject("resourceLabel " + lt.setKey)
		}
	}
	if d.Value == logline.SeverityKey {
		return reject("value")
	}
	if d.Value == logline.LineKey {
		return fmt.Errorf("metric %q: value %s is the whole raw line, which the value tier does not resolve (and is never a number) — use valueRegexp to capture a number off the line",
			d.Name, logline.LineKey)
	}
	return nil
}

// cardinalityCap resolves the configured MaxCardinality. Unset means the default, never
// unlimited: the cap keeps a high-cardinality label from exhausting the agent's memory.
func cardinalityCap(configured int) int {
	if configured <= 0 {
		return maxCardinalityCap
	}
	return min(configured, maxCardinalityCap)
}

func parseLabelTemplates(specs []string, setPrefix string) ([]labelTemplate, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	out := make([]labelTemplate, 0, len(specs))
	for _, spec := range specs {
		lt, err := parseLabelTemplate(spec, setPrefix)
		if err != nil {
			return nil, err
		}
		out = append(out, lt)
	}
	return out, nil
}

// labelTemplateRe captures an optional `set=`, a `$get` or literal value, and an
// optional `(pattern)` or `/regex/`.
var labelTemplateRe = regexp.MustCompile(`^((?P<set>[a-zA-Z_:][a-zA-Z0-9_:.]*)=)?(?P<get>\$?[a-zA-Z_:][a-zA-Z0-9_:.]*)(\((?P<pat>[^)]+)\)|(?P<re>/.+))?$`)

// parseLabelTemplate compiles one label spec. setPrefix is prepended to its name.
func parseLabelTemplate(spec, setPrefix string) (labelTemplate, error) {
	match := labelTemplateRe.FindStringSubmatch(spec)
	if match == nil {
		return labelTemplate{}, fmt.Errorf("invalid label: %s", spec)
	}
	var lt labelTemplate
	getKey, value, pattern, reSpec := "", "", "", ""
	for i, name := range labelTemplateRe.SubexpNames() {
		if match[i] == "" {
			continue
		}
		switch name {
		case "set":
			lt.setKey = match[i]
		case "get":
			if strings.HasPrefix(match[i], "$") {
				getKey = match[i][1:]
			} else {
				value = match[i]
			}
		case "pat":
			pattern = match[i]
		case "re":
			reSpec = match[i]
		}
	}
	// Bare `key`: sets and reads itself.
	if value != "" && getKey == "" && lt.setKey == "" {
		getKey, lt.setKey, value = value, value, ""
	}
	if setPrefix != "" && lt.setKey != "" {
		lt.setKey = setPrefix + lt.setKey
	}
	if lt.setKey == "" || (value == "" && getKey == "") {
		return labelTemplate{}, fmt.Errorf("invalid label: %s", spec)
	}

	get, err := labelGetter(getKey, value, pattern, reSpec, spec)
	if err != nil {
		return labelTemplate{}, err
	}
	lt.get = get
	lt.getKey = getKey
	return lt, nil
}

// labelGetter builds the value-producing closure for a label template.
func labelGetter(getKey, value, pattern, reSpec, spec string) (func(func(string) string) string, error) {
	// A literal has nothing for a mask or regex to read; accepting it would yield a
	// constant label.
	if value != "" && (pattern != "" || reSpec != "") {
		return nil, fmt.Errorf("invalid label %q: the literal value %q cannot carry a mask or a regex transform — write $%s to read the field",
			spec, value, value)
	}
	switch {
	case value != "":
		return func(func(string) string) string { return value }, nil
	case pattern != "":
		return func(lookup func(string) string) string {
			return maskPattern(lookup(getKey), pattern)
		}, nil
	case reSpec != "":
		pat, repl, err := parseRegexpReplace(reSpec)
		if err != nil {
			return nil, fmt.Errorf("invalid label re %q: %w", spec, err)
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("invalid label re %q: %w", spec, err)
		}
		return func(lookup func(string) string) string {
			return re.ReplaceAllString(lookup(getKey), repl)
		}, nil
	default:
		return func(lookup func(string) string) string { return lookup(getKey) }, nil
	}
}

// maskPattern overlays value onto pattern: each '_' in pattern is replaced by the
// corresponding CHARACTER of value, so "503" with "_xx" yields "5xx".
//
// It steps by rune: splitting one would put invalid UTF-8 in the OTLP payload, which a
// strict receiver rejects permanently, whole chunk included. It only promises not to
// CREATE invalid text; a line's own invalid bytes can still pass through other labels.
func maskPattern(value, pattern string) string {
	if pattern == "" {
		return ""
	}
	if value == "" {
		// A missing field drops the label rather than exporting the mask's literals.
		return ""
	}
	if asciiOverlay(value, pattern) {
		// The hot path: a status code masked to its class.
		out := make([]byte, len(pattern))
		for i := 0; i < len(pattern); i++ {
			if pattern[i] == '_' && i < len(value) {
				out[i] = value[i]
			} else {
				out[i] = pattern[i]
			}
		}
		return string(out)
	}
	out := make([]byte, 0, len(pattern)+len(value))
	rest := value
	for _, pr := range pattern {
		// Every mask position consumes one rune of value, masked or not.
		vr, size := utf8.DecodeRuneInString(rest)
		rest = rest[size:]
		if pr == '_' && size > 0 {
			out = utf8.AppendRune(out, vr)
			continue
		}
		out = utf8.AppendRune(out, pr)
	}
	return string(out)
}

// asciiOverlay reports whether stepping by byte equals stepping by rune. The probe of
// value is bounded to len(pattern), all the overlay reads: value may be a whole log
// line. A rune cut by that bound ends on a non-ASCII byte, so it still fails the test.
func asciiOverlay(value, pattern string) bool {
	return isASCII(pattern) && isASCII(value[:min(len(value), len(pattern))])
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// parseRegexpReplace splits a `/pattern/replacement/` spec.
func parseRegexpReplace(in string) (pattern, replacement string, err error) {
	if !strings.HasPrefix(in, "/") {
		return "", "", errors.New("must start with '/'")
	}
	var parts []string
	var buf strings.Builder
	var escaped bool
	for _, ch := range in[1:] {
		switch {
		case escaped:
			// `\/` and `\\` are the DSL's own escapes. Any other keeps its backslash,
			// so that `\d` reaches the regex compiler intact.
			if ch != '/' && ch != '\\' {
				buf.WriteRune('\\')
			}
			buf.WriteRune(ch)
			escaped = false
		case ch == '\\':
			escaped = true
		case ch == '/':
			parts = append(parts, buf.String())
			buf.Reset()
		default:
			buf.WriteRune(ch)
		}
	}
	if escaped {
		return "", "", errors.New("dangling backslash at end")
	}
	if buf.Len() > 0 || len(parts) < 2 {
		parts = append(parts, buf.String())
	}
	if len(parts) != 2 {
		return "", "", errors.New("must be in the form /pattern/replacement/")
	}
	return parts[0], parts[1], nil
}

// buildKeyIndex collects the line fields referenced across rules.
func buildKeyIndex(rules []*metricRule) logline.KeyIndex {
	ki := logline.NewKeyIndex()
	for _, r := range rules {
		// "1" as a VALUE is the constant one, not a field reference. A selector or
		// label may still read a field named "1".
		if r.value != "1" {
			ki.Add(r.value)
		}
		for _, lt := range r.labels {
			ki.Add(lt.getKey)
		}
		for _, lt := range r.resLabels {
			ki.Add(lt.getKey)
		}
		for _, key := range r.match.LabelKeys() {
			ki.Add(key)
		}
	}
	return ki
}

// rejectHistogramLe refuses a histogram rule that sets a label named "le", in `labels`
// or `resourceLabels`. Both are part of the series identity, so an "le" would split the
// distribution into one full bucket set per value, and it collides with the label a
// Prometheus consumer generates. EmitDirect checks the one door not known here.
func rejectHistogramLe(d *Dynamic, kind seriesKind, lbls, resLbls []labelTemplate) error {
	if kind != kindHistogram {
		return nil
	}
	for _, door := range [...]struct {
		field string
		lbls  []labelTemplate
	}{{"labels", lbls}, {"resourceLabels", resLbls}} {
		for _, lt := range door.lbls {
			if lt.setKey == leLabel {
				return fmt.Errorf("metric %q: a histogram may not set a %s entry named %q — "+
					"it is the bucket-bound label a Prometheus consumer generates from the "+
					"histogram's own buckets, and setting it splits the distribution", d.Name, door.field, leLabel)
			}
		}
	}
	return nil
}
