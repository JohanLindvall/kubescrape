// SPDX-License-Identifier: MIT

// Package logchain holds the pieces every log-producing pipeline shares: the
// per-record chain, its key resolver, grouping and batch settlement.
package logchain

import (
	"fmt"
	"slices"
	"strconv"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// SeverityKey is the synthetic key exposing a record's enriched severity to
// keep/drop RULES. Metric labels must not resolve it; it is defined in logline
// so the log-metrics engine can refuse a config naming it.
const SeverityKey = logline.SeverityKey

// Resolver resolves metric label/value keys and rule keys for one record: its
// own attributes first, then the lifted ones, then the resource's.
//
// Resolved-identity keys (attrs.ReservedIdentity) go RESOURCE-first: otherwise
// a pushed record declaring its own k8s.namespace.name would satisfy a
// namespace keep rule, or label a metric, against the resource it ships under.
//
// The closures are bound once, so evaluating a record allocates none: keep one
// Resolver per flush and re-point it.
type Resolver struct {
	// Record and Resource are the attribute maps consulted (see Resolver for
	// the order).
	Record, Resource pcommon.Map
	// Lifted are resource attributes logAttributes extracted from THIS line.
	// The tailer resolves against the file's base resource before they are
	// merged in, so without them its rules and labels would select differently
	// from producers that merge first.
	Lifted []logattrs.Attr
	// Severity is the lowercased severity text SeverityKey resolves to.
	Severity string

	labelFn func(string) string
	valueFn metrics.ValueFunc
	ruleFn  func(string) string
}

// New returns a Resolver with its closures bound.
func New() *Resolver {
	r := &Resolver{}
	r.labelFn = r.label
	r.valueFn = r.value
	r.ruleFn = r.ruleKey
	return r
}

// Set re-points the resolver at one record and clears Lifted.
func (r *Resolver) Set(rec, res pcommon.Map, severity string) {
	r.Record, r.Resource, r.Severity = rec, res, severity
	r.Lifted = nil
}

// SetLifted adds this line's lifted RESOURCE attributes. Call after Set.
func (r *Resolver) SetLifted(lifted []logattrs.Attr) { r.Lifted = lifted }

// LabelFn resolves a metric LABEL key (no synthetic keys).
func (r *Resolver) LabelFn() func(string) string { return r.labelFn }

// ValueFn resolves a metric VALUE key, numerically; the third result reports the
// key present (metrics.ValueFunc).
func (r *Resolver) ValueFn() metrics.ValueFunc { return r.valueFn }

// RuleFn resolves a RULE key, including the synthetic SeverityKey.
func (r *Resolver) RuleFn() func(string) string { return r.ruleFn }

// liftedValue returns the last lifted attribute for k, matching how Put applies
// them to a resource.
func (r *Resolver) liftedValue(k string) (any, bool) {
	for _, v := range slices.Backward(r.Lifted) {
		if v.Key == k {
			return v.Val, true
		}
	}
	return nil, false
}

func (r *Resolver) label(k string) string {
	if attrs.ReservedIdentity(k) {
		return r.identityLabel(k)
	}
	if v, ok := r.Record.Get(k); ok {
		return v.AsString()
	}
	if v, ok := r.liftedValue(k); ok {
		return attrString(v)
	}
	if v, ok := r.Resource.Get(k); ok {
		return v.AsString()
	}
	return ""
}

// identityLabel is label for a resolved-identity key: resource, lift, record.
//
// Producers have already written the lift onto the resource, so there it wins;
// ingest never writes it, so there the resolved value wins. Documented in
// CONFIGURATION-LOGS.md, log attributes.
func (r *Resolver) identityLabel(k string) string {
	if v, ok := r.Resource.Get(k); ok {
		return v.AsString()
	}
	if v, ok := r.liftedValue(k); ok {
		return attrString(v)
	}
	if v, ok := r.Record.Get(k); ok {
		return v.AsString()
	}
	return ""
}

// attrString must render exactly as pcommon.Value.AsString does, floats
// included: otherwise one value mints two series depending on whether it was
// lifted or read back off the record.
func attrString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return logattrs.FloatString(x)
	case nil:
		return ""
	default:
		return fmt.Sprint(x)
	}
}

func (r *Resolver) ruleKey(k string) string {
	if k == SeverityKey {
		return r.Severity
	}
	return r.label(k)
}

// value resolves a numeric key in the same order label does, so a metric's label
// and value name the same attribute.
//
// Ranking is by presence: a present but non-numeric value is a miss, not a
// reason to try a lower rank. The third result is whether label would return
// non-empty for the key.
func (r *Resolver) value(k string) (float64, bool, bool) {
	if attrs.ReservedIdentity(k) {
		if v, ok := r.Resource.Get(k); ok {
			return numeric(v)
		}
		if lv, ok := r.liftedValue(k); ok {
			return liftedNumeric(lv)
		}
		if v, ok := r.Record.Get(k); ok {
			return numeric(v)
		}
		return 0, false, false
	}
	if v, ok := r.Record.Get(k); ok {
		return numeric(v)
	}
	if lv, ok := r.liftedValue(k); ok {
		return liftedNumeric(lv)
	}
	v, ok := r.Resource.Get(k)
	if !ok {
		return 0, false, false
	}
	return numeric(v)
}

// liftedNumeric is numeric() for a lifted attribute's Go value.
func liftedNumeric(lv any) (float64, bool, bool) {
	switch x := lv.(type) {
	case float64:
		return x, true, true
	case int64:
		return float64(x), true, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil, x != ""
	case nil:
		return 0, false, false
	default:
		return 0, false, attrString(x) != ""
	}
}

// numeric converts v and reports whether it renders non-empty.
func numeric(v pcommon.Value) (float64, bool, bool) {
	switch v.Type() {
	case pcommon.ValueTypeDouble:
		return v.Double(), true, true
	case pcommon.ValueTypeInt:
		return float64(v.Int()), true, true
	default:
		s := v.AsString()
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil, s != ""
	}
}

// LowerSeverity normalises a record's severity text for SeverityKey selectors.
// The constants cover enrich's levels and journald's syslog texts, so the usual
// input costs no allocation.
func LowerSeverity(s string) string {
	switch s {
	case "":
		return ""
	case "TRACE", "trace":
		return "trace"
	case "DEBUG", "debug":
		return "debug"
	case "INFO", "info":
		return "info"
	case "NOTICE", "notice":
		return "notice"
	case "WARN", "warn":
		return "warn"
	case "WARNING", "warning":
		return "warning"
	case "ERROR", "error":
		return "error"
	case "ERR", "err":
		return "err"
	case "CRIT", "crit":
		return "crit"
	case "ALERT", "alert":
		return "alert"
	case "EMERG", "emerg":
		return "emerg"
	case "FATAL", "fatal":
		return "fatal"
	}
	// Return already-lower input unchanged, to avoid the allocation. strings.ToLower
	// was measured slower (BenchmarkLowerSeverity).
	upper := -1
	for i := 0; i < len(s); i++ {
		if 'A' <= s[i] && s[i] <= 'Z' {
			upper = i
			break
		}
	}
	if upper < 0 {
		return s
	}
	out := make([]byte, len(s))
	copy(out, s[:upper])
	for i := upper; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		out[i] = c
	}
	return string(out)
}

// RecordSeverity resolves __severity__ for a record: the lowercased SeverityText,
// else the severity-NUMBER band's base word. Ingest needs the fallback, since an
// SDK may legally set only the number.
func RecordSeverity(lr plog.LogRecord) string {
	if s := lr.SeverityText(); s != "" {
		return LowerSeverity(s)
	}
	n := lr.SeverityNumber()
	switch {
	case n < plog.SeverityNumberTrace || n > plog.SeverityNumberFatal4:
		return ""
	case n <= plog.SeverityNumberTrace4:
		return "trace"
	case n <= plog.SeverityNumberDebug4:
		return "debug"
	case n <= plog.SeverityNumberInfo4:
		return "info"
	case n <= plog.SeverityNumberWarn4:
		return "warn"
	case n <= plog.SeverityNumberError4:
		return "error"
	default:
		return "fatal"
	}
}
