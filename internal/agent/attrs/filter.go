// SPDX-License-Identifier: MIT

package attrs

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Filter selects which resource attributes are exported. A key is kept when it
// matches the enable set (or there is none) and does not match the disable set.
// Patterns match the full key ("k8s.pod.label.app" matches `k8s\.pod\.label\..*`
// but not `k8s\.pod`).
//
// A nil *Filter keeps everything.
type Filter struct {
	enable  *regexp.Regexp
	disable *regexp.Regexp
	// keep memoizes the verdict per key, since the filter runs on every attribute
	// of every resource. It is bounded because label keys, which are data, reach
	// it.
	keep *genCache[bool]
}

// maxFilterKeys bounds the memoized verdicts (two generations of it).
const maxFilterKeys = 4096

// NewFilterFromLists compiles a filter from regex lists.
func NewFilterFromLists(enable, disable []string) (*Filter, error) {
	f := &Filter{}
	var err error
	if f.enable, err = compileList(enable); err != nil {
		return nil, fmt.Errorf("enable patterns: %w", err)
	}
	if f.disable, err = compileList(disable); err != nil {
		return nil, fmt.Errorf("disable patterns: %w", err)
	}
	if f.enable == nil && f.disable == nil {
		return nil, nil // keep-everything filters stay nil (no-op fast path)
	}
	f.keep = newGenCache[bool](maxFilterKeys)
	return f, nil
}

func compileList(patterns []string) (*regexp.Regexp, error) {
	var parts []string
	for _, p := range patterns {
		if p = strings.TrimSpace(p); p != "" {
			parts = append(parts, "(?:"+p+")")
		}
	}
	if len(parts) == 0 {
		return nil, nil
	}
	return regexp.Compile("^(?:" + strings.Join(parts, "|") + ")$")
}

// Keep reports whether an attribute key survives the filter.
//
// A refused key is reported at Debug on the memo miss, so rarely more than once. A
// too-narrow enable list strips everything else silently, and this is the only
// explanation an operator gets.
func (f *Filter) Keep(key string) bool {
	if f == nil {
		return true
	}
	if keep, ok := f.keep.load(key); ok {
		return keep
	}
	keep := f.match(key)
	f.keep.store(key, keep)
	if !keep && slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		slog.Debug("resourceAttributes enable/disable removed an attribute key",
			"key", key, "reason", f.refusal(key))
	}
	return keep
}

// refusal says which half of the filter refused the key.
func (f *Filter) refusal(key string) string {
	if f.enable != nil && !f.enable.MatchString(key) {
		return "no enable pattern matched"
	}
	return "a disable pattern matched"
}

// match is Keep's decision without the memo.
func (f *Filter) match(key string) bool {
	if f.enable != nil && !f.enable.MatchString(key) {
		return false
	}
	if f.disable != nil && f.disable.MatchString(key) {
		return false
	}
	return true
}

func (f *Filter) Apply(res pcommon.Resource) {
	if f == nil {
		return
	}
	res.Attributes().RemoveIf(func(key string, _ pcommon.Value) bool {
		return !f.Keep(key)
	})
}
