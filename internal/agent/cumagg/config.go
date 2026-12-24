// SPDX-License-Identifier: MIT

package cumagg

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/config"
)

// ParseStaleAfter reads an operator's staleAfter; field is the config path for
// the error message. Empty takes def, "0" disables eviction, and a negative or
// unparseable value is an error: clamping a negative to zero would silently turn
// the cardinality cap into a one-way latch.
//
// def is returned alongside every error, so a constructor can keep aggregating
// while Validate reports the value.
func ParseStaleAfter(field, value string, def time.Duration) (time.Duration, error) {
	d, err := config.Duration(field, value, def, config.ZeroDisables())
	if err != nil {
		return def, fmt.Errorf("%w (use \"0\" to disable eviction)", err)
	}
	return d, nil
}

// ResolveStaleAfter is ParseStaleAfter for a constructor: it falls back to def
// rather than refusing to aggregate, and warns so that the applied policy is
// never silently different from the configured one.
func ResolveStaleAfter(field, value string, def time.Duration, log *slog.Logger) time.Duration {
	d, err := ParseStaleAfter(field, value, def)
	if err != nil {
		if log == nil {
			log = slog.Default()
		}
		log.Warn(field+" is invalid; using the default eviction age", "error", err, "staleAfter", d)
	}
	return d
}

// ValidateBuckets checks histogram bucket bounds (in seconds): positive and
// strictly increasing, as OTLP requires of ExplicitBounds. field names the
// config key for the message.
func ValidateBuckets(field string, bounds []float64) error {
	var prev float64
	for i, b := range bounds {
		if b <= 0 {
			return fmt.Errorf("%s[%d] = %v (want > 0, in seconds)", field, i, b)
		}
		if i > 0 && b <= prev {
			return fmt.Errorf("%s must be strictly increasing (%v after %v)", field, b, prev)
		}
		prev = b
	}
	return nil
}

// Builtins is the set of label names an aggregator owns itself. A configured
// dimension colliding with one is DROPPED: it would overwrite the real label
// while the series keys still differ, giving duplicate series in one payload.
//
// spanmetrics applies it once, to its configured names (Configure).
// servicegraph's label names arrive prefixed on each Edge, so it checks Has
// there.
type Builtins map[string]bool

func NewBuiltins(names ...string) Builtins {
	b := make(Builtins, len(names))
	for _, n := range names {
		b[n] = true
	}
	return b
}

// Has reports whether name is one the aggregator owns.
func (b Builtins) Has(name string) bool { return b[name] }

// Configure returns names, in order, without empty names, built-ins and repeats,
// each of which would render a bad or duplicate attribute. section is the config
// path ("traceMetrics.dimensions").
//
// Drops are logged at Debug (nil log: not at all) because configWarnings already
// warns about them through DimensionWarnings.
//
// A nil Builtins is valid and applies the empty and repeat rules alone.
func (b Builtins) Configure(section string, names []string, log *slog.Logger) []string {
	trace := log != nil && log.Enabled(context.Background(), slog.LevelDebug)
	kept, warns := b.filter(section, names, trace)
	for _, w := range warns {
		log.Debug(w)
	}
	return kept
}

// DimensionWarnings is one sentence for every name Configure drops. It is pure
// so that configWarnings can emit them under -check-config, where no aggregator
// is constructed.
func (b Builtins) DimensionWarnings(section string, names []string) []string {
	_, warns := b.filter(section, names, true)
	return warns
}

func (b Builtins) filter(section string, names []string, report bool) (kept, warns []string) {
	if len(names) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool, len(names))
	kept = make([]string, 0, len(names))
	for i, n := range names {
		var why string
		switch {
		case n == "":
			why = "is empty: there is no attribute to resolve, and rendering it would put an attribute with an empty KEY on every data point"
		case b.Has(n):
			why = "collides with a label every data point already carries (" + b.list() + "): rendering it too would overwrite the real label and render two series identically"
		case seen[n]:
			why = "repeats an earlier entry"
		default:
			seen[n] = true
			kept = append(kept, n)
			continue
		}
		if report {
			warns = append(warns, fmt.Sprintf("%s[%d] %q is ignored: it %s", section, i, n, why))
		}
	}
	return kept, warns
}

func (b Builtins) list() string {
	return strings.Join(slices.Sorted(maps.Keys(b)), ",")
}
