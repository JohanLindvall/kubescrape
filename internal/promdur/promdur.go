// SPDX-License-Identifier: MIT

// Package promdur parses prometheus-operator's duration syntax: the CRD language (`y`,
// `w`, `d`, `h`, `m`, `s`, `ms`, largest unit first, e.g. "1d12h"), falling back to Go's
// parser, which rejects y/w/d but takes fractions.
//
// The metadata service's monitor merge and the agent's scraper must both read intervals
// through it, and agree on which are usable (Interval). Otherwise the service could serve
// a "finer" interval that the agent reads differently or discards.
//
// Go-duration config strings belong to internal/config's Duration instead.
package promdur

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"
)

// Interval parses a monitor's interval or scrapeTimeout and reports whether it is USABLE:
// it parsed and is positive.
func Interval(s string) (time.Duration, bool) {
	d, err := Parse(s)
	return d, err == nil && d > 0
}

// Parse parses one prometheus-operator duration value. "0" and an empty string parse to
// (0, nil). The fallback to time.ParseDuration accepts negatives; callers needing a
// positive value use Interval.
func Parse(s string) (time.Duration, error) {
	if s == "0" {
		return 0, nil
	}
	m := promDurationRE.FindStringSubmatch(s)
	if m == nil {
		return time.ParseDuration(s)
	}
	units := [...]time.Duration{
		365 * 24 * time.Hour, // y, as prometheus/common/model defines it
		7 * 24 * time.Hour,   // w
		24 * time.Hour,       // d
		time.Hour,            // h
		time.Minute,          // m
		time.Second,          // s
		time.Millisecond,     // ms
	}
	var out time.Duration
	for i, u := range units {
		g := m[i+1]
		if g == "" {
			continue
		}
		n, err := strconv.ParseInt(g, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("duration %q: %w", s, err)
		}
		// The CRD admits any magnitude, and a wrapped value could look like a tiny valid
		// duration, such as a timeout every scrape exceeds. Check each term and the sum.
		if n > math.MaxInt64/int64(u) {
			return 0, fmt.Errorf("duration %q: overflows time.Duration", s)
		}
		term := time.Duration(n) * u
		if out > math.MaxInt64-term {
			return 0, fmt.Errorf("duration %q: overflows time.Duration", s)
		}
		out += term
	}
	return out, nil
}

// promDurationRE mirrors prometheus-operator's Duration validation pattern.
var promDurationRE = regexp.MustCompile(`^(?:([0-9]+)y)?(?:([0-9]+)w)?(?:([0-9]+)d)?(?:([0-9]+)h)?(?:([0-9]+)m)?(?:([0-9]+)s)?(?:([0-9]+)ms)?$`)
