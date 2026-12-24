// SPDX-License-Identifier: MIT

// Package config holds the primitives every YAML config section needs.
//
// Config durations are strings parsed after decoding: sigs.k8s.io/yaml accepts
// only integer nanoseconds for a time.Duration, and rejects the whole file on
// `wait: 10s`. Duration is the one parser for them. (internal/promdur parses a
// different language, prometheus-operator's `y/w/d`.)
package config

import (
	"fmt"
	"time"
)

// Duration parses an optional Go-duration config string, taking def for "". A
// negative value is an error; an explicit "0" is legal, and usually disables.
//
// field is the config path as an operator spells it ("tailSampling.decisionWait"),
// which every error names.
func Duration(field, value string, def time.Duration) (time.Duration, error) {
	d := def
	if value != "" {
		var err error
		if d, err = time.ParseDuration(value); err != nil {
			return 0, fmt.Errorf("%s %q: %w", field, value, err)
		}
	}
	if d < 0 {
		return 0, fmt.Errorf("%s %q is negative", field, quoted(value, d))
	}
	return d, nil
}

// PositiveDuration is Duration for a setting that also refuses zero. why says what
// a zero would do, and lands in the error message.
func PositiveDuration(field, value string, def time.Duration, why string) (time.Duration, error) {
	d, err := Duration(field, value, def)
	if err != nil {
		return 0, err
	}
	if d == 0 {
		return 0, fmt.Errorf("%s must be greater than zero (%s)", field, why)
	}
	return d, nil
}

// quoted renders the operator's own spelling, or the default when there was none.
func quoted(value string, d time.Duration) string {
	if value != "" {
		return value
	}
	return d.String()
}
