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

type durOpts struct {
	positive bool
	why      string
}

type DurationOption func(*durOpts)

// ZeroDisables states that an explicit "0" turns the feature off. It is the
// default, spelled out for the reader of a call site.
func ZeroDisables() DurationOption { return func(o *durOpts) { o.positive = false } }

// Positive requires a value strictly greater than zero. why says what a zero would
// do, and lands in the error message.
func Positive(why string) DurationOption {
	return func(o *durOpts) {
		o.positive = true
		o.why = why
	}
}

// Duration parses an optional Go-duration config string, taking def for "". A
// negative value is always an error, and an explicit "0" is legal unless Positive.
//
// field is the config path as an operator spells it ("tailSampling.decisionWait"),
// which every error names.
func Duration(field, value string, def time.Duration, opts ...DurationOption) (time.Duration, error) {
	var o durOpts
	for _, opt := range opts {
		opt(&o)
	}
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
	if o.positive && d == 0 {
		if o.why != "" {
			return 0, fmt.Errorf("%s must be greater than zero (%s)", field, o.why)
		}
		return 0, fmt.Errorf("%s must be greater than zero", field)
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
