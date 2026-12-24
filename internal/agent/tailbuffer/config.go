// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"errors"
	"fmt"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/config"
)

// Defaults, sized for a shard with a ~1 GiB limit. A buffered span costs ~365 B to ~1
// KiB (BenchmarkReceiveExistingTrace), plus ~320 B for a bare resource to ~1 KiB for an
// enriched one per (pushed payload, trace) group (BenchmarkAssembleByPushSize), so
// maxSpans 200k is ~100-300 MiB. memory.go checks it against the container's real limit
// at startup:
//
//	maxSpans x 1 KiB must fit in a quarter of the pod's memory limit.
//
// A shard receiving R spans/second holds up to R * (decisionWait + tick) spans, plus R
// * the decision loop's export time when the collector is slow. Above a pod's budget
// the answer is more shards, not a bigger maxSpans, which raises the odds of an OOM
// that loses the whole buffer.
const (
	defaultDecisionWait     = 5 * time.Second
	defaultMaxTraces        = 100_000
	defaultMaxSpansPerTrace = 1_000
	defaultMaxSpans         = 200_000
	defaultCacheSize        = 100_000
	defaultCacheTTL         = time.Minute
)

// Config is the agent config's tailSampling section: the policy list plus this layer's
// own memory and timing knobs.
//
// Every duration is a STRING, never a time.Duration: the YAML decoder accepts only a
// raw nanosecond integer for that type, and a decode error rejects the WHOLE agent
// config.
type Config struct {
	// Config is the policy list, evaluated in order, first match wins. The syntax is
	// documented in agent/tailsample's package doc.
	tailsample.Config

	// DecisionWait is how long a trace is held after its FIRST span arrives before it
	// is judged ("5s" by default). Long enough for the slowest span to reach this
	// shard, short enough that the buffer, which a hard kill loses, stays small.
	DecisionWait string `json:"decisionWait,omitempty"`

	// MaxTraces caps distinct traces held at once (100000 default). At the cap the
	// oldest is decided early.
	MaxTraces int `json:"maxTraces,omitempty"`
	// MaxSpansPerTrace caps one trace's buffered spans (1000 default). At the cap the
	// trace is decided on the spans present and its remainder follows the decision
	// through the cache.
	MaxSpansPerTrace int `json:"maxSpansPerTrace,omitempty"`
	// MaxSpans caps the buffer's TOTAL spans (200000 default), which is what determines
	// the process's memory.
	//
	// Budget ~1 KiB per span and keep the product under a QUARTER of the pod's memory
	// limit. Left unset, the default is lowered at startup to what the limit affords;
	// an explicit value is warned about above that budget and refused when the spans
	// alone would need the whole limit.
	MaxSpans int `json:"maxSpans,omitempty"`

	// DecisionCacheSize bounds the verdict cache used for spans arriving after their
	// trace decided (100000 default). At the cap the oldest verdict is evicted, and a
	// later span for it starts a FRESH window.
	DecisionCacheSize int `json:"decisionCacheSize,omitempty"`
	// DecisionCacheTTL is how long a verdict is remembered ("1m" default). A straggler
	// later than this is treated as a new trace.
	DecisionCacheTTL string `json:"decisionCacheTTL,omitempty"`
}

// Enabled reports whether tail sampling is configured. The knobs alone do not enable
// it: with no policies every trace would be dropped.
func (c *Config) Enabled() bool { return c != nil && c.Config.Enabled() }

// Validate reports a malformed section. It touches no clock, filesystem or network, so
// -check-config runs it.
func (c *Config) Validate() error {
	if c == nil {
		return nil
	}
	if !c.Enabled() {
		// Bounds without policies: the section reads as configured and samples nothing.
		if c.DecisionWait != "" || c.MaxTraces != 0 || c.MaxSpans != 0 || c.MaxSpansPerTrace != 0 ||
			c.DecisionCacheSize != 0 || c.DecisionCacheTTL != "" {
			return errors.New("tailSampling has buffer settings but no policies (an evaluator with no policies drops every trace, so the settings would silently sample nothing)")
		}
		return nil
	}
	if err := c.Config.Validate(); err != nil {
		return err
	}
	_, err := c.settings()
	return err
}

// settings resolves the config to its effective values. It is the ONE place a default
// or a bound check lives, so Validate and New cannot disagree.
func (c *Config) settings() (settings, error) {
	s := settings{
		wait:             defaultDecisionWait,
		maxTraces:        defaultMaxTraces,
		maxSpansPerTrace: defaultMaxSpansPerTrace,
		maxSpans:         defaultMaxSpans,
		cacheSize:        defaultCacheSize,
		cacheTTL:         defaultCacheTTL,
	}
	var err error
	if s.wait, err = config.Duration("tailSampling.decisionWait", c.DecisionWait, defaultDecisionWait,
		config.Positive("a zero window decides every trace on its first span")); err != nil {
		return s, err
	}
	if s.cacheTTL, err = config.Duration("tailSampling.decisionCacheTTL", c.DecisionCacheTTL, defaultCacheTTL,
		config.Positive("with no cache every late span re-decides its trace")); err != nil {
		return s, err
	}
	for _, b := range []struct {
		field string
		val   int
		dst   *int
	}{
		{"maxTraces", c.MaxTraces, &s.maxTraces},
		{"maxSpansPerTrace", c.MaxSpansPerTrace, &s.maxSpansPerTrace},
		{"maxSpans", c.MaxSpans, &s.maxSpans},
		{"decisionCacheSize", c.DecisionCacheSize, &s.cacheSize},
	} {
		if b.val < 0 {
			return s, fmt.Errorf("tailSampling.%s %d is negative", b.field, b.val)
		}
		if b.val > 0 {
			*b.dst = b.val
		}
	}
	// Such a trace could never reach the per-trace bound: the ceiling would decide it,
	// and everything else, early.
	if s.maxSpansPerTrace > s.maxSpans {
		return s, fmt.Errorf("tailSampling.maxSpansPerTrace %d is above maxSpans %d (one trace could never fit in the buffer)", s.maxSpansPerTrace, s.maxSpans)
	}
	return s, nil
}

type settings struct {
	wait             time.Duration
	maxTraces        int
	maxSpansPerTrace int
	maxSpans         int
	cacheSize        int
	cacheTTL         time.Duration
}
