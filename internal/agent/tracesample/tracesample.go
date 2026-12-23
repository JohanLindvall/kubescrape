// SPDX-License-Identifier: MIT

// Package tracesample drops ingested spans before they are forwarded: a
// probabilistic sampler with guard rails (keep errors, keep slow spans, cap
// spans/second). In the trace tier's owner chain it must sit below the
// spanmetrics and service-graph taps, which derive their metrics from every span.
//
// The probability decision is deterministic per trace ID (tracehash), so a trace
// samples the same way on every shard and on every retry.
package tracesample

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tracehash"
	"github.com/JohanLindvall/kubescrape/internal/config"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Config is the agent config's traceSampling section.
type Config struct {
	// Probability keeps this fraction of traces (by trace ID). 1 (and the
	// zero value, treated as "unset") keeps everything.
	Probability float64 `json:"probability"`
	// KeepErrors keeps spans with status ERROR regardless of the probability
	// decision (default true).
	KeepErrors *bool `json:"keepErrors,omitempty"`
	// KeepSlowerThan keeps spans at least this slow regardless of the
	// probability decision (a Go duration such as "2s"; empty/0 disables).
	//
	// A string because the config decoder cannot parse "2s" into a time.Duration.
	KeepSlowerThan string `json:"keepSlowerThan,omitempty"`
	// MaxSpansPerSecond caps forwarded spans after sampling, guard-rail keeps
	// included; excess spans are dropped and counted (0 = uncapped). A sender's
	// retry spends the budget again, so the effective cap can be stricter.
	MaxSpansPerSecond float64 `json:"maxSpansPerSecond,omitempty"`

	// Logger is wiring, not config; nil means slog.Default().
	Logger *slog.Logger `json:"-"`
}

// Enabled reports whether the config asks for any sampling at all.
func (c Config) Enabled() bool {
	return (c.Probability > 0 && c.Probability < 1) || c.MaxSpansPerSecond > 0
}

// SlowerThan parses KeepSlowerThan; empty or zero disables the guard rail.
// Exported so that configWarnings (cmd/kubescrape-agent) reads the field exactly
// as the sampler does.
func (c Config) SlowerThan() (time.Duration, error) {
	return config.Duration("traceSampling.keepSlowerThan", c.KeepSlowerThan, 0, config.ZeroDisables())
}

// KeepsErrors reports whether the keepErrors guard rail is armed (unset means
// on). Exported for the same reason as SlowerThan.
func (c Config) KeepsErrors() bool { return c.KeepErrors == nil || *c.KeepErrors }

// Validate reports a malformed config, so a bad value fails startup with a
// clear message instead of silently disabling the guard rail.
func (c Config) Validate() error {
	// A percentage (50 for 50%) must fail here: Enabled() would read it as
	// out of range and switch sampling off silently.
	if c.Probability < 0 || c.Probability > 1 {
		return fmt.Errorf("probability %v is not a fraction in [0,1] (50%% is 0.5, not 50)", c.Probability)
	}
	if c.MaxSpansPerSecond < 0 {
		return fmt.Errorf("maxSpansPerSecond %v is negative", c.MaxSpansPerSecond)
	}
	_, err := c.SlowerThan()
	return err
}

// Exporter is the downstream trace exporter (otlpexport.Client and Buffered
// satisfy it).
type Exporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// Sampler filters spans and forwards the remainder.
type Sampler struct {
	next      Exporter
	threshold uint64 // tracehash.Threshold(probability); Keep compares the hashed id
	keepErr   bool
	slow      time.Duration

	// bucket enforces MaxSpansPerSecond; rate is kept for the is-a-cap-configured
	// checks.
	rate   float64
	bucket *tracehash.Bucket
	now    func() time.Time // injectable for tests

	log *slog.Logger
	// rateWarn throttles the spans/second-cap warning: at the cap every payload
	// takes that path.
	rateWarn logdedupe.Throttle
}

// New builds a Sampler in front of next.
func New(cfg Config, next Exporter) *Sampler {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	slow, err := cfg.SlowerThan() // validated at startup via Validate
	if err != nil {
		// Validate normally catches this. Refusing would stop traces over a typo,
		// but a disabled guard rail must not be silent.
		log.Warn("traceSampling.keepSlowerThan is unparseable; the keep-slow guard rail is disabled",
			"error", err, "keepSlowerThan", cfg.KeepSlowerThan)
	}
	p := cfg.Probability
	if p <= 0 || p > 1 {
		if cfg.Probability != 0 {
			// Validate normally catches this; shipping every span when a fraction
			// was asked for must not be silent.
			log.Warn("traceSampling.probability is not a fraction in (0,1]; keeping every trace",
				"probability", cfg.Probability)
		}
		p = 1
	}
	s := &Sampler{
		next:    next,
		keepErr: cfg.KeepsErrors(),
		slow:    slow,
		rate:    cfg.MaxSpansPerSecond,
		bucket:  tracehash.NewBucket(cfg.MaxSpansPerSecond),
		now:     time.Now,
		log:     log,
	}
	s.threshold = tracehash.Threshold(p)
	return s
}

// ExportTraces drops unsampled spans and forwards the remainder. A payload
// sampled down to nothing is acked without a send.
//
// td must not be mutated: the spanmetrics tap above aggregates from it after a
// successful forward, so pruning in place would hide the dropped spans from it.
func (s *Sampler) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if !s.wouldDrop(td) {
		return s.next.ExportTraces(ctx, td)
	}
	// Drops are counted only after the forward succeeds; otherwise every retry of
	// a failed payload would count the same spans again.
	out, byProb, byRate := s.sampled(td)
	if out.ResourceSpans().Len() == 0 {
		s.countDropped(byProb, byRate)
		return nil
	}
	if err := s.next.ExportTraces(ctx, out); err != nil {
		return err
	}
	s.countDropped(byProb, byRate)
	return nil
}

// sampled copies only the surviving spans into a new payload and returns it with
// the two drop tallies. Copying is the whole cost of this path, so dropped spans
// must not be copied. The rate bucket is spent per span in payload order.
func (s *Sampler) sampled(td ptrace.Traces) (ptrace.Traces, int, int) {
	out := ptrace.NewTraces()
	var byProb, byRate int
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		var dstRS ptrace.ResourceSpans
		haveRS := false
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			ss := sss.At(j)
			var dstSS ptrace.ScopeSpans
			haveSS := false
			spans := ss.Spans()
			for k := 0; k < spans.Len(); k++ {
				sp := spans.At(k)
				if !s.keep(sp) {
					byProb++
					continue
				}
				if s.rate > 0 && !s.allow() {
					byRate++
					continue
				}
				if !haveRS {
					dstRS = out.ResourceSpans().AppendEmpty()
					rs.Resource().CopyTo(dstRS.Resource())
					dstRS.SetSchemaUrl(rs.SchemaUrl())
					haveRS = true
				}
				if !haveSS {
					dstSS = dstRS.ScopeSpans().AppendEmpty()
					ss.Scope().CopyTo(dstSS.Scope())
					dstSS.SetSchemaUrl(ss.SchemaUrl())
					haveSS = true
				}
				sp.CopyTo(dstSS.Spans().AppendEmpty())
			}
		}
	}
	return out, byProb, byRate
}

// countDropped publishes the tallies of the pass that shipped; a retry re-bills
// the bucket, so an earlier pass may have dropped a different subset.
func (s *Sampler) countDropped(byProb, byRate int) {
	if byProb > 0 {
		obs.TraceSpansDropped.WithLabelValues("probability").Add(float64(byProb))
	}
	if byRate > 0 {
		obs.TraceSpansDropped.WithLabelValues("rate").Add(float64(byRate))
		// Only the rate cap warns: probability drops are the feature working, but
		// the cap cuts traces in half and is fixed by changing a number.
		if s.rateWarn.Allow(rateWarnEvery) {
			s.log.Warn("the traceSampling.maxSpansPerSecond cap is dropping spans, so traces are shipping incomplete; the cap is a per-span safety valve and does not respect trace boundaries",
				"dropped", byRate, "maxSpansPerSecond", s.rate)
		}
	}
}

// rateWarnEvery re-warns while the spans/second cap keeps biting.
const rateWarnEvery = time.Minute

// wouldDrop reports whether any span in td would be dropped, so the all-kept case
// can skip the copy. The probability scan must come first: consume charges the
// whole payload, which is right only when every span ships.
func (s *Sampler) wouldDrop(td ptrace.Traces) bool {
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		sss := rss.At(i).ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			spans := sss.At(j).Spans()
			for k := 0; k < spans.Len(); k++ {
				if !s.keep(spans.At(k)) {
					return true
				}
			}
		}
	}
	if s.rate > 0 && !s.consume(float64(td.SpanCount())) {
		// The copying path bills and drops span by span.
		return true
	}
	return false
}

// keep is the per-span decision (rate cap excluded).
func (s *Sampler) keep(sp ptrace.Span) bool {
	if s.keepErr && sp.Status().Code() == ptrace.StatusCodeError {
		return true
	}
	// A zero start is OTLP's "unknown"; measured, it would look decades slow and
	// always be kept. An overflowing duration converts to a negative one and falls
	// through to the hash.
	if s.slow > 0 && sp.StartTimestamp() != 0 && sp.EndTimestamp() > sp.StartTimestamp() &&
		time.Duration(sp.EndTimestamp()-sp.StartTimestamp()) >= s.slow {
		return true
	}
	return tracehash.Keep(sp.TraceID(), s.threshold)
}

// consume takes n tokens if the bucket holds them all. The all-kept fast path
// must pay through it: only checking the balance would let payloads smaller than
// the bucket bypass the cap. It must use s.now, the injectable clock.
func (s *Sampler) consume(n float64) bool {
	return s.bucket.TakeExact(n, s.now())
}

// allow consumes one rate-cap token.
func (s *Sampler) allow() bool { return s.consume(1) }
