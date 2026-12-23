// SPDX-License-Identifier: MIT

package logchain

// The per-record chain shared by every log producer:
//
//	scrub -> lift line attributes -> stamp -> enrich -> log-metrics -> rules
//
// Building the resource, grouping, and offset/cursor bookkeeping stay with the
// producer.
//
// Nothing here may allocate per record: Producer is an interface because
// closures would allocate, and the bind cache is keyed by a type parameter so
// its key is not boxed.

import (
	"log/slog"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logenrich"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// Config is the part of a producer's configuration the chain runs. Every field
// is optional; a zero Config emits records unchanged.
type Config struct {
	// Scrub redacts secrets from the body. It runs first because lifted
	// attributes, exception.stacktrace and metric labels are all copied from
	// the body. nil also when the producer scrubs before building its entry.
	Scrub *logscrub.Scrubber
	// LogAttrs lifts configured keys off the line. Line returns the result
	// because its resource and scope halves drive the producer's grouping.
	LogAttrs *logattrs.Extractor
	// Enrich parses metadata out of the line (timestamp, severity, trace ids,
	// exception fields) onto the record.
	Enrich bool
	// LogMetrics observes every record once, kept or dropped, so a metric
	// counting errors survives a rule that drops the lines. Once per RECORD:
	// a redelivered one is not observed again (Input.Observed).
	LogMetrics *metrics.DynamicMetricSet
	// Rules is the global ordered keep/drop/sample chain, evaluated last.
	Rules *logline.LineFilter
}

// CountsRecords reports whether this configuration moves any counter whose unit
// is a record, i.e. any that Input.Observed gates. Keep the two in step: one
// missed here is re-counted on every redelivery.
func (c Config) CountsRecords() bool {
	return c.LogMetrics != nil || c.Rules != nil || c.Scrub != nil || c.Enrich
}

// Producer is the half of record building that stays with the pipeline.
type Producer interface {
	// Dest returns the slice a kept record lands in. Called at most once per
	// Emit and only for a kept record, so a producer that groups lazily never
	// creates a ResourceLogs for a dropped one.
	Dest() plog.LogRecordSlice
	// Stamp fills in what the producer knows: timestamps, body, severity and
	// its own record attributes. Called before every other step in Emit.
	Stamp(plog.LogRecord)
}

// Input is one record's varying half.
//
// K keys the bound-metric cache: a value the producer already has that
// identifies the resource.
type Input[K comparable] struct {
	// Body is the line as Line returned it.
	Body string
	// Lifted is Line's extraction result. The Log half goes on the record;
	// the Resource half feeds the resolver (Resolver.SetLifted).
	Lifted logattrs.Result
	// Resource is what metric labels and rule keys resolve against, and what
	// log-metrics bind to.
	Resource pcommon.Map
	// BoundKey identifies Resource in the bind cache, so the resource is
	// hashed once per group per flush.
	BoundKey K
	// PodRules are this record's own rules, evaluated before the global chain:
	// a pod drop is final, a pod keep still faces the global rules.
	PodRules *logline.LineFilter
	// Observed says an earlier pass over the same bytes already counted this
	// record. It is still built and the rules still run (their verdict may
	// differ this time), but no counter whose unit is a record moves:
	// LogMetrics, obs.LogRulesDropped, obs.LogEnriched,
	// obs.LogEnrichTimeRejected, and obs.LogScrubbed (through Line). Otherwise
	// a producer that re-reads a failed batch multiplies them by the number of
	// export attempts.
	//
	// Counters a producer moves while reading, before a record exists, are not
	// gated: they count passes over bytes.
	//
	// Set it only where the bytes provably went through the chain before: a
	// false positive loses observations, a false negative only repeats them.
	Observed bool
}

// promiseWarn throttles the perRecordRules drift warning in Emit.
var promiseWarn logdedupe.Throttle

// Chain holds the per-flush state: the key resolver with its closures bound
// once, the one-record scratch slice, and the bound log-metric handles.
type Chain[K comparable] struct {
	cfg      Config
	resolver *Resolver
	scratch  plog.LogRecordSlice
	bound    map[K]metrics.BoundResource
	// rules is true when some record in this batch may be dropped, so records
	// are built in scratch.
	rules bool
}

// NewChain prepares one flush's chain state.
//
// perRecordRules says some record in this batch may carry Input.PodRules. A
// caller that wrongly says false costs one allocation (Emit upgrades the chain),
// not a panic on the goroutine tailing every file on the node.
func NewChain[K comparable](cfg Config, perRecordRules bool) *Chain[K] {
	c := &Chain[K]{cfg: cfg, rules: cfg.Rules != nil || perRecordRules}
	if c.cfg.LogMetrics != nil || c.rules {
		c.resolver = New()
	}
	if c.cfg.LogMetrics != nil {
		c.bound = make(map[K]metrics.BoundResource, 4)
	}
	if c.rules {
		// Build in scratch and move only kept records, so a drop never
		// materialises a record in the payload.
		c.scratch = plog.NewLogRecordSlice()
	}
	return c
}

// Line scrubs the body and extracts its attributes. Separate from Emit because
// the caller needs the resource and scope halves to pick the record's group.
// observed is the record's Input.Observed.
func (c *Chain[K]) Line(body string, observed bool) (string, logattrs.Result) {
	if c.cfg.Scrub != nil {
		if observed {
			body = c.cfg.Scrub.ScrubUncounted(body)
		} else {
			body = c.cfg.Scrub.Scrub(body)
		}
	}
	var extracted logattrs.Result
	if c.cfg.LogAttrs != nil {
		extracted = c.cfg.LogAttrs.Extract(body)
	}
	return body, extracted
}

// Emit builds one record and reports whether it was kept. On false the rules
// dropped it: the producer must still advance its offsets.
func (c *Chain[K]) Emit(p Producer, in Input[K]) bool {
	scratched := c.cfg.Rules != nil || in.PodRules != nil
	if scratched && !c.rules {
		// The perRecordRules promise was broken; no data is lost, so warn about
		// the drift rather than count it.
		if promiseWarn.Allow(time.Minute) {
			slog.Warn("a log producer said no record would carry its own rules and one did; the chain " +
				"upgraded itself, which costs one allocation per flush — the producer's pre-pass has drifted " +
				"from what it hands the chain")
		}
		c.rules = true
		c.scratch = plog.NewLogRecordSlice()
		if c.resolver == nil {
			c.resolver = New()
		}
	}
	var lr plog.LogRecord
	if scratched {
		lr = c.scratch.AppendEmpty()
	} else {
		lr = p.Dest().AppendEmpty()
	}
	p.Stamp(lr)
	logattrs.Put(lr.Attributes(), in.Lifted.Log)
	if c.cfg.Enrich {
		if in.Observed {
			logenrich.ApplyUncounted(lr, in.Body)
		} else {
			logenrich.Apply(lr, in.Body)
		}
	}
	if c.cfg.LogMetrics != nil && !in.Observed {
		// Leave the severity as it was: __severity__ is a rule key only.
		bm, ok := c.bound[in.BoundKey]
		if !ok {
			bm = c.cfg.LogMetrics.Bind(in.Resource)
			c.bound[in.BoundKey] = bm
		}
		c.resolver.Set(lr.Attributes(), in.Resource, c.resolver.Severity)
		c.resolver.SetLifted(in.Lifted.Resource)
		bm.Add(c.resolver.ValueFn(), c.resolver.LabelFn(), in.Body)
	}
	if !scratched {
		return true
	}
	// After enrichment, so __severity__ is the enriched severity.
	c.resolver.Set(lr.Attributes(), in.Resource, RecordSeverity(lr))
	c.resolver.SetLifted(in.Lifted.Resource)
	keep := in.PodRules == nil || in.PodRules.Keep(c.resolver.RuleFn(), in.Body)
	if keep && c.cfg.Rules != nil {
		keep = c.cfg.Rules.Keep(c.resolver.RuleFn(), in.Body)
	}
	if keep {
		c.scratch.MoveAndAppendTo(p.Dest())
		return true
	}
	c.scratch.RemoveIf(func(plog.LogRecord) bool { return true })
	// Only the first pass counts, so a record whose verdict differs on a re-read
	// is tallied by its first verdict. A `sample` rule does that on every rewind,
	// since its verdict comes from a counter, not the bytes. The error stays
	// within one batch however long the outage; counting every pass would grow
	// with the number of attempts.
	if !in.Observed {
		obs.LogRulesDropped.Inc()
	}
	return false
}

// Prune drops the ResourceLogs and ScopeLogs the rules left empty, for producers
// that create their group before Emit.
func Prune(ld plog.Logs) {
	ld.ResourceLogs().RemoveIf(func(rl plog.ResourceLogs) bool {
		rl.ScopeLogs().RemoveIf(func(sl plog.ScopeLogs) bool { return sl.LogRecords().Len() == 0 })
		return rl.ScopeLogs().Len() == 0
	})
}
