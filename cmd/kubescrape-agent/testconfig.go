// SPDX-License-Identifier: MIT

package main

// -test-config: offline tests of the log pipeline configuration. Cases run through
// the compiled chains a real start builds, and nothing is acquired.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// configTests is the -test-config file: named cases of one input line each.
type configTests struct {
	Tests []configTestCase `json:"tests"`
}

type configTestCase struct {
	Name string `json:"name"`
	// Line is the raw log line fed through the pipeline.
	Line string `json:"line"`
	// Resource are resource attributes visible to selectors and labels.
	Resource map[string]string `json:"resource,omitempty"`
	Expect   configExpect      `json:"expect"`
}

type configExpect struct {
	// Kept asserts whether the record survives logs.rules AND the logs
	// transform (nil = must be kept).
	Kept *bool `json:"kept,omitempty"`
	// Body asserts the exact post-scrub body.
	Body string `json:"body,omitempty"`
	// Severity asserts the enriched severity text, case-insensitively.
	Severity string `json:"severity,omitempty"`
	// Attributes assert a SUBSET of the record's attributes (enriched +
	// logAttributes-lifted), compared as strings.
	Attributes map[string]string `json:"attributes,omitempty"`
	// Metrics assert that each named logMetrics rule observed the line (a
	// subset — unlisted metrics are not constrained).
	Metrics []string `json:"metrics,omitempty"`
}

// runConfigTests runs the cases, reporting each failure; a non-nil error means at
// least one failed. cc must be what compileConfig compiled for cfg, so that the
// chains tested are the ones a real start builds.
func runConfigTests(cfg agentConfig, cc *compiledConfig, testsFile string, log *slog.Logger) error {
	raw, err := os.ReadFile(testsFile)
	if err != nil {
		return err
	}
	var tests configTests
	if err := yaml.UnmarshalStrict(raw, &tests); err != nil {
		return fmt.Errorf("%s: %w", testsFile, err)
	}
	if len(tests.Tests) == 0 {
		return fmt.Errorf("%s: no tests", testsFile)
	}

	failed := 0
	for i, tc := range tests.Tests {
		name := tc.Name
		if name == "" {
			name = fmt.Sprintf("case %d", i)
		}
		problems := runConfigCase(cfg, cc.scrub, cc.logAttrs, cc.logRules, cc.transforms, tc)
		if len(problems) == 0 {
			log.Info("test-config PASS", "case", name)
			continue
		}
		failed++
		for _, p := range problems {
			log.Error("test-config FAIL", "case", name, "reason", p)
		}
	}
	if failed > 0 {
		return fmt.Errorf("test-config: %d of %d cases failed", failed, len(tests.Tests))
	}
	log.Info("test-config: all cases passed", "cases", len(tests.Tests))
	return nil
}

// captureProducer is the harness's logchain.Producer: a kept record lands in dest,
// stamped with only its body.
type captureProducer struct {
	dest plog.LogRecordSlice
	body string
}

func (c *captureProducer) Dest() plog.LogRecordSlice { return c.dest }
func (c *captureProducer) Stamp(lr plog.LogRecord)   { lr.Body().SetStr(c.body) }

// runConfigCase pushes one line through the per-record chain every log producer
// runs (logchain.Chain) and returns the assertion failures.
//
// The chain runs twice: without the rules, so that a dropped record can still be
// asserted on, and with them for the verdict. Transforms run after the chain, as
// they do at the exporter.
func runConfigCase(cfg agentConfig, scrubber *logscrub.Scrubber, extractor *logattrs.Extractor,
	rules *logline.LineFilter, transforms *transform.Program, tc configTestCase) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	// A fresh set per case keeps cases independent. Build it whenever the config
	// has the section, not only for metric assertions: the transforms'
	// emit_metric needs it too.
	var set *metrics.DynamicMetricSet
	if cfg.LogMetrics != nil {
		var err error
		if set, err = compileLogMetrics(cfg.LogMetrics); err != nil {
			fail("compiling logMetrics: %v", err)
		}
	}
	if len(tc.Expect.Metrics) > 0 && set == nil {
		fail("expect.metrics set but the config has no logMetrics section")
	}

	base := logchain.Config{Scrub: scrubber, LogAttrs: extractor, Enrich: *enrichOn}
	observe := base
	observe.LogMetrics = set
	chain := logchain.NewChain[struct{}](observe, false)

	body, ext := chain.Line(tc.Line, false)
	if tc.Expect.Body != "" && body != tc.Expect.Body {
		fail("body = %q, want %q", body, tc.Expect.Body)
	}

	// The payload as the tailer's grouper builds it. Not modelled: the tailer's
	// per-entry facts (log.iostream, log.truncated, log.multiline.match,
	// log.file.*) and pod-annotation rules, so a rule keyed on one is outside
	// what this harness can prove.
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	for k, v := range tc.Resource {
		rl.Resource().Attributes().PutStr(k, v)
	}
	logattrs.Put(rl.Resource().Attributes(), ext.Resource)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName(tailer.ScopeName)
	sl.Scope().SetVersion(obs.ScopeVersion)
	logattrs.Put(sl.Scope().Attributes(), ext.Scope)

	// Metric labels and rule keys resolve against the case resource plus the
	// lifted resource attributes, as in every producer.
	in := logchain.Input[struct{}]{Body: body, Lifted: ext, Resource: rl.Resource().Attributes()}
	chain.Emit(&captureProducer{dest: sl.LogRecords(), body: body}, in)
	lr := sl.LogRecords().At(0)

	if tc.Expect.Severity != "" && !strings.EqualFold(lr.SeverityText(), tc.Expect.Severity) {
		fail("severity = %q, want %q", lr.SeverityText(), tc.Expect.Severity)
	}
	for k, want := range tc.Expect.Attributes {
		v, ok := lr.Attributes().Get(k)
		if !ok {
			fail("attribute %q missing", k)
		} else if v.AsString() != want {
			fail("attribute %q = %q, want %q", k, v.AsString(), want)
		}
	}

	// The verdict pass, then the logs transform — kept reflects both.
	kept := true
	if rules != nil {
		ruled := base
		ruled.Rules = rules
		verdict := logchain.NewChain[struct{}](ruled, false)
		kept = verdict.Emit(&captureProducer{dest: plog.NewLogRecordSlice(), body: body}, in)
	}
	if kept && transforms != nil {
		sink := &captureLogs{}
		w := transform.Wrap(sink, nil, transforms)
		if set != nil {
			// As run() wires it. Guarded because a nil set boxed into the interface
			// would defeat the builtin's nil check.
			w.SetMetricEmitter(set)
		}
		if err := w.ExportLogs(context.Background(), ld); err != nil {
			fail("logs transform: %v", err)
		} else {
			kept = sink.records > 0
		}
	}

	// After the transforms, so that a metric a script emitted can be asserted:
	// firedMetricNames consumes the set.
	if set != nil {
		fired := firedMetricNames(set)
		for _, want := range tc.Expect.Metrics {
			if !fired[*logsMetricsPrefix+want] && !fired[want] {
				fail("metric %q did not observe the line (fired: %v)", want, slices.Sorted(maps.Keys(fired)))
			}
		}
	}
	wantKept := tc.Expect.Kept == nil || *tc.Expect.Kept
	if kept != wantKept {
		fail("kept = %v, want %v", kept, wantKept)
	}
	return problems
}

// firedMetricNames exports the set once and returns the metric names that
// carry data points.
func firedMetricNames(set *metrics.DynamicMetricSet) map[string]bool {
	sink := &captureMetrics{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = set.Export(ctx, sink, 0)
	return sink.names
}

// captureLogs counts records "exported" by the transform wrapper.
type captureLogs struct{ records int }

func (c *captureLogs) ExportLogs(_ context.Context, ld plog.Logs) error {
	c.records += ld.LogRecordCount()
	return nil
}

func (c *captureLogs) ExportMetrics(context.Context, pmetric.Metrics) error {
	return errors.New("unused")
}

// captureMetrics records exported metric names.
type captureMetrics struct{ names map[string]bool }

func (c *captureMetrics) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	if c.names == nil {
		c.names = map[string]bool{}
	}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				c.names[ms.At(k).Name()] = true
			}
		}
	}
	return nil
}
