// SPDX-License-Identifier: MIT

// Package transform runs user-defined transformations over OTLP payloads at the
// exporter seam: every batch passes through the active program before buffering, so
// spooled bytes are final and replays are deterministic across reloads.
//
// Programs are Starlark (see engine.go). The transforms file is SEPARATE from the agent
// config and hot-reloads: edits compile, then commit atomically, and a broken edit
// keeps the last good program running.
//
// Cost: one Starlark call per exported BATCH per signal, a prune sweep over every
// record, and, for a payload not marked with Handoff, a deep copy of the batch, which
// dominates. The iterators are lazy, so a script pays only for the records and fields
// it touches.
package transform

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"sigs.k8s.io/yaml"
)

// Config is the transforms file: one optional program per signal.
type Config struct {
	// Each holds one Starlark script defining transform(batch). Empty = passthrough for
	// that signal.
	Logs    string `json:"logs,omitempty"`
	Metrics string `json:"metrics,omitempty"`
	Traces  string `json:"traces,omitempty"`

	// The hook sections (hooks.go), each optional and failing open on script errors.
	//
	// Ingest defines admit(resource), run per pushed resource before enrichment; False
	// removes it.
	Ingest string `json:"ingest,omitempty"`
	// Targets defines target(t), run per fetched scrape target; t.drop() removes it,
	// t.path is writable.
	Targets string `json:"targets,omitempty"`
	// Sample defines decide(trace), the tail-sampling `script` policy body (True
	// samples, False drops, None abstains).
	Sample string `json:"sample,omitempty"`
	// Parse defines parse(line), run per line of plain log sources flagged parseScript;
	// a dict return may set body/severity_text/time_unix_nano.
	Parse string `json:"parse,omitempty"`
}

// Program is a compiled, immutable set of per-signal transforms, swapped atomically on
// reload; in-flight batches finish on the program they started with.
type Program struct {
	logs    *starlarkProgram
	metrics *starlarkProgram
	traces  *starlarkProgram
	ingest  *starlarkProgram
	targets *starlarkProgram
	sample  *starlarkProgram
	parse   *starlarkProgram
	// Hash is the file's content hash, served on /debug/transforms so convergence after
	// a reload is observable.
	Hash string
}

// Compile parses and compiles the whole config; any error rejects ALL of it.
func Compile(raw []byte) (*Program, error) {
	var cfg Config
	if err := yaml.UnmarshalStrict(raw, &cfg); err != nil {
		return nil, fmt.Errorf("transforms file: %w", err)
	}
	p := &Program{Hash: contentHash(raw)}
	for _, sec := range []struct {
		src, signal, fn string
		dst             **starlarkProgram
	}{
		{cfg.Logs, "logs", "transform", &p.logs},
		{cfg.Metrics, "metrics", "transform", &p.metrics},
		{cfg.Traces, "traces", "transform", &p.traces},
		{cfg.Ingest, "ingest", "admit", &p.ingest},
		{cfg.Targets, "targets", "target", &p.targets},
		{cfg.Sample, "sample", "decide", &p.sample},
		{cfg.Parse, "parse", "parse", &p.parse},
	} {
		if sec.src == "" {
			continue
		}
		var err error
		if *sec.dst, err = compileStarlarkFn(sec.signal, sec.src, sec.fn); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func CompileFile(path string) (*Program, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Compile(data)
}

// Exporter is the downstream the wrapper forwards to.
type Exporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// MetricEmitter is the emit_metric bridge target: the logMetrics set's EmitDirect.
type MetricEmitter interface {
	EmitDirect(name string, value float64, labels map[string]string, resource pcommon.Map) error
}

// Wrapper applies the active program to every batch, then forwards.
type Wrapper struct {
	next       Exporter
	nextTraces TracesExporter
	// emitter is the emit_metric target (unset = the builtin errors, naming the missing
	// logMetrics section). A shared POINTER, because SetMetricEmitter may run after
	// Fork and must reach the forks.
	emitter *atomic.Pointer[emitterHolder]
	// program is a shared POINTER so one reloader keeps every fork on the same program.
	program *atomic.Pointer[Program]
}

// emitterHolder boxes the MetricEmitter interface so it can be loaded atomically.
type emitterHolder struct{ m MetricEmitter }

// Wrap builds a Wrapper forwarding to next (nextTraces may be nil when the exporter
// cannot ship traces).
func Wrap(next Exporter, nextTraces TracesExporter, initial *Program) *Wrapper {
	w := &Wrapper{
		next:       next,
		nextTraces: nextTraces,
		program:    &atomic.Pointer[Program]{},
		emitter:    &atomic.Pointer[emitterHolder]{},
	}
	w.program.Store(initial)
	return w
}

// Fork returns a wrapper over a DIFFERENT downstream that shares this one's program AND
// its emit_metric target. The agent uses it for its own metrics, which skip the
// namespace router.
func (w *Wrapper) Fork(next Exporter, nextTraces TracesExporter) *Wrapper {
	return &Wrapper{next: next, nextTraces: nextTraces, program: w.program, emitter: w.emitter}
}

// SetMetricEmitter wires the emit_metric bridge, for forks too. Never pass a nil
// *DynamicMetricSet: boxed in the interface it defeats the builtin's nil check.
func (w *Wrapper) SetMetricEmitter(m MetricEmitter) { w.emitter.Store(&emitterHolder{m: m}) }

// metricEmitter loads the wired emit_metric target; nil until SetMetricEmitter has run.
func (w *Wrapper) metricEmitter() MetricEmitter {
	if h := w.emitter.Load(); h != nil {
		return h.m
	}
	return nil
}

// TransformLogs runs the active logs program on ld IN PLACE and reports how many
// records the script dropped, or its error; no program means no-op. The tailer uses it:
// its retry loop re-sends the SAME batch, so it transforms each batch once here and
// retries through Inner().
//
// The drops are REPORTED, not counted: the caller counts them once the batch's records
// are settled. A failed flush re-reads the same bytes and drops the same records again,
// so counting here would count one drop per attempt.
func (w *Wrapper) TransformLogs(ld plog.Logs) (dropped int, err error) {
	p := w.program.Load()
	if p == nil || p.logs == nil {
		return 0, nil
	}
	return p.logs.runLogs(ld, w.metricEmitter())
}

// Inner is the exporter below the transform layer, for a producer that applies the
// transform itself (TransformLogs).
func (w *Wrapper) Inner() Exporter { return w.next }

func (w *Wrapper) Swap(p *Program) { w.program.Store(p) }

// Active returns the current program.
func (w *Wrapper) Active() *Program { return w.program.Load() }

// settle counts what the script dropped from a batch once the batch's records are
// SETTLED, and passes the forward's err through. err == nil also covers a payload the
// script emptied, which is acked without a send.
//
// A FAILED forward counts only when the payload is marked Consumed (handoff.go):
// otherwise a retry drops the same records again and one drop would count once per
// attempt.
func (p *starlarkProgram) settle(ctx context.Context, dropped int, err error) error {
	if err == nil || IsConsumed(ctx) {
		p.countDropped(dropped)
	}
	return err
}

// An UNMARKED payload is transformed on a COPY: scripts mutate pdata in place,
// producers retry the SAME object, and the spanmetrics tap reads it after forwarding.
// See handoff.go.

func (w *Wrapper) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if p := w.program.Load(); p != nil && p.logs != nil {
		out := ld
		if !HandedOff(ctx) {
			out = plog.NewLogs()
			ld.CopyTo(out)
		}
		dropped, err := p.logs.runLogs(out, w.metricEmitter())
		if err != nil {
			return err
		}
		if out.ResourceLogs().Len() == 0 {
			return p.logs.settle(ctx, dropped, nil) // everything dropped: acked, nothing to send
		}
		return p.logs.settle(ctx, dropped, w.next.ExportLogs(ctx, out))
	}
	return w.next.ExportLogs(ctx, ld)
}

func (w *Wrapper) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	if p := w.program.Load(); p != nil && p.metrics != nil {
		out := md
		if !HandedOff(ctx) {
			out = pmetric.NewMetrics()
			md.CopyTo(out)
		}
		dropped, err := p.metrics.runMetrics(out, w.metricEmitter())
		if err != nil {
			return err
		}
		if out.ResourceMetrics().Len() == 0 {
			return p.metrics.settle(ctx, dropped, nil)
		}
		return p.metrics.settle(ctx, dropped, w.next.ExportMetrics(ctx, out))
	}
	return w.next.ExportMetrics(ctx, md)
}

func (w *Wrapper) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if p := w.program.Load(); p != nil && p.traces != nil {
		if w.nextTraces == nil {
			return errors.New("trace transform configured but the exporter does not support traces")
		}
		out := td
		if !HandedOff(ctx) {
			out = ptrace.NewTraces()
			td.CopyTo(out)
		}
		dropped, err := p.traces.runTraces(out, w.metricEmitter())
		if err != nil {
			return err
		}
		if out.ResourceSpans().Len() == 0 {
			return p.traces.settle(ctx, dropped, nil)
		}
		return p.traces.settle(ctx, dropped, w.nextTraces.ExportTraces(ctx, out))
	}
	// A logs-only transforms file must not require a traces-capable downstream.
	if w.nextTraces == nil {
		return errors.New("exporter does not support traces")
	}
	return w.nextTraces.ExportTraces(ctx, td)
}

// HasSample reports whether the program carries a sample: section.
func (p *Program) HasSample() bool { return p != nil && p.sample != nil }

// HasParse reports whether the program carries a parse: section.
func (p *Program) HasParse() bool { return p != nil && p.parse != nil }
