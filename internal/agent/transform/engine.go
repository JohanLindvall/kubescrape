// SPDX-License-Identifier: MIT

package transform

// The Starlark engine. Each signal's script defines transform(batch); batch iterates
// lazy host objects over pdata. Every invocation, the compile-time module evaluation
// included, runs under the budget in limits.go, so a pathological script errors instead
// of wedging an export goroutine or exhausting memory.

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

func contentHash(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:8])
}

type starlarkProgram struct {
	signal string
	fn     starlark.Callable
	// print routes the universe's print() into the throttled script log.
	print func(*starlark.Thread, string)
	// threads pools armed threads, because the parse hook runs one invocation PER LINE.
	threads sync.Pool
}

// newThread builds a thread with the whole budget wired. Print must be set: starlark-go
// otherwise writes to stderr.
func (p *starlarkProgram) newThread(name string) *starlark.Thread {
	th := &starlark.Thread{Name: name, Print: p.print}
	th.SetLocal(budgetKey, &budget{})
	th.OnMaxSteps = budgetOf(th).onMaxSteps
	return th
}

// arm resets everything one invocation could carry into the next: the step counter, the
// cancellation latch and the budget.
func arm(th *starlark.Thread) *starlark.Thread {
	th.Steps = 0
	th.Uncancel()
	th.SetMaxExecutionSteps(stepsPerCheck)
	budgetOf(th).reset()
	return th
}

func (p *starlarkProgram) thread() *starlark.Thread {
	if th, ok := p.threads.Get().(*starlark.Thread); ok {
		return arm(th)
	}
	return arm(p.newThread("transform:" + p.signal))
}

func (p *starlarkProgram) release(th *starlark.Thread) { p.threads.Put(th) }

// compileStarlarkFn compiles src and resolves fnName. It evaluates the module's top
// level, so load-time errors are caught at config time. The steps are spelled out
// because the amplifier rewrite (rewrite.go) must happen between the parse and the
// resolve.
func compileStarlarkFn(signal, src, fnName string) (*starlarkProgram, error) {
	opts := &syntax.FileOptions{Set: true, While: true, GlobalReassign: true}
	f, err := opts.Parse(signal+".star", src, 0)
	if err != nil {
		return nil, fmt.Errorf("transforms %s: %w", signal, err)
	}
	if err := rewriteAmplifiers(f); err != nil {
		return nil, fmt.Errorf("transforms %s: %w", signal, err)
	}
	pre := predeclared(signal)
	prog, err := starlark.FileProgram(f, pre.Has)
	if err != nil {
		return nil, fmt.Errorf("transforms %s: %w", signal, err)
	}
	p := &starlarkProgram{signal: signal}
	p.print = func(_ *starlark.Thread, msg string) { scriptLog(signal, msg) }
	// The module evaluation gets the SAME budget as a run: its top level is ordinary
	// code and can exhaust memory at startup, before there is a last-good program.
	globals, err := prog.Init(arm(p.newThread("compile:"+signal)), pre)
	if err != nil {
		// module-level code can fail() with a script-built message.
		return nil, fmt.Errorf("transforms %s: %w", signal, scriptError{err})
	}
	fn, ok := globals[fnName].(starlark.Callable)
	if !ok {
		return nil, fmt.Errorf("transforms %s: script must define %s(...)", signal, fnName)
	}
	globals.Freeze() // shared across export goroutines: must be immutable
	p.fn = fn
	return p, nil
}

// call invokes the program's function on a bounded thread and returns its value. An
// error comes back clipped (scriptError) but UNCOUNTED: the caller must route it
// through reportScriptError or hookErr, or the failure is invisible.
func (p *starlarkProgram) call(args ...starlark.Value) (starlark.Value, error) {
	th := p.thread()
	v, err := starlark.Call(th, p.fn, starlark.Tuple(args), nil)
	p.release(th)
	if err != nil {
		return nil, scriptError{err}
	}
	return v, nil
}

// reportScriptError counts a script failure and warns, at most once a minute through
// gate, with the script position.
func reportScriptError(gate *logdedupe.Throttle, signal, msg string, err error) {
	obs.TransformErrors.WithLabelValues(signal).Inc()
	if gate.Allow(time.Minute) {
		slog.Warn(msg, "signal", signal, "script", scriptPos(err), "error", err)
	}
}

// scriptPos renders the innermost SCRIPT position of a Starlark failure
// ("logs.star:3:9"), which EvalError.Error() does not carry. A builtin's frame is
// skipped: it is where the error was raised, not where the script called it. Empty when
// the error is not a Starlark one.
func scriptPos(err error) string {
	var e *starlark.EvalError
	if !errors.As(err, &e) {
		return ""
	}
	for i := range e.CallStack {
		fr := e.CallStack.At(i)
		if fr.Pos.Filename() != "<builtin>" {
			return fr.Pos.String()
		}
	}
	return ""
}

// runWarnGates throttle the report of a script that failed at RUNTIME. Package-level,
// so a reload cannot reset the window; per signal, so one does not suppress another.
var runWarnGates struct{ logs, metrics, traces logdedupe.Throttle }

func runWarnGate(signal string) *logdedupe.Throttle {
	switch signal {
	case "logs":
		return &runWarnGates.logs
	case "metrics":
		return &runWarnGates.metrics
	}
	return &runWarnGates.traces
}

// run invokes transform(batch) on a bounded thread. A runtime error is reported here
// because the producer only sees a failed export, which reads as a collector problem.
func (p *starlarkProgram) run(batch starlark.Value) error {
	if _, err := p.call(batch); err != nil {
		reportScriptError(runWarnGate(p.signal), p.signal,
			"transform script failed at runtime; the batch is NOT exported and its producer will "+
				"retry it, so this signal stops shipping until the script or the payload changes", err)
		return fmt.Errorf("transform %s: %w", p.signal, err)
	}
	return nil
}

// run* return the pruned-record count WITHOUT counting it: see settle.
func (p *starlarkProgram) runLogs(ld plog.Logs, em MetricEmitter) (int, error) {
	if err := p.run(&logBatch{ld: ld, em: em}); err != nil {
		return 0, err
	}
	return pruneLogs(ld), nil
}

func (p *starlarkProgram) runMetrics(md pmetric.Metrics, em MetricEmitter) (int, error) {
	if err := p.run(&metricBatch{md: md, em: em}); err != nil {
		return 0, err
	}
	return pruneMetrics(md), nil
}

func (p *starlarkProgram) runTraces(td ptrace.Traces, em MetricEmitter) (int, error) {
	if err := p.run(&traceBatch{td: td, em: em}); err != nil {
		return 0, err
	}
	return pruneTraces(td), nil
}

// countDropped counts what drop() discarded: intended loss, but nothing else shows when
// a hot-reloaded predicate starts matching everything.
func (p *starlarkProgram) countDropped(n int) {
	if n > 0 {
		obs.TransformDropped.WithLabelValues(p.signal).Add(float64(n))
	}
}

// prune* remove records marked dropped and any groups left empty, returning how many
// records/points/spans went. The sweep runs even when no drop() did, because the marker
// can arrive by another door (a logAttributes lift).
func pruneLogs(ld plog.Logs) int {
	dropped := 0
	rls := ld.ResourceLogs()
	rls.RemoveIf(func(rl plog.ResourceLogs) bool {
		sls := rl.ScopeLogs()
		sls.RemoveIf(func(sl plog.ScopeLogs) bool {
			sl.LogRecords().RemoveIf(func(lr plog.LogRecord) bool {
				_, drop := lr.Attributes().Get(DropMarker)
				if drop {
					lr.Attributes().Remove(DropMarker)
					dropped++
				}
				return drop
			})
			return sl.LogRecords().Len() == 0
		})
		return sls.Len() == 0
	})
	return dropped
}

func pruneMetrics(md pmetric.Metrics) int {
	dropped := 0
	rms := md.ResourceMetrics()
	rms.RemoveIf(func(rm pmetric.ResourceMetrics) bool {
		sms := rm.ScopeMetrics()
		sms.RemoveIf(func(sm pmetric.ScopeMetrics) bool {
			sm.Metrics().RemoveIf(func(m pmetric.Metric) bool {
				if _, drop := m.Metadata().Get(DropMarker); drop {
					// The counter's unit is data points, so a whole metric costs every
					// point it carried.
					dropped += otlpsplit.DataPointCount(m)
					return true
				}
				// A metric emptied by point drops goes too: it would ship as pure
				// descriptor.
				n, empty := pruneDataPoints(m)
				dropped += n
				return empty
			})
			return sm.Metrics().Len() == 0
		})
		return sms.Len() == 0
	})
	return dropped
}

// pruneDataPoints removes points a script called drop() on and reports how many went
// and whether the metric is left empty.
func pruneDataPoints(m pmetric.Metric) (dropped int, empty bool) {
	drop := func(attrs pcommon.Map) bool {
		if _, ok := attrs.Get(DropMarker); ok {
			dropped++
			return true
		}
		return false
	}
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		pts := m.Gauge().DataPoints()
		pts.RemoveIf(func(p pmetric.NumberDataPoint) bool { return drop(p.Attributes()) })
		return dropped, pts.Len() == 0
	case pmetric.MetricTypeSum:
		pts := m.Sum().DataPoints()
		pts.RemoveIf(func(p pmetric.NumberDataPoint) bool { return drop(p.Attributes()) })
		return dropped, pts.Len() == 0
	case pmetric.MetricTypeHistogram:
		pts := m.Histogram().DataPoints()
		pts.RemoveIf(func(p pmetric.HistogramDataPoint) bool { return drop(p.Attributes()) })
		return dropped, pts.Len() == 0
	case pmetric.MetricTypeExponentialHistogram:
		pts := m.ExponentialHistogram().DataPoints()
		pts.RemoveIf(func(p pmetric.ExponentialHistogramDataPoint) bool { return drop(p.Attributes()) })
		return dropped, pts.Len() == 0
	case pmetric.MetricTypeSummary:
		pts := m.Summary().DataPoints()
		pts.RemoveIf(func(p pmetric.SummaryDataPoint) bool { return drop(p.Attributes()) })
		return dropped, pts.Len() == 0
	}
	// An UNTYPED metric has no data points, so it is empty and the caller removes it.
	return 0, true
}

func pruneTraces(td ptrace.Traces) int {
	dropped := 0
	rss := td.ResourceSpans()
	rss.RemoveIf(func(rs ptrace.ResourceSpans) bool {
		sss := rs.ScopeSpans()
		sss.RemoveIf(func(ss ptrace.ScopeSpans) bool {
			ss.Spans().RemoveIf(func(sp ptrace.Span) bool {
				_, drop := sp.Attributes().Get(DropMarker)
				if drop {
					sp.Attributes().Remove(DropMarker)
					dropped++
				}
				return drop
			})
			return ss.Spans().Len() == 0
		})
		return sss.Len() == 0
	})
	return dropped
}
