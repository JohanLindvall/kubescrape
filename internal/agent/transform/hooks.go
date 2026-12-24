// SPDX-License-Identifier: MIT

package transform

// The hooks beyond the per-signal batch transforms, each an optional section of the
// same transforms file:
//
//	ingest:  | def admit(resource): ...     -> False rejects the resource
//	targets: | def target(t): ...           -> t.drop() / t.path = "/metrics2"
//	sample:  | def decide(trace): ...       -> True/False/None (tail sampling)
//	parse:   | def parse(line): ...         -> {"body": ..., "severity_text": ...}
//
// Each accessor FAILS OPEN: a script error must degrade to "the hook did nothing",
// never to data loss, because an error here cannot be retried.
//
// Deliberately no hook runs per container log line or per scraped sample: a Starlark
// call there would dominate those paths.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.starlark.net/starlark"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// hookWarnGates throttle the hooks' failure lines. A hook with two message classes has
// two gates, or the first class would suppress the second across the edit that causes
// it.
var hookWarnGates struct {
	ingest, targets, sample, parse logdedupe.Throttle
	// parseShape gates ParseLine's wrong-return-type warning.
	parseShape logdedupe.Throttle
	// sampleGone gates SampleDecider's section-removed warning.
	sampleGone logdedupe.Throttle
}

// hookErr counts and (throttled) logs a hook's script error; the caller then fails
// open.
func hookErr(gate *logdedupe.Throttle, signal string, err error) {
	reportScriptError(gate, signal, "transform hook failed (failing open)", err)
}

// roAttrsView is the read-only attribute view for scripts whose subject they must not
// mutate: a sampler's spans are owned by the buffer, and an admitted resource is only
// being JUDGED.
type roAttrsView struct{ m pcommon.Map }

func (a roAttrsView) String() string        { return "attributes" }
func (a roAttrsView) Type() string          { return "attributes" }
func (a roAttrsView) Freeze()               {}
func (a roAttrsView) Truth() starlark.Bool  { return a.m.Len() > 0 }
func (a roAttrsView) Hash() (uint32, error) { return 0, errors.New("attributes are unhashable") }
func (a roAttrsView) Get(k starlark.Value) (starlark.Value, bool, error) {
	return attrsView(a).Get(k)
}
func (a roAttrsView) Has(k starlark.Value) (bool, error) { return attrsView(a).Has(k) }

// --- ingest admission ---

// AdmitResource runs the ingest hook's admit(resource) for one pushed resource: false
// means the receiver removes it before enrichment. No hook, a non-False return, or a
// script error all admit.
//
// The resource is READ-ONLY to the script: a script that wrote and then erred would
// have its write forwarded, and a writable view could put back the identity keys the
// receipt-time strip removes.
func (w *Wrapper) AdmitResource(attrs pcommon.Map) bool {
	p := w.program.Load()
	if p == nil || p.ingest == nil {
		return true
	}
	v, err := p.ingest.call(roAttrsView{attrs})
	if err != nil {
		hookErr(&hookWarnGates.ingest, "ingest", err)
		return true
	}
	return v != starlark.False
}

// --- scrape-target hook ---

// TransformTargets runs target(t) over each fetched scrape target: t.drop() removes it,
// t.path is writable (the URL re-renders). Errors keep the target untouched.
//
// The input slice is metaclient's CACHED value, so neither it nor its elements may be
// written: each target is copied BY VALUE, which suffices because Path and URL are the
// only fields written, and survivors go into a fresh slice.
func (w *Wrapper) TransformTargets(ts []kubemeta.ScrapeTarget) []kubemeta.ScrapeTarget {
	p := w.program.Load()
	if p == nil || p.targets == nil {
		return ts
	}
	// A dropped target has no other symptom (there is no `up` series to fall to 0), so
	// it is counted, and named at Debug.
	debug := slog.Default().Enabled(context.Background(), slog.LevelDebug)
	dropped := 0
	out := make([]kubemeta.ScrapeTarget, 0, len(ts))
	for i := range ts {
		t := ts[i] // the script's writes must never reach the cached element
		tgt := &targetObj{t: &t}
		if _, err := p.targets.call(tgt); err != nil {
			hookErr(&hookWarnGates.targets, "targets", err)
			// ts[i], not t: the script may have written Path before erring.
			out = append(out, ts[i])
			continue
		}
		if tgt.mutatedPath {
			t.URL = t.Scheme + "://" + t.Address + t.Path
			if debug {
				slog.Debug("targets hook rewrote a scrape target's path",
					"namespace", t.Pod.Namespace, "pod", t.Pod.Name, "url", t.URL)
			}
		}
		if !tgt.dropped {
			out = append(out, t)
			continue
		}
		dropped++
		if debug {
			slog.Debug("targets hook dropped a scrape target; it will not be scraped this cycle",
				"namespace", t.Pod.Namespace, "pod", t.Pod.Name, "url", ts[i].URL)
		}
	}
	if dropped > 0 {
		obs.TransformDropped.WithLabelValues("targets").Add(float64(dropped))
	}
	return out
}

// targetObj is one scrape target: identity read-only, path writable.
type targetObj struct {
	t           *kubemeta.ScrapeTarget
	dropped     bool
	mutatedPath bool
}

func (o *targetObj) String() string        { return "target" }
func (o *targetObj) Type() string          { return "target" }
func (o *targetObj) Freeze()               {}
func (o *targetObj) Truth() starlark.Bool  { return true }
func (o *targetObj) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (o *targetObj) AttrNames() []string {
	return []string{"drop", "labels", "monitor", "namespace", "path", "pod", "source", "url"}
}

func (o *targetObj) Attr(name string) (starlark.Value, error) {
	switch name {
	case "url":
		return starlark.String(o.t.URL), nil
	case "path":
		return starlark.String(o.t.Path), nil
	case "source":
		return starlark.String(o.t.Source), nil
	case "monitor":
		return starlark.String(o.t.Monitor), nil
	case "namespace":
		return starlark.String(o.t.Pod.Namespace), nil
	case "pod":
		return starlark.String(o.t.Pod.Name), nil
	case "labels":
		return stringMapView{m: o.t.Pod.Labels}, nil
	case "drop":
		return dropFn{mark: func() { o.dropped = true }}, nil
	}
	return nil, nil
}

func (o *targetObj) SetField(name string, v starlark.Value) error {
	if name != "path" {
		return fmt.Errorf("cannot set %s", name)
	}
	s, ok := starlark.AsString(v)
	if !ok {
		return errors.New("path must be a string")
	}
	if s == "" || s[0] != '/' {
		s = "/" + s
	}
	o.t.Path = s
	o.mutatedPath = true
	return nil
}

type stringMapView struct{ m map[string]string }

func (s stringMapView) String() string        { return "labels" }
func (s stringMapView) Type() string          { return "labels" }
func (s stringMapView) Freeze()               {}
func (s stringMapView) Truth() starlark.Bool  { return len(s.m) > 0 }
func (s stringMapView) Hash() (uint32, error) { return 0, errors.New("unhashable") }
func (s stringMapView) Get(k starlark.Value) (starlark.Value, bool, error) {
	key, ok := starlark.AsString(k)
	if !ok {
		return nil, false, errors.New("label key must be a string")
	}
	v, found := s.m[key]
	if !found {
		return starlark.None, true, nil
	}
	return starlark.String(v), true, nil
}
func (s stringMapView) Has(k starlark.Value) (bool, error) {
	key, ok := starlark.AsString(k)
	if !ok {
		return false, errors.New("label key must be a string")
	}
	_, found := s.m[key]
	return found, nil
}

// --- tail-sampling script policy ---

// SampleDecider adapts the sample hook to tailsample's script policy: decide(trace) ->
// True samples, False drops, None (or an error) abstains to the next policy. nil when
// the section is absent at STARTUP, so the policy compiler refuses `type: script`.
//
// A hot reload can remove the section later, and nothing can refuse that: the file
// still compiles, and this package does not know which policies are configured. The
// closure then abstains, but counted and warned like a script error, because otherwise
// a sampling policy turns off with no signal.
func (w *Wrapper) SampleDecider() func(tailsample.Trace) (sample, abstain bool) {
	if p := w.program.Load(); p == nil || p.sample == nil {
		return nil
	}
	return func(t tailsample.Trace) (bool, bool) {
		p := w.program.Load() // resolved per decision, because of hot reload
		if p == nil || p.sample == nil {
			obs.TransformErrors.WithLabelValues("sample").Inc()
			if hookWarnGates.sampleGone.Allow(time.Minute) {
				slog.Warn("transforms file no longer defines a sample: section; the type: script tail-sampling policy abstains on every decision (traces fall through to the next policy or the default drop) — restore the section or remove the type: script policy",
					"signal", "sample")
			}
			return false, true
		}
		v, err := p.sample.call(&traceView{t: t})
		if err != nil {
			hookErr(&hookWarnGates.sample, "sample", err)
			return false, true
		}
		switch v {
		case starlark.True:
			return true, false
		case starlark.False:
			return false, false
		default:
			return false, true
		}
	}
}

// traceView is a whole buffered trace, read-only: the buffer still owns the spans.
type traceView struct{ t tailsample.Trace }

func (v *traceView) String() string        { return "trace" }
func (v *traceView) Type() string          { return "trace" }
func (v *traceView) Freeze()               {}
func (v *traceView) Truth() starlark.Bool  { return true }
func (v *traceView) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (v *traceView) AttrNames() []string { return []string{"span_count", "spans", "trace_id"} }

func (v *traceView) Attr(name string) (starlark.Value, error) {
	switch name {
	case "trace_id":
		return hexID(v.t.TraceID.String(), v.t.TraceID.IsEmpty()), nil
	case "span_count":
		return starlark.MakeInt(len(v.t.Spans)), nil
	case "spans":
		return &sampleSpans{spans: v.t.Spans}, nil
	}
	return nil, nil
}

type sampleSpans struct{ spans []tailsample.Span }

func (s *sampleSpans) String() string        { return "spans" }
func (s *sampleSpans) Type() string          { return "spans" }
func (s *sampleSpans) Freeze()               {}
func (s *sampleSpans) Truth() starlark.Bool  { return len(s.spans) > 0 }
func (s *sampleSpans) Hash() (uint32, error) { return 0, errors.New("unhashable") }
func (s *sampleSpans) Len() int              { return len(s.spans) }
func (s *sampleSpans) Iterate() starlark.Iterator {
	return &sampleSpanIter{spans: s.spans}
}

type sampleSpanIter struct {
	spans []tailsample.Span
	i     int
}

func (it *sampleSpanIter) Next(v *starlark.Value) bool {
	if it.i >= len(it.spans) {
		return false
	}
	*v = &sampleSpanObj{s: it.spans[it.i]}
	it.i++
	return true
}
func (it *sampleSpanIter) Done() {}

// sampleSpanObj is one buffered span, READ-ONLY because the buffer still owns the
// pdata. It reads every field a batch span can (spanReadAttr).
type sampleSpanObj struct{ s tailsample.Span }

func (o *sampleSpanObj) String() string        { return "span" }
func (o *sampleSpanObj) Type() string          { return "span" }
func (o *sampleSpanObj) Freeze()               {}
func (o *sampleSpanObj) Truth() starlark.Bool  { return true }
func (o *sampleSpanObj) Hash() (uint32, error) { return 0, errors.New("unhashable") }

func (o *sampleSpanObj) AttrNames() []string { return slices.Clone(sampleSpanAttrNames) }

func (o *sampleSpanObj) Attr(name string) (starlark.Value, error) {
	switch name {
	case "attributes":
		return roAttrsView{o.s.Span.Attributes()}, nil
	case "resource":
		return roAttrsView{o.s.Resource}, nil
	}
	if v, ok := spanReadAttr(o.s.Span, name); ok {
		return v, nil
	}
	return nil, nil
}

// --- plain-source parse hook ---

type Parsed struct {
	Body         string
	HasBody      bool
	SeverityText string
	TimeUnixNano int64
}

// ParseLine runs the parse hook on one plain-source line. ok=false (no hook, a None
// return, or a script error) leaves the line untouched.
func (w *Wrapper) ParseLine(line string) (Parsed, bool) {
	p := w.program.Load()
	if p == nil || p.parse == nil {
		return Parsed{}, false
	}
	v, err := p.parse.call(starlark.String(line))
	if err != nil {
		hookErr(&hookWarnGates.parse, "parse", err)
		return Parsed{}, false
	}
	d, ok := v.(*starlark.Dict)
	if !ok {
		// None means "leave this line alone". Anything else is a script that believes
		// it is parsing and is not, so count and warn.
		if v != starlark.None {
			obs.TransformErrors.WithLabelValues("parse").Inc()
			if hookWarnGates.parseShape.Allow(time.Minute) {
				slog.Warn("the parse hook returned neither a dict nor None, so the line is left unparsed "+
					"(parse(line) must return {\"body\": ...} or None)",
					"signal", "parse", "type", v.Type())
			}
		}
		return Parsed{}, false
	}
	var out Parsed
	if bv, found, _ := d.Get(starlark.String("body")); found {
		if s, ok := starlark.AsString(bv); ok {
			out.Body, out.HasBody = s, true
		}
	}
	if sv, found, _ := d.Get(starlark.String("severity_text")); found {
		out.SeverityText, _ = starlark.AsString(sv)
	}
	if tv, found, _ := d.Get(starlark.String("time_unix_nano")); found {
		if n, ok := tv.(starlark.Int); ok {
			out.TimeUnixNano, _ = n.Int64()
		}
	}
	return out, true
}
