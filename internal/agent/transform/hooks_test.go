// SPDX-License-Identifier: MIT

package transform

import (
	"context"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func hookWrapper(t *testing.T, cfg string) *Wrapper {
	t.Helper()
	prog, err := Compile([]byte(cfg))
	if err != nil {
		t.Fatal(err)
	}
	return Wrap(&capExp{}, nil, prog)
}

// admit(resource): False rejects; a script error admits.
func TestAdmitResourceHook(t *testing.T) {
	w := hookWrapper(t, `
ingest: |
  def admit(resource):
      return resource["team"] != "banned"
`)
	ok := pcommon.NewMap()
	ok.PutStr("team", "good")
	if !w.AdmitResource(ok) {
		t.Fatal("admissible resource rejected")
	}
	bad := pcommon.NewMap()
	bad.PutStr("team", "banned")
	if w.AdmitResource(bad) {
		t.Fatal("banned resource admitted")
	}

	we := hookWrapper(t, "ingest: |\n  def admit(resource):\n      fail(\"boom\")\n")
	if !we.AdmitResource(ok) {
		t.Fatal("a script error must fail OPEN (admit)")
	}

	// Receivers install AdmitResource unconditionally, since a hot reload may
	// add the section later, so a missing hook must admit.
	wn := hookWrapper(t, "logs: |\n  def transform(batch): pass\n")
	if !wn.AdmitResource(ok) || !wn.AdmitResource(bad) {
		t.Fatal("no ingest section must admit every resource")
	}
}

// target(t): drop by pod label, or rewrite the path, which renders the URL
// again.
func TestTargetHook(t *testing.T) {
	w := hookWrapper(t, `
targets: |
  def target(t):
      if t.labels["scrape-tier"] == "none":
          t.drop()
          return
      if t.path == "/metrics" and t.namespace == "legacy":
          t.path = "/actuator/prometheus"
`)
	ts := []kubemeta.ScrapeTarget{
		{
			URL: "http://10.0.0.1:9090/metrics", Scheme: "http", Address: "10.0.0.1:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "legacy", Name: "app-1"},
		},
		{
			URL: "http://10.0.0.2:9090/metrics", Scheme: "http", Address: "10.0.0.2:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "x", Name: "drop-me", Labels: map[string]string{"scrape-tier": "none"}},
		},
		{
			URL: "http://10.0.0.3:9090/metrics", Scheme: "http", Address: "10.0.0.3:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "x", Name: "keep"},
		},
	}
	out := w.TransformTargets(ts)
	if len(out) != 2 {
		t.Fatalf("targets = %d, want 2", len(out))
	}
	if out[0].URL != "http://10.0.0.1:9090/actuator/prometheus" || out[0].Path != "/actuator/prometheus" {
		t.Fatalf("path rewrite: %q / %q", out[0].URL, out[0].Path)
	}
	if out[1].Pod.Name != "keep" {
		t.Fatalf("wrong survivor: %+v", out[1].Pod.Name)
	}

	we := hookWrapper(t, "targets: |\n  def target(t):\n      fail(\"boom\")\n")
	if got := we.TransformTargets(ts[:1]); len(got) != 1 || got[0].URL != ts[0].URL {
		t.Fatal("a script error must keep the target untouched")
	}
}

// cachedTargets builds the same three targets on every call, so a slice the
// hook saw can be compared with one it did not.
func cachedTargets() []kubemeta.ScrapeTarget {
	return []kubemeta.ScrapeTarget{
		{
			URL: "http://10.0.0.1:9090/metrics", Scheme: "http", Address: "10.0.0.1:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "x", Name: "drop-me"},
		},
		{
			URL: "http://10.0.0.2:9090/metrics", Scheme: "http", Address: "10.0.0.2:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "x", Name: "b"},
		},
		{
			URL: "http://10.0.0.3:9090/metrics", Scheme: "http", Address: "10.0.0.3:9090", Path: "/metrics",
			Pod: kubemeta.Pod{Namespace: "x", Name: "c"},
		},
	}
}

// dropAndRewrite drops "drop-me" and rewrites every other path, the two writes
// the hook may make.
const dropAndRewrite = `
targets: |
  def target(t):
      if t.pod == "drop-me":
          t.drop()
          return
      t.path = "/rewritten"
`

// The input slice is metaclient's cached value, so the hook must not write to
// it or its elements: compacting it in place would leave one target scraped
// twice.
func TestTransformTargetsDoesNotMutateInput(t *testing.T) {
	w := hookWrapper(t, dropAndRewrite)
	ts := cachedTargets()
	orig := cachedTargets()

	out := w.TransformTargets(ts)
	if len(out) != 2 || out[0].Path != "/rewritten" || out[0].URL != "http://10.0.0.2:9090/rewritten" {
		t.Fatalf("hook output: %+v", out)
	}
	if !reflect.DeepEqual(ts, orig) {
		t.Fatalf("the caller's slice was mutated:\n got %+v\nwant %+v", ts, orig)
	}
}

// A cache hit serves the same slice again, so the second call must see the
// original targets.
func TestTransformTargetsSecondInvocationSeesOriginals(t *testing.T) {
	w := hookWrapper(t, dropAndRewrite)
	ts := cachedTargets()
	orig := cachedTargets()

	first := w.TransformTargets(ts)
	second := w.TransformTargets(ts)
	if !reflect.DeepEqual(second, first) {
		t.Fatalf("cache-hit invocation diverged:\nfirst  %+v\nsecond %+v", first, second)
	}
	if !reflect.DeepEqual(ts, orig) {
		t.Fatalf("the cached slice drifted across invocations:\n got %+v\nwant %+v", ts, orig)
	}
}

// A script that writes and then fails must not ship partial state, such as a
// changed Path with the old URL. The target stays identical to the input,
// drop() marks included.
func TestTargetHookErrorKeepsTargetUntouched(t *testing.T) {
	w := hookWrapper(t, `
targets: |
  def target(t):
      t.path = "/mutated"
      t.drop()
      fail("boom")
`)
	ts := cachedTargets()
	before := obs.TransformErrors.WithLabelValues("targets").Value()
	out := w.TransformTargets(ts)
	if !reflect.DeepEqual(out, cachedTargets()) {
		t.Fatalf("mutate-then-error must emit the pristine targets:\n got %+v\nwant %+v", out, cachedTargets())
	}
	if got := obs.TransformErrors.WithLabelValues("targets").Value() - before; got != float64(len(ts)) {
		t.Fatalf("transform_errors{targets} moved %v, want %v", got, len(ts))
	}
}

// decide(trace): True samples, False drops, None abstains. It is tailsample's
// `type: script` policy.
func TestSampleDeciderHook(t *testing.T) {
	w := hookWrapper(t, `
sample: |
  def decide(trace):
      for s in trace.spans:
          if s.attributes["retain"] == "always":
              return True
          if s.duration_ms > 10000:
              return False
      return None
`)
	decider := w.SampleDecider()
	if decider == nil {
		t.Fatal("no decider despite a sample section")
	}

	mkTrace := func(retain string, durMs int) tailsample.Trace {
		td := ptrace.NewTraces()
		sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		if retain != "" {
			sp.Attributes().PutStr("retain", retain)
		}
		start := time.Unix(10, 0)
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Duration(durMs) * time.Millisecond)))
		return tailsample.Trace{Spans: []tailsample.Span{{Span: sp, Resource: pcommon.NewMap()}}}
	}
	if s, ab := decider(mkTrace("always", 5)); !s || ab {
		t.Fatalf("retain=always: sample=%v abstain=%v", s, ab)
	}
	if s, ab := decider(mkTrace("", 60000)); s || ab {
		t.Fatalf("slow trace: sample=%v abstain=%v, want drop", s, ab)
	}
	if _, ab := decider(mkTrace("", 5)); !ab {
		t.Fatal("unmatched trace must abstain")
	}

	ev, err := tailsample.New(tailsample.Config{
		Policies: []tailsample.PolicyConfig{{Name: "custom", Type: tailsample.TypeScript}},
		Script:   decider,
	})
	if err != nil {
		t.Fatal(err)
	}
	if d := ev.Decide(mkTrace("always", 5)); !d.Sampled || d.Policy != "custom" {
		t.Fatalf("decision = %+v", d)
	}
	if _, err := tailsample.New(tailsample.Config{
		Policies: []tailsample.PolicyConfig{{Name: "custom", Type: tailsample.TypeScript}},
	}); err == nil {
		t.Fatal("type script without an injected body must refuse")
	}
}

// decide() sees a read-only span, which must have every field a traces script
// can read, with the same value. A missing field fails the script, and a
// failing policy silently abstains.
func TestSampleSpansReadEveryFieldABatchSpanReads(t *testing.T) {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetName("GET /orders")
	sp.SetKind(ptrace.SpanKindServer)
	sp.Status().SetCode(ptrace.StatusCodeError)
	sp.Status().SetMessage("upstream timed out")
	sp.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	sp.SetSpanID(pcommon.SpanID{0xa, 0xb, 0xc, 0xd, 0xe, 0xf, 1, 2})
	start := time.Unix(1_700_000_000, 0)
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(250 * time.Millisecond)))

	quoted := make([]string, len(spanReadFields))
	for i, f := range spanReadFields {
		quoted[i] = strconv.Quote(f)
	}
	fields := "[" + strings.Join(quoted, ", ") + "]"

	prog, err := Compile([]byte("traces: |\n  def transform(batch):\n      for s in batch:\n" +
		"          s.attributes[\"view\"] = repr([getattr(s, f) for f in " + fields + "])\n"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prog.traces.runTraces(td, nil); err != nil {
		t.Fatal(err)
	}
	view, ok := sp.Attributes().Get("view")
	if !ok || !strings.Contains(view.Str(), "upstream timed out") {
		t.Fatalf("the batch view did not read the span: %v", view.AsString())
	}

	// decide() must read the same fields, list them and see the same values.
	w := hookWrapper(t, "sample: |\n  def decide(trace):\n      for s in trace.spans:\n"+
		"          if not all([f in dir(s) for f in "+fields+"]):\n              return False\n"+
		"          return repr([getattr(s, f) for f in "+fields+"]) == "+strconv.Quote(view.Str())+"\n")
	before := obs.TransformErrors.WithLabelValues("sample").Value()
	sample, abstain := w.SampleDecider()(tailsample.Trace{
		Spans: []tailsample.Span{{Span: sp, Resource: rs.Resource().Attributes()}},
	})
	if got := obs.TransformErrors.WithLabelValues("sample").Value() - before; got != 0 {
		t.Fatalf("decide() failed reading a field a batch span reads (%v script errors)", got)
	}
	if !sample || abstain {
		t.Fatalf("decide() read different fields or values than the batch span %s (sample=%v abstain=%v)",
			view.Str(), sample, abstain)
	}
}

// A reload that removes the sample section compiles, so it is applied, and the
// startup UsesScript/HasSample check does not run again. The counter and a
// throttled warning are then the only signs that a `type: script` policy
// stopped deciding. tailsample captures the decider once, so one closure must
// decide, abstain while the section is gone, and resume. A claimed throttle
// gate proves the warning fired.
func TestSampleDeciderReloadRemovingSectionCountsAndWarns(t *testing.T) {
	withSample := "sample: |\n  def decide(trace):\n      return True\n"
	withoutSample := "logs: |\n  def transform(batch): pass\n"
	path := filepath.Join(t.TempDir(), "transforms.yaml")
	writeAtomic(t, path, withSample)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	w := Wrap(&capExp{}, nil, prog)
	decider := w.SampleDecider()
	if decider == nil {
		t.Fatal("no decider despite a sample section")
	}
	tr := tailsample.Trace{} // the script returns True without reading it

	errs := obs.TransformErrors.WithLabelValues("sample")
	before := errs.Value()
	if s, ab := decider(tr); !s || ab {
		t.Fatalf("with sample section: sample=%v abstain=%v, want sample", s, ab)
	}
	if got := errs.Value() - before; got != 0 {
		t.Fatalf("transform_errors{sample} moved %v on a normal decision", got)
	}

	// Remove the section through the real reload path.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); Reload(ctx, w, path, 20*time.Millisecond, testLogger()) }()
	defer func() { cancel(); <-done }()
	writeAtomic(t, path, withoutSample)
	testsupport.WaitFor(t, "the sectionless program to go active", func() bool {
		return w.Active().Hash == contentHash([]byte(withoutSample))
	})

	// Section gone: abstain, count every decision, warn once.
	before = errs.Value()
	if s, ab := decider(tr); s || !ab {
		t.Fatalf("section gone: sample=%v abstain=%v, want abstain", s, ab)
	}
	if hookWarnGates.sampleGone.Allow(time.Minute) {
		t.Fatal("the section-removed warning did not claim its throttle gate (no warn fired)")
	}
	if s, ab := decider(tr); s || !ab {
		t.Fatalf("second decision with section gone: sample=%v abstain=%v, want abstain", s, ab)
	}
	if got := errs.Value() - before; got != 2 {
		t.Fatalf("transform_errors{sample} moved %v across two decisions, want 2", got)
	}

	// Restoring the section resumes decisions through the same closure.
	writeAtomic(t, path, withSample)
	testsupport.WaitFor(t, "the restored program to go active", func() bool {
		return w.Active().Hash == contentHash([]byte(withSample))
	})
	before = errs.Value()
	if s, ab := decider(tr); !s || ab {
		t.Fatalf("after restore: sample=%v abstain=%v, want sample", s, ab)
	}
	if got := errs.Value() - before; got != 0 {
		t.Fatalf("transform_errors{sample} moved %v after the section was restored", got)
	}
}

// parse(line): a dict sets body, severity and timestamp; None or an error
// leaves the line alone.
func TestParseLineHook(t *testing.T) {
	w := hookWrapper(t, `
parse: |
  def parse(line):
      if not line.startswith("<log>"):
          return None
      return {
          "body": line[5:],
          "severity_text": "warn",
          "time_unix_nano": 1700000000000000000,
      }
`)
	p, ok := w.ParseLine("<log>hello")
	if !ok || p.Body != "hello" || !p.HasBody || p.SeverityText != "warn" || p.TimeUnixNano != 1700000000000000000 {
		t.Fatalf("parsed = %+v ok=%v", p, ok)
	}
	if _, ok := w.ParseLine("plain"); ok {
		t.Fatal("None must leave the line unparsed")
	}
	if !w.Active().HasParse() {
		t.Fatal("Program.HasParse = false with a parse section")
	}
	wn := hookWrapper(t, "logs: |\n  def transform(batch): pass\n")
	if _, ok := wn.ParseLine("<log>hello"); ok {
		t.Fatal("no parse section must leave the line unparsed")
	}
}
