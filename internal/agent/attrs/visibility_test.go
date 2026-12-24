// SPDX-License-Identifier: MIT

package attrs

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// debugLog installs a Debug-level default logger and returns its buffer. Build and Keep
// check slog.Default().Enabled first, so at Info a test observes silence and proves
// nothing.
func debugLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &logged
}

// A template can pass construction and still fail against a real Context, and Build then
// omits its attribute from every resource, so the failure must be logged.
func TestFailedTemplateRenderIsExplained(t *testing.T) {
	logged := debugLog(t)
	// Legal at construction, since indexing an empty slice is value-dependent, but
	// it fails for a pod with no owners.
	b, err := NewBuilder(&Config{Attributes: map[string]string{
		"owner": `{{ (index .Pod.Owners 0).Name }}`,
	}}, nil)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	res := pcommon.NewResource()
	b.Build(res, Context{Pod: &kubemeta.Pod{Name: "p", Namespace: "ns"}})

	if _, ok := res.Attributes().Get("owner"); ok {
		t.Fatal("the attribute rendered; this test no longer exercises the failure path")
	}
	line := logged.String()
	if !strings.Contains(line, "key=owner") {
		t.Errorf("the render failure did not name the attribute key:\n%s", line)
	}
	if !strings.Contains(line, "error=") {
		t.Errorf("the render failure did not carry the error:\n%s", line)
	}
}

// Build runs per resource, so a template's failure must be reported once per window,
// not once per resource.
func TestFailedTemplateRenderIsReportedOncePerTemplate(t *testing.T) {
	logged := debugLog(t)
	b, err := NewBuilder(&Config{Attributes: map[string]string{
		"owner": `{{ (index .Pod.Owners 0).Name }}`,
	}}, nil)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	ctx := Context{Pod: &kubemeta.Pod{Name: "p", Namespace: "ns"}}
	for range 50 {
		b.Build(pcommon.NewResource(), ctx)
	}
	if got := strings.Count(logged.String(), "resourceAttributes template"); got != 1 {
		t.Fatalf("50 resources logged the same template failure %d times, want 1", got)
	}
}

// An empty render is how `{{ with .Node }}…{{ end }}` spells "not applicable here".
func TestEmptyTemplateRenderIsSilent(t *testing.T) {
	logged := debugLog(t)
	b, err := NewBuilder(&Config{Attributes: map[string]string{
		"zone": `{{ with .Node }}{{ index .Labels "topology.kubernetes.io/zone" }}{{ end }}`,
	}}, nil)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	b.Build(pcommon.NewResource(), Context{Pod: &kubemeta.Pod{Name: "p"}})
	if strings.Contains(logged.String(), "resourceAttributes template") {
		t.Fatalf("an empty (not-applicable) render was reported:\n%s", logged.String())
	}
}

// The commonest mistake (`k8s.pod` for `k8s\.pod\..*`) matches nothing and strips a
// namespace of attributes. The line must name the key and which list refused it.
func TestFilterRefusalsNameTheKeyAndTheHalfThatRefused(t *testing.T) {
	logged := debugLog(t)
	f, err := NewFilterFromLists([]string{`k8s\.pod\..*`}, []string{`k8s\.pod\.label\.internal\..*`})
	if err != nil {
		t.Fatalf("NewFilterFromLists: %v", err)
	}
	f.Keep("service.name")               // no enable pattern matches
	f.Keep("k8s.pod.label.internal.foo") // a disable pattern matches
	f.Keep("k8s.pod.name")               // kept: must not be reported

	out := logged.String()
	if !strings.Contains(out, `key=service.name`) || !strings.Contains(out, `reason="no enable pattern matched"`) {
		t.Errorf("the enable-list refusal was not reported as one:\n%s", out)
	}
	if !strings.Contains(out, `key=k8s.pod.label.internal.foo`) || !strings.Contains(out, `reason="a disable pattern matched"`) {
		t.Errorf("the disable-list refusal was not reported as one:\n%s", out)
	}
	if strings.Contains(out, "k8s.pod.name") {
		t.Errorf("a KEPT key was reported as removed:\n%s", out)
	}
}

// The report rides the memo miss: Apply runs on every attribute of every resource, so a
// line per removal would be a flood.
func TestFilterRefusalIsReportedOncePerKey(t *testing.T) {
	logged := debugLog(t)
	f, err := NewFilterFromLists(nil, []string{`drop\..*`})
	if err != nil {
		t.Fatalf("NewFilterFromLists: %v", err)
	}
	for range 100 {
		f.Keep("drop.me")
	}
	if got := strings.Count(logged.String(), "key=drop.me"); got != 1 {
		t.Fatalf("100 verdicts on one key logged %d times, want 1", got)
	}
}

// One template failing must not silence another's explanation.
func TestEachTemplateHasItsOwnThrottle(t *testing.T) {
	b, err := NewBuilder(&Config{Attributes: map[string]string{
		"a": `{{ (index .Pod.Owners 0).Name }}`,
		"b": `{{ (index .Pod.Owners 1).Name }}`,
	}}, nil)
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	seen := map[*logdedupe.Throttle]bool{}
	for i := range b.dynamic {
		if b.dynamic[i].warn == nil {
			t.Fatalf("template %q has no throttle", b.dynamic[i].key)
		}
		if seen[b.dynamic[i].warn] {
			t.Fatalf("template %q shares a throttle with another", b.dynamic[i].key)
		}
		seen[b.dynamic[i].warn] = true
	}
}
