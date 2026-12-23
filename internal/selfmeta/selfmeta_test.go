// SPDX-License-Identifier: MIT

package selfmeta

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// startPoll is Poll with the resolver goroutine joined before the test returns. One
// that outlives its test would race the next test's writes to package state such as
// firstRetry.
func startPoll(t *testing.T, resolve func(context.Context) (*kubemeta.Pod, error), cfg PollConfig[kubemeta.Pod]) func() *kubemeta.Pod {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	cfg.stopped = stopped
	get := Poll(ctx, resolve, cfg)
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(30 * time.Second):
			t.Error("the resolver goroutine outlived the test that started it")
		}
	})
	return get
}

type captureExporter struct {
	md    pmetric.Metrics
	calls int
}

func (c *captureExporter) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	c.md, c.calls = md, c.calls+1
	return nil
}

// selfMetrics builds a payload with the identity a process can set unaided.
func selfMetrics() pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	a := rm.Resource().Attributes()
	a.PutStr("service.name", "kubescrape-agent")
	a.PutStr("service.version", "v1.2.3")
	a.PutStr("k8s.node.name", "node1")
	a.PutStr("service.instance.id", "node1")
	return md
}

func testPod() *kubemeta.Pod {
	return &kubemeta.Pod{
		Name:      "kubescrape-agent-xyz",
		Namespace: "monitoring",
		UID:       "agent-uid",
		NodeName:  "node1",
		Labels:    map[string]string{"app": "kubescrape-agent"},
	}
}

// build stands in for a caller's attribute mapping: it must tolerate a nil pod and
// still emit the static attributes.
func build(res pcommon.Resource, pod *kubemeta.Pod) {
	a := res.Attributes()
	a.PutStr("k8s.cluster.name", "prod-eu") // static: never depends on the pod
	if pod == nil {
		return
	}
	a.PutStr("k8s.namespace.name", pod.Namespace)
	a.PutStr("k8s.pod.name", pod.Name)
	a.PutStr("k8s.pod.uid", pod.UID)
	a.PutStr("service.name", "from-the-pod") // must lose to what the process set
	a.PutStr("service.instance.id", pod.UID) // ditto: a restart-unstable value
}

func attrOf(t *testing.T, md pmetric.Metrics, key string) string {
	t.Helper()
	v, ok := md.ResourceMetrics().At(0).Resource().Attributes().Get(key)
	if !ok {
		return ""
	}
	return v.AsString()
}

// Wrap only adds attributes. service.instance.id in particular must stay stable across
// restarts rather than follow a recreated pod's UID.
func TestWrapFillsOnlyAbsentKeys(t *testing.T) {
	next := &captureExporter{}
	pod := testPod()
	exp := Wrap(next, func() *kubemeta.Pod { return pod }, build)

	if err := exp.ExportMetrics(context.Background(), selfMetrics()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ key, want string }{
		{"k8s.namespace.name", "monitoring"},
		{"k8s.pod.name", "kubescrape-agent-xyz"},
		{"k8s.pod.uid", "agent-uid"},
		{"service.name", "kubescrape-agent"},
		{"service.instance.id", "node1"},
		{"service.version", "v1.2.3"},
	} {
		if got := attrOf(t, next.md, tc.key); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.key, got, tc.want)
		}
	}
}

// Until the lookup succeeds the payload still ships, with the static attributes: an
// alert on kubescrape_self_metadata_resolved == 0 needs them to select the broken
// agents.
func TestWrapStampsStaticAttrsWhenUnresolved(t *testing.T) {
	next := &captureExporter{}
	exp := Wrap(next, func() *kubemeta.Pod { return nil }, build)
	if err := exp.ExportMetrics(context.Background(), selfMetrics()); err != nil {
		t.Fatal(err)
	}
	if next.calls != 1 {
		t.Fatalf("calls = %d; want the payload forwarded", next.calls)
	}
	if got := attrOf(t, next.md, "k8s.cluster.name"); got != "prod-eu" {
		t.Errorf("k8s.cluster.name = %q with no pod resolved; want the static attribute", got)
	}
	if got := attrOf(t, next.md, "k8s.pod.name"); got != "" {
		t.Errorf("k8s.pod.name = %q with no pod resolved", got)
	}
	if got := attrOf(t, next.md, "service.name"); got != "kubescrape-agent" {
		t.Errorf("service.name = %q; the process's own identity must survive", got)
	}
}

func TestWrapDisabled(t *testing.T) {
	next := &captureExporter{}
	if got := Wrap(next, nil, build); got != Exporter(next) {
		t.Error("Wrap wrapped the exporter with no provider")
	}
	if got := Wrap(next, func() *kubemeta.Pod { return nil }, nil); got != Exporter(next) {
		t.Error("Wrap wrapped the exporter with no build func")
	}
}

// A pod resolved or relabelled after start shows up on the next export.
func TestWrapFollowsTheProvider(t *testing.T) {
	var pod *kubemeta.Pod
	next := &captureExporter{}
	exp := Wrap(next, func() *kubemeta.Pod { return pod }, build)

	if err := exp.ExportMetrics(context.Background(), selfMetrics()); err != nil {
		t.Fatal(err)
	}
	if got := attrOf(t, next.md, "k8s.pod.name"); got != "" {
		t.Fatalf("k8s.pod.name = %q before the lookup resolved", got)
	}
	pod = testPod()
	if err := exp.ExportMetrics(context.Background(), selfMetrics()); err != nil {
		t.Fatal(err)
	}
	if got := attrOf(t, next.md, "k8s.pod.name"); got != "kubescrape-agent-xyz" {
		t.Fatalf("k8s.pod.name = %q after the lookup resolved", got)
	}
}

// Poll yields nil until the first success and keeps retrying, since a process and the
// metadata it needs come up together.
func TestPollRetriesUntilResolved(t *testing.T) {
	var calls atomic.Int32
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		if calls.Add(1) < 3 {
			return nil, errors.New("not yet")
		}
		return testPod(), nil
	}
	// Poll reads firstRetry on the caller's goroutine and startPoll joins the
	// resolver, so the override is confined to this test.
	defer func(d time.Duration) { firstRetry = d }(firstRetry)
	firstRetry = time.Millisecond

	pod := startPoll(t, resolve, PollConfig[kubemeta.Pod]{Refresh: time.Minute, Log: discardLog()})
	if p := pod(); p != nil {
		t.Fatalf("provider returned %+v before any lookup succeeded", p)
	}
	deadline := time.Now().Add(30 * time.Second)
	for pod() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	p := pod()
	if p == nil {
		t.Fatalf("provider still nil after %d attempts", calls.Load())
	}
	if p.Name != "kubescrape-agent-xyz" {
		t.Fatalf("pod = %+v", p)
	}
}

// A (nil, nil) resolve is a failure: a zero pod would put empty attributes on every
// metric. The provider reads nil with or without the guard, so assert that the attempt
// warns and never reaches OnFirst.
func TestPollTreatsNilValueAsFailure(t *testing.T) {
	var out syncBuffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	var firsts atomic.Int32
	cfg := podPollConfig(time.Minute, log)
	onFirst := cfg.OnFirst
	cfg.OnFirst = func(p *kubemeta.Pod) { firsts.Add(1); onFirst(p) }
	pod := startPoll(t, func(context.Context) (*kubemeta.Pod, error) { return nil, nil }, cfg)

	waitFor(t, &out, "the failure warning", func(s string) bool {
		return strings.Contains(s, `level=WARN msg="resolving this pod's own metadata failed`)
	})
	if p := pod(); p != nil {
		t.Fatalf("provider returned %+v for a nil resolve", p)
	}
	if n := firsts.Load(); n != 0 {
		t.Fatalf("OnFirst ran %d times for a resolve that yielded nothing", n)
	}
}

// -node-metadata-refresh=0 relies on this to keep the bare node name.
func TestPollZeroRefreshNeverResolves(t *testing.T) {
	var calls atomic.Int32
	initial := &kubemeta.Pod{Name: "seed"}
	get := startPoll(t, func(context.Context) (*kubemeta.Pod, error) {
		calls.Add(1)
		return testPod(), nil
	}, PollConfig[kubemeta.Pod]{Initial: initial, Log: discardLog()})

	time.Sleep(20 * time.Millisecond)
	if p := get(); p != initial {
		t.Fatalf("provider returned %+v; want the initial value", p)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("resolve called %d times with the lookup disabled", n)
	}
}

// A blip must not strip the attributes off a process's metrics.
func TestPollKeepsLastGoodValue(t *testing.T) {
	var calls atomic.Int32
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		if calls.Add(1) == 1 {
			return testPod(), nil
		}
		return nil, errors.New("gone")
	}
	get := startPoll(t, resolve, PollConfig[kubemeta.Pod]{Refresh: 5 * time.Millisecond, Log: discardLog()})

	deadline := time.Now().Add(30 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if p := get(); p == nil || p.Name != "kubescrape-agent-xyz" {
		t.Fatalf("provider returned %+v after failed refreshes; want the last good pod", p)
	}
}

// The agent hangs its readiness gate on OnFirst.
func TestPollOnFirstRunsOnceWithTheValue(t *testing.T) {
	var fired, resolves atomic.Int32
	var got atomic.Pointer[kubemeta.Pod]
	startPoll(t, func(context.Context) (*kubemeta.Pod, error) { resolves.Add(1); return testPod(), nil },
		PollConfig[kubemeta.Pod]{
			Refresh: 5 * time.Millisecond,
			OnFirst: func(p *kubemeta.Pod) { fired.Add(1); got.Store(p) },
			Log:     discardLog(),
		})

	deadline := time.Now().Add(30 * time.Second)
	for fired.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Count refreshes rather than sleep: a sleep that saw none would pass a
	// repeating OnFirst too. The resolver is one goroutine, so a later resolve
	// means the earlier ones ran to the end.
	for want := resolves.Load() + 4; resolves.Load() < want; {
		if time.Now().After(deadline) {
			t.Fatalf("only %d resolves ran; the refreshes this test needs never came", resolves.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if n := fired.Load(); n != 1 {
		t.Fatalf("onFirst fired %d times; want 1", n)
	}
	if p := got.Load(); p == nil || p.Name != "kubescrape-agent-xyz" {
		t.Fatalf("onFirst got %+v", p)
	}
}

func TestNamespace(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "  monitoring  ")
	if ns := Namespace(); ns != "monitoring" {
		t.Fatalf("Namespace() = %q; want the trimmed env value", ns)
	}
}

// The pod is re-read on the refresh cadence, so an edited label reaches the metrics.
func TestStartPodPicksUpChangedMetadata(t *testing.T) {
	var calls atomic.Int32
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		p := testPod()
		if calls.Add(1) > 1 {
			p.Labels = map[string]string{"app": "kubescrape-agent", "team": "platform"}
			p.NamespaceMetadata = &kubemeta.ObjectMeta{Labels: map[string]string{"tier": "prod"}}
		}
		return p, nil
	}
	get := startPoll(t, resolve, podPollConfig(5*time.Millisecond, discardLog()))

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if p := get(); p != nil && p.NamespaceMetadata != nil {
			if p.Labels["team"] != "platform" || p.NamespaceMetadata.Labels["tier"] != "prod" {
				t.Fatalf("pod = %+v; want the relabelled one", p)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("changed metadata never picked up after %d lookups", calls.Load())
}

type errExporter struct{ calls int }

func (e *errExporter) ExportMetrics(context.Context, pmetric.Metrics) error {
	e.calls++
	return errors.New("collector down")
}

// The span-metrics generator evicts series and clears exemplars once Export returns
// nil, so a swallowed error would destroy observations no backend received.
func TestWrapPropagatesExportErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		pod  func() *kubemeta.Pod
	}{
		{"resolved", func() *kubemeta.Pod { return testPod() }},
		{"unresolved", func() *kubemeta.Pod { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := &errExporter{}
			if err := Wrap(next, tc.pod, build).ExportMetrics(context.Background(), selfMetrics()); err == nil {
				t.Fatal("export error swallowed")
			}
			if next.calls != 1 {
				t.Fatalf("downstream called %d times", next.calls)
			}
		})
	}
}

// The (nil, nil) guard must hold on the refresh path too, keeping the last good pod.
func TestPollNilRefreshKeepsLastGoodValue(t *testing.T) {
	var calls atomic.Int32
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		if calls.Add(1) == 1 {
			return testPod(), nil
		}
		return nil, nil // no error, no value: not a successful resolution
	}
	get := startPoll(t, resolve, PollConfig[kubemeta.Pod]{Refresh: 2 * time.Millisecond, Log: discardLog()})

	deadline := time.Now().Add(30 * time.Second)
	for calls.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if p := get(); p == nil || p.Name != "kubescrape-agent-xyz" {
		t.Fatalf("provider = %+v after nil refreshes; want the last good pod", p)
	}
}

// Point the projection elsewhere: inside a pod the real one exists.
func TestNamespaceWithoutAnySource(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	defer func(p string) { namespaceProjection = p }(namespaceProjection)
	namespaceProjection = filepath.Join(t.TempDir(), "does-not-exist")
	if ns := Namespace(); ns != "" {
		t.Fatalf("Namespace() = %q with no env and no projection; a guessed namespace is worse than none", ns)
	}
}

// The projection is the metadata service's only source, since its Deployment wires no
// downward API.
func TestNamespaceFromProjection(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	defer func(p string) { namespaceProjection = p }(namespaceProjection)
	path := filepath.Join(t.TempDir(), "namespace")
	if err := os.WriteFile(path, []byte("monitoring\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	namespaceProjection = path
	if ns := Namespace(); ns != "monitoring" {
		t.Fatalf("Namespace() = %q; want the trimmed projection value", ns)
	}
}

// syncBuffer collects log output written from Poll's background goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// Under hostNetwork the hostname is the node's, so the pod-name check cannot match;
// that is supported and must not read as a misconfiguration. The proxy advice belongs
// only where nothing else explains the mismatch.
//
// Driven through podReport's own hostname field: swapping a package-level source would
// race the resolvers of other tests.
func TestPodResolutionReport(t *testing.T) {
	hostNetworkPod := func() *kubemeta.Pod {
		p := testPod()
		p.HostNetwork = true
		return p
	}
	for _, tc := range []struct {
		name     string
		hostname string
		pod      func() *kubemeta.Pod
		wantWarn bool
		want     []string
		reject   []string
	}{
		{
			name: "confirmed", hostname: "kubescrape-agent-xyz", pod: testPod,
			want:   []string{"level=INFO", "confirmed=true"},
			reject: []string{"proxy"},
		},
		{
			name: "hostNetwork", hostname: "node1", pod: hostNetworkPod,
			want:   []string{"level=INFO", "confirmed=false", "hostNetwork"},
			reject: []string{"proxy", "NAT"},
		},
		{
			// Nothing visible explains the mismatch: keep the proxy/NAT advice and name
			// the legitimate cause beside it.
			name: "unexplained", hostname: "someone-else", pod: testPod,
			wantWarn: true,
			want:     []string{"level=WARN", "spec.hostname", "proxy or NAT hop", "hostname=someone-else"},
		},
		{
			// A hostNetwork pod whose hostname is neither its own name nor its node's
			// was answered by somebody else, or renamed.
			name: "hostNetwork with a foreign hostname", hostname: "other-node", pod: hostNetworkPod,
			wantWarn: true,
			want:     []string{"level=WARN", "proxy or NAT hop"},
		},
		{
			// An unreadable hostname proves nothing: the empty string must not
			// satisfy the node-name match.
			name: "no hostname", hostname: "", pod: hostNetworkPod,
			wantWarn: true,
			want:     []string{"level=WARN"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			podReport{host: func() string { return tc.hostname }, log: log}.write(tc.pod())

			line := out.String()
			if line == "" {
				t.Fatal("no resolution report logged")
			}
			if got := strings.Contains(line, "level=WARN"); got != tc.wantWarn {
				t.Errorf("warned=%v, want %v: %s", got, tc.wantWarn, line)
			}
			for _, want := range tc.want {
				if !strings.Contains(line, want) {
					t.Errorf("report does not contain %q: %s", want, line)
				}
			}
			for _, bad := range tc.reject {
				if strings.Contains(line, bad) {
					t.Errorf("report blames %q in a benign, documented shape: %s", bad, line)
				}
			}
		})
	}
}

// The table above drives podReport directly, so this checks that StartPod's
// configuration wires it to the real hostname: the resolved pod is named after this
// machine.
func TestStartPodLogsTheResolutionReport(t *testing.T) {
	host, err := os.Hostname()
	if err != nil || host == "" {
		t.Skipf("no hostname to confirm against: %v", err)
	}
	var out syncBuffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	pod := testPod()
	pod.Name = host
	get := startPoll(t, func(context.Context) (*kubemeta.Pod, error) { return pod, nil },
		podPollConfig(time.Minute, log))

	deadline := time.Now().Add(30 * time.Second)
	for out.String() == "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if line := out.String(); !strings.Contains(line, "confirmed=true") {
		t.Fatalf("StartPod's resolution report = %q; want the confirmed line", line)
	}
	if p := get(); p == nil || p.Name != host {
		t.Fatalf("provider = %+v", p)
	}
}

// PollConfig.After holds the first lookup until the source can answer; otherwise every
// clean start warns about nothing but startup order.
func TestPollWaitsForAfterBeforeItsFirstLookup(t *testing.T) {
	var calls atomic.Int32
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		calls.Add(1)
		return testPod(), nil
	}
	after := make(chan struct{})
	cfg := podPollConfig(time.Minute, discardLog())
	cfg.After = after
	pod := startPoll(t, resolve, cfg)

	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Fatalf("resolve ran %d times before After closed: the first lookup of a source that cannot answer yet "+
			"is a guaranteed miss, and a Warn on every clean start", n)
	}
	close(after)
	deadline := time.Now().Add(30 * time.Second)
	for pod() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pod() == nil || calls.Load() != 1 {
		t.Fatalf("after After closed: pod=%v calls=%d, want the first lookup to run and succeed once", pod(), calls.Load())
	}

	var never atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	cfg = podPollConfig(time.Minute, discardLog())
	cfg.After = make(chan struct{}) // never closed
	cfg.stopped = stopped
	Poll(ctx, func(context.Context) (*kubemeta.Pod, error) { never.Add(1); return testPod(), nil }, cfg)
	cancel()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("a resolver waiting on After did not stop when its context ended")
	}
	if n := never.Load(); n != 0 {
		t.Fatalf("resolve ran %d times after the context ended while waiting", n)
	}
}
