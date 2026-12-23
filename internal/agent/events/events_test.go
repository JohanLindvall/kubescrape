// SPDX-License-Identifier: MIT

package events

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/leader"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// captureExporter records exported payloads; failN fails the first N sends.
// calls counts every attempt, failed ones included.
type captureExporter struct {
	mu    sync.Mutex
	sent  []plog.Logs
	calls int
	failN int
	err   error
}

func (c *captureExporter) attempts() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *captureExporter) ExportLogs(_ context.Context, ld plog.Logs) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.failN > 0 {
		c.failN--
		return c.err
	}
	out := plog.NewLogs()
	ld.CopyTo(out)
	c.sent = append(c.sent, out)
	return nil
}

func (c *captureExporter) records() []plog.LogRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []plog.LogRecord
	for _, ld := range c.sent {
		rls := ld.ResourceLogs()
		for i := 0; i < rls.Len(); i++ {
			sls := rls.At(i).ScopeLogs()
			for j := 0; j < sls.Len(); j++ {
				lrs := sls.At(j).LogRecords()
				for k := 0; k < lrs.Len(); k++ {
					out = append(out, lrs.At(k))
				}
			}
		}
	}
	return out
}

// fakeMeta resolves one pod.
type fakeMeta struct{ pod *kubemeta.Pod }

func (f fakeMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	if f.pod == nil {
		return nil, context.Canceled
	}
	return f.pod, nil
}

// countingMeta is fakeMeta with a lookup counter; the count is also the number
// of resources built, since the resolve is the first thing a build does.
type countingMeta struct {
	pod   *kubemeta.Pod
	calls int
}

func (m *countingMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	m.calls++
	return m.pod, nil
}

func event(name, reason, msg, typ string, rv string, count int32, when time.Time) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", ResourceVersion: rv, UID: types.UID("e-" + name),
		},
		InvolvedObject: corev1.ObjectReference{
			Kind: "Pod", Name: "web-abc", Namespace: "default", UID: "pod-uid",
		},
		Reason: reason, Message: msg, Type: typ, Count: count,
		LastTimestamp: metav1.NewTime(when),
		Source:        corev1.EventSource{Component: "kubelet"},
	}
}

// newReader wires a Reader against a fake clientset with an injectable watch.
func newReader(t *testing.T, cfg Config) (*Reader, *fake.Clientset, *watch.FakeWatcher) {
	t.Helper()
	client := fake.NewSimpleClientset()
	w := watch.NewFake()
	client.PrependWatchReactor("events", k8stesting.DefaultWatchReactor(w, nil))
	cfg.Client = client
	if cfg.Exporter == nil {
		cfg.Exporter = &captureExporter{}
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = 10 * time.Millisecond
	}
	return New(cfg), client, w
}

// The API server closes every watch opened without TimeoutSeconds after a
// random 30-60 minutes, so a healthy cluster restarts this watch 24-48 times a
// day. That close is steady state, and a Warn for it is one nobody reads — the
// stream says which it was (errWatchClosed) and only a routine one, after a
// healthy run, is demoted. A close that came QUICKLY, and every real error,
// stays a Warn.
func TestRoutineWatchCloseIsNotAWarning(t *testing.T) {
	r, _, w := newReader(t, Config{})
	r.committed.ResourceVersion = "5" // positioned: no List, straight to the watch
	w.Stop()                          // the server's clean close
	if err := r.stream(context.Background()); !errors.Is(err, errWatchClosed) {
		t.Fatalf("stream after a clean server close = %v, want errWatchClosed", err)
	}

	for _, tc := range []struct {
		name    string
		err     error
		lasted  time.Duration
		routine bool
	}{
		{"server timeout after a healthy run", errWatchClosed, 45 * time.Minute, true},
		{"at the healthy-run threshold", errWatchClosed, backoff.Cap, true},
		{"closed right after opening", errWatchClosed, time.Second, false},
		{"expired", fmt.Errorf("watch error: %w", apierrors.NewResourceExpired("too old")), time.Hour, false},
		{"export failure", errors.New("exporting events: collector down"), time.Hour, false},
	} {
		if got := routineWatchClose(tc.err, tc.lasted); got != tc.routine {
			t.Errorf("%s: routineWatchClose = %v, want %v", tc.name, got, tc.routine)
		}
	}
}

// A Modified event is a NEW occurrence: Kubernetes aggregates repeats into
// one object with a growing count, so handling only Added would lose
// "BackOff x47" — the most diagnostically valuable event there is.
func TestModifiedIsAnOccurrence(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1})
	ctx := t.Context()

	now := time.Now()
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "BackOff", "back-off", "Warning", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.handle(ctx, watch.Event{Type: watch.Modified, Object: event("a", "BackOff", "back-off", "Warning", "11", 47, now)}); err != nil {
		t.Fatal(err)
	}
	// Deleted is TTL expiry, not an occurrence.
	if err := r.handle(ctx, watch.Event{Type: watch.Deleted, Object: event("a", "BackOff", "back-off", "Warning", "12", 47, now)}); err != nil {
		t.Fatal(err)
	}
	recs := exp.records()
	if len(recs) != 2 {
		t.Fatalf("records = %d, want 2 (Added + Modified, never Deleted)", len(recs))
	}
	if v, ok := recs[1].Attributes().Get("k8s.event.count"); !ok || v.Int() != 47 {
		t.Fatalf("the repeat must carry its count, got %v", v.AsString())
	}
	if recs[0].SeverityNumber() != plog.SeverityNumberWarn {
		t.Fatalf("Warning must map to WARN, got %v", recs[0].SeverityNumber())
	}
	if r.committed.ResourceVersion != "12" && r.committed.ResourceVersion != "11" {
		t.Fatalf("position did not advance: %q", r.committed.ResourceVersion)
	}
}

// A bookmark carries only a position. Applying it while a batch is pending
// would put the committed position AHEAD of unexported records — a gap on the
// next resume. It must wait for the flush that covers them.
func TestBookmarkNeverOvertakesUnexportedRecords(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000}) // never auto-flushes
	ctx := context.Background()
	now := time.Now()

	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "Started", "m", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	bookmark := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "99"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: bookmark}); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion == "99" {
		t.Fatal("bookmark advanced the position past an unexported record")
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion != "99" {
		t.Fatalf("after the flush the bookmark must apply, got %q", r.committed.ResourceVersion)
	}

	// With nothing buffered, a bookmark applies immediately — that is what
	// keeps an idle cluster's position inside the API server's watch window.
	bookmark2 := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "120"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: bookmark2}); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion != "120" {
		t.Fatalf("idle bookmark not applied, got %q", r.committed.ResourceVersion)
	}
}

// A failed export must NOT advance the position: the batch is retried, and a
// process death replays from where the collector last acknowledged.
func TestPositionOnlyAdvancesAfterAck(t *testing.T) {
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000})
	ctx := context.Background()

	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "Started", "m", "Normal", "10", 1, time.Now())}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err == nil {
		t.Fatal("a transient export failure must surface")
	}
	if r.committed.ResourceVersion != "" {
		t.Fatalf("position advanced past an unacknowledged batch: %q", r.committed.ResourceVersion)
	}
	if len(r.batch) != 1 {
		t.Fatalf("batch must be retained for the retry, got %d", len(r.batch))
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion != "10" {
		t.Fatalf("position after ack = %q, want 10", r.committed.ResourceVersion)
	}
}

// After a relist the whole TTL window arrives again; the watermark drops what
// was already exported, biased toward re-emitting (at-least-once).
func TestWatermarkFiltersReplay(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	base := time.Now()
	r.committed.Watermark = base
	r.replaying = true  // the state the backlog walk runs in (replayBacklog)
	r.replayFrom = base // frozen by stream() from the committed watermark

	if r.wanted(event("old", "R", "m", "Normal", "1", 1, base.Add(-time.Minute))) {
		t.Fatal("an event older than the watermark must be filtered")
	}
	if !r.wanted(event("same", "R", "m", "Normal", "2", 1, base)) {
		t.Fatal("an event exactly at the watermark must be kept (bias to duplicates)")
	}
	if !r.wanted(event("new", "R", "m", "Normal", "3", 1, base.Add(time.Minute))) {
		t.Fatal("a newer event must be kept")
	}
}

// The involved pod's identity becomes the RESOURCE, so events correlate with
// that pod's logs and metrics; an unresolvable pod still correlates by name.
func TestResourceCarriesInvolvedPodIdentity(t *testing.T) {
	pod := &kubemeta.Pod{
		Name: "web-abc", Namespace: "default", UID: "pod-uid", NodeName: "node1",
		Owners: []kubemeta.Owner{{Kind: "Deployment", Name: "web"}},
	}
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1, Meta: fakeMeta{pod: pod}})
	if err := r.handle(context.Background(), watch.Event{
		Type: watch.Added, Object: event("a", "Killing", "Stopping container", "Normal", "10", 1, time.Now()),
	}); err != nil {
		t.Fatal(err)
	}
	rl := exp.sent[0].ResourceLogs().At(0).Resource().Attributes()
	for k, want := range map[string]string{
		"k8s.pod.name": "web-abc", "k8s.namespace.name": "default",
		"k8s.deployment.name": "web", "service.name": "web",
	} {
		v, ok := rl.Get(k)
		if !ok || v.Str() != want {
			t.Errorf("resource[%s] = %q (present=%v), want %q", k, v.AsString(), ok, want)
		}
	}
	// The singleton's OWN node must never leak onto records about other nodes.
	if _, ok := rl.Get("k8s.node.name"); ok {
		if v, _ := rl.Get("k8s.node.name"); v.Str() != "node1" {
			t.Errorf("k8s.node.name = %q, want the involved pod's node", v.Str())
		}
	}
}

// A UID mismatch means a recreated pod of the same name: it must not lend its
// identity to an event about its predecessor.
func TestStalePodIdentityRejected(t *testing.T) {
	pod := &kubemeta.Pod{Name: "web-abc", Namespace: "default", UID: "different-uid"}
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1, Meta: fakeMeta{pod: pod}})
	if err := r.handle(context.Background(), watch.Event{
		Type: watch.Added, Object: event("a", "R", "m", "Normal", "10", 1, time.Now()),
	}); err != nil {
		t.Fatal(err)
	}
	a := exp.sent[0].ResourceLogs().At(0).Resource().Attributes()
	if v, ok := a.Get("k8s.pod.uid"); ok && v.Str() == "different-uid" {
		t.Fatal("a recreated pod's identity was applied to its predecessor's event")
	}
	if v, ok := a.Get("k8s.pod.name"); !ok || v.Str() != "web-abc" {
		t.Fatal("an unresolved pod must still correlate by name")
	}
}

// A kubelet event about a static pod carries the UID the kubelet minted from
// the manifest; the API server's mirror pod has another and names the first in
// an annotation.
func TestStaticPodEventCarriesItsPod(t *testing.T) {
	const manifestUID = "3f1c0f8f6f3d1a3f0f4b3f8a9d2e7c55"
	mirror := func(annotation, uid string) *kubemeta.Pod {
		return &kubemeta.Pod{
			Name: "web-abc", Namespace: "default", UID: "mirror-uid", NodeName: "cp-1",
			Labels:      map[string]string{"app.kubernetes.io/name": "etcd"},
			Annotations: map[string]string{annotation: uid},
		}
	}
	for _, tc := range []struct {
		name     string
		pod      *kubemeta.Pod
		accepted bool
	}{
		{"config.mirror", mirror("kubernetes.io/config.mirror", manifestUID), true},
		{"config.hash", mirror("kubernetes.io/config.hash", manifestUID), true},
		{"mirror of an earlier manifest", mirror("kubernetes.io/config.mirror", "0000000000000000000000000000aaaa"), false},
		{"unrelated annotation", mirror("example.com/config.mirror", manifestUID), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := obs.EventsUnresolved.WithLabelValues(reasonUIDMismatch).Value()
			exp := &captureExporter{}
			r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1, Meta: fakeMeta{pod: tc.pod}})
			e := event("a", "Unhealthy", "m", "Warning", "10", 1, time.Now())
			e.InvolvedObject.UID = manifestUID
			if err := r.handle(context.Background(), watch.Event{Type: watch.Added, Object: e}); err != nil {
				t.Fatal(err)
			}

			got := exp.sent[0].ResourceLogs().At(0).Resource().Attributes().AsRaw()
			want := map[string]any{"k8s.pod.name": "web-abc"}
			refused := 1.0
			if tc.accepted {
				want["k8s.pod.uid"] = "mirror-uid"
				want["k8s.node.name"] = "cp-1"
				want["k8s.pod.label.app.kubernetes.io/name"] = "etcd"
				refused = 0
			}
			for _, k := range []string{"k8s.pod.name", "k8s.pod.uid", "k8s.node.name", "k8s.pod.label.app.kubernetes.io/name"} {
				if got[k] != want[k] {
					t.Errorf("%s = %v, want %v (resource %v)", k, got[k], want[k], got)
				}
			}
			if d := obs.EventsUnresolved.WithLabelValues(reasonUIDMismatch).Value() - before; d != refused {
				t.Errorf("uid_mismatch moved by %v, want %v", d, refused)
			}
		})
	}
}

// logs.rules apply to events exactly as they do to container logs and journal
// entries, including the synthetic __severity__ key.
func TestRulesDropEvents(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", Match: []string{"__severity__=info"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 2, Chain: logchain.Config{Rules: rules}})
	ctx := context.Background()
	now := time.Now()
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("n", "Started", "normal", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("w", "Failed", "warning", "Warning", "11", 1, now)}); err != nil {
		t.Fatal(err)
	}
	recs := exp.records()
	if len(recs) != 1 || recs[0].Body().Str() != "warning" {
		t.Fatalf("records = %d, want only the Warning kept", len(recs))
	}
	// Dropped records still advance the position — the batch is settled.
	if r.committed.ResourceVersion != "11" {
		t.Fatalf("position = %q, want 11 (a dropped record still advances)", r.committed.ResourceVersion)
	}
}

// An expired resourceVersion clears the resume point so the next stream
// relists, while keeping the watermark that filters the replay.
func TestExpiryClearsResourceVersionButKeepsWatermark(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	mark := time.Now()
	r.committed = Position{ResourceVersion: "10", Watermark: mark}
	r.pendingRV = "12"
	r.expire("watch")
	if r.committed.ResourceVersion != "" {
		t.Fatal("an expired position must be cleared so the next stream relists")
	}
	if !r.committed.Watermark.Equal(mark) {
		t.Fatal("the watermark must survive to filter the replay")
	}
	// The pending bookmark goes with it, and that is load-bearing rather than
	// tidiness: expire is the ONLY path that empties the committed revision, so
	// it is the only path into a relist that can be carrying one. A bookmark
	// surviving into the replay would be applied by the first flush that
	// empties the batch — mid-walk — and settle's pending-bookmark branch
	// SECURES the replay, releasing the position hold over a backlog only
	// partly read. A restart from that position skips the rest of it.
	if r.pendingRV != "" {
		t.Fatalf("pendingRV = %q after an expiry; a dead stream's bookmark must not be able to secure the "+
			"replay that follows", r.pendingRV)
	}
}

func TestValidateStartMode(t *testing.T) {
	for _, ok := range []string{"", "auto", "end", "start"} {
		if err := ValidateStartMode(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	if err := ValidateStartMode("middle"); err == nil || !strings.Contains(err.Error(), "invalid") {
		t.Fatalf("unknown mode must be rejected, got %v", err)
	}
}

// A cold start in "end" mode takes a resourceVersion without ingesting the
// backlog; "start" replays whatever the API server still holds.
func TestColdStartModes(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "424242"}}, nil
	})
	r := New(Config{Client: client, StartMode: StartEnd})
	start, err := r.startResourceVersion(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if start.rv != "424242" || start.redelivers || start.replay {
		t.Fatalf("end mode must start at the current revision without redelivery or replay, got %+v", start)
	}

	r = New(Config{Client: client, StartMode: StartBeginning})
	if start, err = r.startResourceVersion(context.Background()); err != nil || !start.replay || !start.redelivers {
		t.Fatalf("start mode must replay the backlog (%+v, err=%v)", start, err)
	}

	// A stored position always wins over the start mode.
	r = New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "77" || !start.redelivers || start.replay {
		t.Fatalf("a stored position must win and redeliver without a replay (%+v, err=%v)", start, err)
	}
}

// A 410 Gone must REPLAY the watch window, not skip to the current revision:
// the whole point of the watermark is that a relist can re-receive what the
// expired watch missed. Taking the cold-start policy there would drop every
// event between the expired version and now.
func TestExpiryRelistsRatherThanSkippingAhead(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "999"}}, nil
	})
	r := New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	r.committed.Watermark = time.Now().Add(-time.Minute) // something was exported

	r.expire("watch")
	start, err := r.startResourceVersion(context.Background())
	if err != nil || !start.replay {
		t.Fatalf("after Gone the reader must replay the backlog (%+v, err=%v)", start, err)
	}
	// The relist SURVIVES a failed attempt: a watch that dies before anything
	// commits must relist again, or the gap is lost after all.
	if start, err = r.startResourceVersion(context.Background()); err != nil || !start.replay {
		t.Fatalf("an uncommitted relist must persist (%+v, err=%v)", start, err)
	}
	// A commit secures the replay and disarms it.
	r.settle(Position{ResourceVersion: "1001", Watermark: time.Now()}, len(r.batch))
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "1001" || start.replay {
		t.Fatalf("after a commit the reader resumes from it (%+v, err=%v)", start, err)
	}
	if r.relist {
		t.Fatal("a commit must disarm the relist")
	}

	// Nothing exported yet: with a zero watermark a replay is unfiltered, so
	// -events-start=end must not turn its first expiry into the full backlog.
	r = New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	r.expire("watch")
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "999" || start.replay {
		t.Fatalf("a watermark-less expiry must honour the start mode (%+v, err=%v)", start, err)
	}
}

// A restarted stream that resumes from the committed position re-delivers
// everything already buffered — retaining the batch would export the whole
// backlog once per restart and grow memory without bound while the collector
// is down. Only the cold skip-the-backlog start, whose revision is past the
// buffered entries, may keep them.
func TestRestartDropsRedeliveredBatch(t *testing.T) {
	newStopped := func() *fake.Clientset {
		client := fake.NewSimpleClientset()
		client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "500"}}, nil
		})
		w := watch.NewFake()
		w.Stop() // the stream sees a closed channel and returns right away
		client.PrependWatchReactor("events", k8stesting.DefaultWatchReactor(w, nil))
		return client
	}

	// Redelivering restart (a committed position): batch and stale bookmark go.
	r := New(Config{Client: newStopped(), Exporter: &captureExporter{}})
	r.committed.ResourceVersion = "77"
	r.batch = []entry{{rv: "80"}, {rv: "81"}}
	r.pendingRV = "99"
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if len(r.batch) != 0 || r.pendingRV != "" {
		t.Fatalf("batch=%d pendingRV=%q, want the redelivered backlog dropped", len(r.batch), r.pendingRV)
	}

	// Cold skip-the-backlog restart: the new revision is PAST the buffered
	// entries — they are not re-delivered and must be retained.
	r = New(Config{Client: newStopped(), Exporter: &captureExporter{}, StartMode: StartEnd})
	r.batch = []entry{{rv: "80"}}
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if len(r.batch) != 1 {
		t.Fatalf("batch=%d, want the un-redelivered entry retained", len(r.batch))
	}
}

// The watermark must NOT filter a live or position-resumed stream. Event
// timestamps come from whichever component reported the event — kubelet events
// are second-truncated metav1.Time, scheduler and controller-manager events are
// microsecond MicroTime — so filtering there dropped every event whose
// reporter's clock trailed the watermark. One fast clock latched a future
// watermark, and since the watermark is persisted in the position ConfigMap,
// the blackout survived restarts and leader handover.
func TestWatermarkDoesNotFilterLiveStream(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	base := time.Now()
	r.committed.Watermark = base
	r.replaying = false // positioned by a committed resourceVersion, or live

	for _, when := range []time.Time{
		base.Add(-time.Minute),    // a lagging reporter's clock
		base.Add(-time.Second),    // second-truncated kubelet timestamp
		base.Add(-24 * time.Hour), // a badly skewed node
	} {
		if !r.wanted(event("live", "R", "m", "Normal", "9", 1, when)) {
			t.Fatalf("a live event at %v was dropped: the watermark only applies to a replay", when)
		}
	}
}

// The replay filter's boundary is frozen for the whole WALK and does not follow
// the commits the walk makes. A backlog page that flushes raises the exported
// high-water, and the pages after it carry OLDER timestamps (a list arrives in
// key order, not time order): filtering those against the live watermark drops
// them as "already exported" when they never were, destroying exactly the gap
// the relist exists to recover. And the commit itself is HELD for the same
// reason — an advanced position strands the undelivered remainder on a restart
// — with the exported high-water accumulating aside until the walk secures.
//
// Driven through the real walk, one page at a time, so the mid-walk state is
// the one replayBacklog actually produces rather than one a test arranged.
func TestReplayFilterSurvivesACommit(t *testing.T) {
	base := time.Now()
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	var r *Reader
	// The reader's state at the moment the SECOND page is requested: page one's
	// entry has been exported and acked by then (BatchSize 1).
	var midReplaying bool
	var midFrom, midWatermark, midHeld time.Time
	var midPos string
	page := 0
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		page++
		if page == 1 {
			// Newer than the boundary and newer than anything else in the
			// backlog: exporting it is what would advance a live watermark.
			return true, backlogPage("9900500", "page-2",
				event("newest", "BackOff", "m", "Warning", "9900400", 1, base.Add(time.Second))), nil
		}
		midReplaying, midFrom = r.replaying, r.replayFrom
		midWatermark, midHeld, midPos = r.committed.Watermark, r.heldWatermark, r.committed.ResourceVersion
		// OLDER than the entry page 1 exported, but newer than the frozen
		// boundary: still owed, and only a filter that followed the commit
		// would drop it.
		return true, backlogPage("9900500", "",
			event("owed", "Started", "m", "Normal", "9900100", 1, base.Add(-30*time.Second))), nil
	})
	client.stopWatches()
	exp := &captureExporter{}
	r = New(Config{Client: client, Exporter: exp, BatchSize: 1, FlushInterval: time.Hour})
	// Everything up to an hour ago was exported before the Gone that armed the
	// relist; the backlog re-reads the window since.
	startWatermark := base.Add(-time.Hour)
	r.committed.Watermark = startWatermark
	r.relist = true
	wantFrom := startWatermark.Add(-replaySlack)

	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if !midReplaying {
		t.Error("the filter was disarmed by a mid-walk commit; the rest of the backlog would re-export as duplicates")
	}
	if !midFrom.Equal(wantFrom) {
		t.Errorf("replayFrom moved to %v mid-walk, want the boundary frozen at %v", midFrom, wantFrom)
	}
	if !midWatermark.Equal(startWatermark) {
		t.Errorf("committed watermark = %v mid-walk, want it still at %v: an advanced one makes the NEXT "+
			"replay drop the undelivered older-timestamp remainder", midWatermark, startWatermark)
	}
	if midPos != "" {
		t.Errorf("position %q committed mid-walk; a restarted stream skips the undelivered lower-RV backlog", midPos)
	}
	if !midHeld.After(base) {
		t.Errorf("exported high-water = %v, want it held aside for the fold on secure", midHeld)
	}
	if got := len(exp.records()); got != 2 {
		t.Fatalf("exported %d records, want both pages': the page-2 entry is older than the page-1 commit "+
			"and a filter that followed that commit drops it", got)
	}
	// The walk is over: the hold releases, the held high-water folds in and the
	// snapshot revision is the committed position.
	if !r.committed.Watermark.Equal(midHeld) {
		t.Errorf("committed watermark = %v after the walk, want the held %v folded in", r.committed.Watermark, midHeld)
	}
	if r.committed.ResourceVersion != "9900500" {
		t.Errorf("committed = %q after the walk, want the list snapshot", r.committed.ResourceVersion)
	}
}

// A stream death mid-replay must resume as a RELIST, never positioned: the
// backlog arrives in store order, so any position committed from a rendered
// prefix (its maximum included) lies PAST lower-RV backlog entries the dead
// stream never delivered — a positioned resume silently loses them. The
// commits are held while the replay is unsecured, so the next attempt
// relists and the watermark (also held) still filters what was exported.
//
// The backlog entries go in through replayItem, which is the walk's own
// per-item step. Feeding them to handle() instead would drive a state the
// stream cannot produce — a WATCH event arriving with the backlog flag set —
// and would quietly pin the filter to the watch path, which is the one place
// it must never be applied.
func TestStreamDeathMidReplayRelistsAgain(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000})
	ctx := context.Background()
	base := time.Now().Add(-time.Hour)
	r.committed.Watermark = base // something was exported before the Gone
	r.expire("test")             // the API server dropped our resourceVersion
	if !r.relist {
		t.Fatal("precondition: relist armed")
	}
	start, err := r.startResourceVersion(ctx)
	if err != nil || !start.replay || !start.redelivers {
		t.Fatalf("relist start = (%+v, %v), want a full replay", start, err)
	}
	r.replaying, r.replaySecured = true, false

	// The replay delivers in STORE order: [100, 900] flush and ack while 200
	// is still undelivered.
	for _, ev := range []string{"9900100", "9900900"} {
		if _, err := r.replayItem(ctx, event("e"+ev, "R", "m", "Normal", ev, 1, base.Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}

	// The stream dies here. The next attempt must relist, not resume at 900.
	next, err := r.startResourceVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !next.replay {
		t.Fatalf("resumed positioned at %q after a mid-replay flush; the undelivered lower-RV backlog is lost", next.rv)
	}
	if !r.relist {
		t.Fatal("relist disarmed by a mid-replay commit")
	}
}

// settle commits the batch's HIGHEST resourceVersion, not its last. A relist
// delivers the backlog in store order, so the last entry is routinely older
// than one earlier in the batch.
func TestSettleCommitsTheBatchMaximum(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000})
	ctx := context.Background()
	base := time.Now()
	for _, rv := range []string{"9880001", "9900412", "9885000"} {
		if err := r.handle(ctx, watch.Event{Type: watch.Added,
			Object: event("e"+rv, "R", "m", "Normal", rv, 1, base)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "9900412" {
		t.Fatalf("committed %q; want the batch maximum 9900412 — committing the last entry walks the position backwards", got)
	}
}

// A bookmark seen while a batch was pending must never walk the committed
// position BACKWARDS. Bookmarks arrive interleaved with events, so one observed
// before the last few entries of a flush window carries an OLDER
// resourceVersion than the batch does; applying it unconditionally rolled the
// position back by up to a flush window, and the next restart or leader
// handover then redelivered every event in between.
func TestBookmarkNeverWalksThePositionBackwards(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000}) // never auto-flushes
	ctx := context.Background()
	now := time.Now()

	// A bookmark arrives mid-window, then two events with HIGHER revisions.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "Started", "m", "Normal", "9900100", 1, now)}); err != nil {
		t.Fatal(err)
	}
	stale := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "9900150"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: stale}); err != nil {
		t.Fatal(err)
	}
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("b", "Started", "m", "Normal", "9900400", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "9900400" {
		t.Fatalf("committed %q; want 9900400 — a bookmark older than the batch it was interleaved with must not roll the position back, or the next restart redelivers everything after it", got)
	}
	if r.pendingRV != "" {
		t.Errorf("pendingRV = %q; a consumed bookmark must be cleared either way", r.pendingRV)
	}
}

// The same two guards on the OTHER bookmark arm — the one handle() takes when
// nothing is buffered, which applies the bookmark itself instead of leaving it
// to settle. One decision, two places, so they must answer alike: never
// backwards, and the pending copy spent rather than left for the next
// emptying flush to apply a second time.
func TestIdleBookmarkAppliesTheSameGuardsAsAFlush(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	ctx := context.Background()
	r.committed.ResourceVersion = "9900400"

	stale := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "9900150"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: stale}); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "9900400" {
		t.Errorf("committed %q; a bookmark older than the committed position must not roll it back — a restart then redelivers everything after it", got)
	}
	if got := r.pendingRV; got != "" {
		t.Errorf("pendingRV = %q; a bookmark this arm consumed must not be left for the next flush to apply again", got)
	}

	// A NEWER one still applies immediately: that is what keeps an idle
	// cluster's position inside the API server's watch window.
	fresh := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "9900500"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: fresh}); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "9900500" {
		t.Errorf("committed %q; an idle bookmark newer than the position must apply", got)
	}
	if got := r.pendingRV; got != "" {
		t.Errorf("pendingRV = %q after an applied bookmark", got)
	}
}

// The same guard on the batch itself: a relist delivers the TTL backlog in
// store order, so a later flush can carry entries OLDER than what an earlier
// one already committed. settle must keep the maximum.
func TestSettleNeverRegressesTheCommittedPosition(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	r.committed.ResourceVersion = "9900400"
	mark := time.Now()
	r.committed.Watermark = mark

	r.settle(Position{ResourceVersion: "9880001", Watermark: mark.Add(-time.Minute)}, len(r.batch))
	if got := r.committed.ResourceVersion; got != "9900400" {
		t.Errorf("committed %q after settling an older batch; want 9900400 held — a backwards position redelivers every event in between on the next resume", got)
	}
	if !r.committed.Watermark.Equal(mark) {
		t.Errorf("watermark moved backwards to %v (was %v); the replay filter would stop dropping what was already exported",
			r.committed.Watermark, mark)
	}

	// A non-numeric resourceVersion is not comparable, so it must be REFUSED
	// rather than guessed at — the conservative direction is keeping what we
	// have, since a wrong guess forward is outright loss.
	r.settle(Position{ResourceVersion: "not-a-number", Watermark: mark}, len(r.batch))
	if got := r.committed.ResourceVersion; got != "9900400" {
		t.Errorf("committed %q from an uncomparable resourceVersion; want the known-good 9900400 kept", got)
	}
}

// The shutdown budget is DERIVED from the lease renew deadline the caller stops
// this work within, so the two cannot drift apart. A hard-coded budget above
// the deadline made a slow final flush report "leader work did not stop", which
// startEvents treats as fatal — the process exited non-zero and took the
// co-located -azure-diagnostics consumer with it.
func TestShutdownBudgetStaysUnderTheRenewDeadline(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	def := r.shutdownBudget()
	if def != leader.DefaultRenewDeadline/2 {
		t.Errorf("default budget = %v, want half the leader renew deadline (%v)", def, leader.DefaultRenewDeadline/2)
	}
	if def >= leader.DefaultRenewDeadline {
		t.Errorf("default budget %v is not below the renew deadline %v: a slow final flush is reported as a stuck leader and fails the process",
			def, leader.DefaultRenewDeadline)
	}
	// An explicit budget is honoured verbatim — it is how a caller with a
	// longer lease widens the window.
	r, _, _ = newReader(t, Config{StopBudget: 3 * time.Second})
	if got := r.shutdownBudget(); got != 3*time.Second {
		t.Errorf("explicit budget = %v, want 3s", got)
	}
	// ...including a negative one, which must fall back rather than produce an
	// already-expired context that cancels the final flush before it starts.
	r, _, _ = newReader(t, Config{StopBudget: -time.Second})
	if got := r.shutdownBudget(); got <= 0 {
		t.Errorf("budget = %v for a negative StopBudget; the final flush would run on an already-expired context and the last events would be lost", got)
	}
}

// Whether a stream REPLAYS is derived per stream, from where it can start, and
// nothing inside the stream may change it. It decides two things: the watermark
// filter (armed for a backlog re-read, never for a positioned or live watch)
// and the position hold. Getting it wrong in either direction is a data bug — a
// stuck-on filter drops live events whose reporter's clock trails the
// watermark, a cleared one re-exports the rest of a backlog.
//
// The observable is the POSITION: a replay commits its list's snapshot revision
// once the backlog is exported (here an empty one, so immediately), while a
// positioned or cold-skip stream commits nothing of its own. That is the whole
// bug this pins — the replay used to wait for a bookmark that never comes for
// core/v1 events, so the position stopped advancing after the first relist and
// every restart replayed the entire event TTL.
func TestReplayingIsDerivedPerStream(t *testing.T) {
	newStopped := func() *fake.Clientset {
		client := fake.NewSimpleClientset()
		client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "500"}}, nil
		})
		w := watch.NewFake()
		w.Stop() // the stream sees a closed channel and returns right away
		client.PrependWatchReactor("events", k8stesting.DefaultWatchReactor(w, nil))
		return client
	}

	for _, tc := range []struct {
		name string
		// setup runs before the stream; wantPos is the committed position it
		// must leave behind ("" = nothing of its own committed).
		setup   func(*Reader)
		mode    string
		replays bool
		wantPos string
	}{
		// Cold start, skip the backlog: positioned at the List revision, and
		// nothing before it was ever consumed, so nothing commits.
		{"cold-end", func(*Reader) {}, StartEnd, false, ""},
		// Cold start from the beginning: the whole TTL backlog is re-read.
		{"cold-start", func(*Reader) {}, StartBeginning, true, "500"},
		// A committed position: the API server delivers only what follows.
		{"committed-resume", func(r *Reader) { r.committed.ResourceVersion = "77" }, StartEnd, false, "77"},
		// A relist after Gone: re-read the backlog, and the watermark is what
		// keeps the replay from re-exporting.
		{"relist-after-gone", func(r *Reader) {
			r.committed.ResourceVersion = "77"
			r.committed.Watermark = time.Now().Add(-time.Minute)
			r.expire("watch")
		}, StartEnd, true, "500"},
		// An expiry with nothing ever exported honours the start mode instead
		// (a zero watermark cannot filter anything).
		{"expiry-without-watermark", func(r *Reader) {
			r.committed.ResourceVersion = "77"
			r.expire("watch")
		}, StartEnd, false, ""},
		// A stale flag from the PREVIOUS stream must be re-derived, not
		// inherited: the stream that follows a relist is positioned exactly.
		{"stale-flag-recomputed", func(r *Reader) {
			r.replaying = true
			r.committed.ResourceVersion = "77"
		}, StartEnd, false, "77"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := New(Config{Client: newStopped(), Exporter: &captureExporter{}, StartMode: tc.mode})
			tc.setup(r)
			if err := r.stream(context.Background()); err == nil {
				t.Fatal("the pre-stopped watch must end the stream")
			}
			// The walk is over by the time the watch is established, however
			// the stream started: the filter must never outlive the backlog.
			if r.replaying {
				t.Fatal("replaying still set after stream(): the watch would filter live events against a frozen watermark")
			}
			if !r.replaySecured {
				t.Fatal("replay left unsecured after an empty backlog: the position hold is permanent and the ConfigMap never advances again")
			}
			if got := r.committed.ResourceVersion; got != tc.wantPos {
				t.Fatalf("committed = %q after stream(), want %q (replays=%v)", got, tc.wantPos, tc.replays)
			}
			if tc.replays && r.relist {
				t.Fatal("a secured replay must disarm the relist, or every restart replays the whole event TTL again")
			}
			// The filter's boundary is snapshotted by the SAME call. Without
			// this assertion the only production writer of replayFrom could be
			// deleted with the suite still green — and a zero boundary
			// disables the filter, re-exporting a whole TTL window.
			//
			// It is the watermark MINUS replaySlack: the watermark is a maximum
			// over timestamps from unsynchronised clocks at two precisions, so a
			// strict boundary drops never-exported events on the one path that
			// exists to recover them. A zero watermark stays zero (the filter is
			// off, which the replaying flag above governs).
			want := r.committed.Watermark
			if !want.IsZero() {
				want = want.Add(-replaySlack)
			}
			if !r.replayFrom.Equal(want) {
				t.Fatalf("replayFrom = %v after stream(), want %v (watermark %v less the replay slack)",
					r.replayFrom, want, r.committed.Watermark)
			}
		})
	}
}

// (TestReplayingSurvivesCommitsAndBookmarks lived here. It drove handle() with
// the backlog flag set — a state stream() cannot produce, since replayBacklog
// clears the flag before the watch is opened — and its prose described the
// bookmark as the thing that proves a backlog delivered, which for core/v1
// events never arrives. Each of its assertions has a home that exercises the
// real mechanism: the filter surviving a mid-walk commit and the position hold
// are TestReplayFilterSurvivesACommit above, the relist staying armed until the
// backlog is exported is TestStreamDeathMidReplayRelistsAgain, the release is
// TestReplayCommitsWithoutABookmark, and the bookmark path that must not rot is
// TestBookmarkStillSecuresAReplay, which says in as many words that it forces a
// state nothing reaches.)

// A relist delivers the backlog in STORE order, not time order, so a batch
// committed mid-replay routinely carries a timestamp NEWER than events still
// to come. Filtering against the live committed watermark therefore dropped
// those as "already exported" when they never were — destroying exactly the
// gap the relist exists to recover, silently, and unrecoverably (settle
// commits the batch maximum, so a restart cannot reach back either).
func TestReplayFilterIsFrozenAtStreamStart(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	base := time.Now()
	r.committed.Watermark = base.Add(-time.Hour) // everything since is unexported
	r.replaying = true
	r.replayFrom = r.committed.Watermark

	// A batch commits mid-replay carrying the newest event in the backlog.
	r.committed.Watermark = base

	// An event OLDER than that commit but newer than where the replay started
	// is still owed: it must survive the filter.
	owed := event("owed", "R", "m", "Normal", "7", 1, base.Add(-30*time.Minute))
	if !r.wanted(owed) {
		t.Fatal("an unexported event was dropped because a mid-replay commit advanced the live watermark past it")
	}

	// The frozen boundary still filters what really was exported before.
	if r.wanted(event("done", "R", "m", "Normal", "8", 1, base.Add(-2*time.Hour))) {
		t.Fatal("an event exported before this replay began was re-emitted")
	}
}

// Severity TEXT casing is a cross-producer contract, not a local style choice:
// convert runs logenrich.Apply with overwrite semantics over every record, and
// enrich writes its six level names in lowercase. Uppercase here meant one
// event shipped "WARN" and the next shipped "warn" purely because the second
// message happened to parse. journald and azurediag carry the same assertion.
func TestSeverityTextIsLowercase(t *testing.T) {
	for _, typ := range []string{"Warning", "Normal", "", "Something"} {
		_, text := severityOf(typ)
		if text == "" || text != strings.ToLower(text) {
			t.Errorf("severityOf(%q) text = %q, want a lowercase level name", typ, text)
		}
	}
}

// A permanently rejected batch is skipped past — real, deliberate loss. Count
// the RECORDS, not just the batch: an events batch is up to BatchSize entries,
// so the batch counter answers whether a loss happened and never how big it
// was.
func TestPermanentRejectionCountsRecords(t *testing.T) {
	exp := &captureExporter{failN: 1, err: &otlpexport.HTTPStatusError{Code: 400, Body: "bad payload"}}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000})
	ctx := context.Background()
	now := time.Now()
	for _, rv := range []string{"1", "2", "3", "4"} {
		if err := r.handle(ctx, watch.Event{Type: watch.Added,
			Object: event("e"+rv, "R", "m", "Normal", rv, 1, now)}); err != nil {
			t.Fatal(err)
		}
	}

	beforeBatches := obs.EventsDropped.Value()
	beforeRecords := obs.EventsDroppedRecords.Value()
	if err := r.flush(ctx); err != nil {
		t.Fatalf("a permanent rejection must be skipped past, not returned: %v", err)
	}
	if got := obs.EventsDropped.Value() - beforeBatches; got != 1 {
		t.Fatalf("dropped batches = %v, want 1", got)
	}
	if got := obs.EventsDroppedRecords.Value() - beforeRecords; got != 4 {
		t.Fatalf("dropped records = %v, want 4 — the batch counter alone cannot size the loss", got)
	}
}

// Before the first ACKED export there is no committed resourceVersion, and the
// cold-start branch took a fresh List — whose revision is the CURRENT store
// revision. So every stream restart in that window began AFTER everything that
// had happened since the previous watch died, losing it silently.
//
// The window is not narrow: any export failure tears the stream down, Run backs
// off and restarts, and nothing commits while the collector is down — so on a
// fresh install with an unreachable collector the gap is the whole outage. Only
// restart and failure counters moved; no drop counter existed.
//
// A stream that has already run in this process must resume from the highest
// revision it observed instead.
func TestColdRestartResumesFromTheHighestSeenRevision(t *testing.T) {
	var lists int
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists++
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "500"}}, nil
	})
	r := New(Config{Client: client, Exporter: &captureExporter{}, StartMode: StartEnd})

	// First stream: no committed position and nothing seen -> List.
	start, err := r.startResourceVersion(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if start.rv != "500" || start.redelivers {
		t.Fatalf("first start: %+v, want rv 500 without redelivery", start)
	}
	if lists != 1 {
		t.Fatalf("first start issued %d Lists, want 1", lists)
	}

	// The stream observes events but NOTHING is acked (the collector is down).
	r.noteSeen("501")
	r.noteSeen("507")
	r.noteSeen("503") // out of order: the highest must win
	if r.committed.ResourceVersion != "" {
		t.Fatal("setup: nothing should be committed")
	}

	// The stream dies and restarts. It must resume at 507, not re-List at 500
	// (or at whatever the store has advanced to since).
	start, err = r.startResourceVersion(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if start.rv != "507" {
		t.Errorf("cold restart resumed at %q, want 507 — the events between the dead watch "+
			"and the restart are lost", start.rv)
	}
	if start.redelivers {
		t.Error("resuming past the seen revision does not redeliver, so the batch must be retained")
	}
	if lists != 1 {
		t.Errorf("cold restart issued another List (%d total): that is the gap", lists)
	}

	// A Gone revision is dead: the in-process memory of it must go too, or the
	// restart resumes from a revision the API server has dropped.
	r.expire("watch")
	if r.seenRV != "" {
		t.Error("expire() must clear seenRV; a Gone revision cannot be resumed from")
	}
}

// The watermark is a running MAXIMUM over timestamps written by whichever
// component reported each event, so one reporter with a fast clock would latch
// a boundary in the FUTURE and make the relist filter discard everything until
// real time caught up.
func TestWatermarkIsClampedToWallClock(t *testing.T) {
	now := time.Now()
	r := New(Config{Client: fake.NewSimpleClientset(), Exporter: &captureExporter{}})
	r.now = func() time.Time { return now }

	future := now.Add(2 * time.Hour)
	r.batch = []entry{{ts: future}}
	r.settle(Position{Watermark: future}, len(r.batch))

	if r.committed.Watermark.After(now) {
		t.Errorf("watermark = %v, later than wall clock %v: a fast reporter clock latched the boundary",
			r.committed.Watermark, now)
	}
	if r.committed.Watermark.IsZero() {
		t.Error("the clamp must not discard the watermark entirely")
	}
}

// A redelivers=false restart (cold — before the first commit) retains the batch
// AND its already-rendered payload while the new watch appends fresh entries.
// A subsequent successful flush exports only the frozen prefix, so it must
// commit the position over that prefix alone: committing past the appended-but-
// unexported tail loses those events silently (the watermark then filters them
// out of any relist forever).
func TestColdRestartGrowthDoesNotCommitPastUnexported(t *testing.T) {
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()

	// Cold reader (nothing committed). Ingest A (rv 10); the first flush fails
	// transiently, so the batch and its rendering are retained.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "R", "m", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err == nil {
		t.Fatal("first flush should fail transiently")
	}

	// The redelivers=false restart's new watch appends B (rv 11) past the frozen
	// prefix — the batch grows while the pending payload still covers only [A].
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("b", "R", "m", "Normal", "11", 1, now.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}

	// The second flush succeeds but ships only [A]; it must NOT commit past B.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion == "11" {
		t.Fatal("committed rv=11 but B was never exported — silent event loss")
	}
	if r.committed.ResourceVersion != "10" {
		t.Fatalf("committed=%q, want 10 (A's rv, the exported prefix)", r.committed.ResourceVersion)
	}
	if len(r.batch) != 1 || r.batch[0].rv != "11" {
		t.Fatalf("the unexported tail must be retained; batch=%+v", r.batch)
	}

	// The third flush ships B and commits it — nothing lost.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion != "11" {
		t.Fatalf("committed=%q, want 11 after shipping B", r.committed.ResourceVersion)
	}
	if got := exp.records(); len(got) != 2 {
		t.Fatalf("exported %d records, want 2 (A then B, each exactly once)", len(got))
	}
}

// The bookmark variant of the cold-restart-growth case: a bookmark's revision
// vouches for EVERYTHING the stream delivered before it, including entries
// retained past the rendered prefix (a redelivers=false restart's fresh
// appends), so applying it after a flush that covered only the prefix put the
// committed position ABOVE the unexported tail — a later stream restart's
// redelivers=true clear then dropped the tail, and the watch resumed from the
// bookmark never re-delivered it: silent, uncounted loss.
func TestBookmarkStaysPendingWhileATailIsRetained(t *testing.T) {
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()

	// Cold reader (nothing committed). Ingest A (rv 10); the first flush fails
	// transiently, so the batch and its rendering are retained.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "R", "m", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err == nil {
		t.Fatal("first flush should fail transiently")
	}

	// The redelivers=false restart's new watch appends B (rv 11) past the
	// frozen prefix, then a bookmark whose revision covers B arrives.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("b", "R", "m", "Normal", "11", 1, now.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	bm := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "12"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: bm}); err != nil {
		t.Fatal(err)
	}

	// The collector recovers; this flush ships only [A]. The bookmark must NOT
	// commit: its revision is above B, which is still unexported.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "10" {
		t.Fatalf("committed=%q, want 10 (A's rv) — a bookmark above the retained tail must not commit", got)
	}
	if r.pendingRV != "12" {
		t.Fatalf("pendingRV=%q, want the bookmark kept pending for the flush that covers the tail", r.pendingRV)
	}

	// The flush that empties the batch consumes the bookmark.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "12" {
		t.Fatalf("committed=%q, want 12 once the tail shipped", got)
	}
	if r.pendingRV != "" {
		t.Fatalf("pendingRV=%q, want cleared once applied", r.pendingRV)
	}
	if got := exp.records(); len(got) != 2 {
		t.Fatalf("exported %d records, want 2 (A then B, each exactly once)", len(got))
	}
}

// Before anything commits, every stream restart retains the batch (the
// redelivers=false contract: the new watch does not re-send it) while
// appending fresh entries, and BatchSize only triggers flush ATTEMPTS — which
// fail for as long as the collector is down. Unbounded, that is an OOM
// against the singleton's memory limit that loses the whole batch AND the
// whole outage window (StartMode=end after the restart) and takes the
// co-located pipelines down. The cap sheds the oldest entry the pending
// payload does not cover, counted into obs.EventsOverflowDropped.
func TestRetainedBatchIsBoundedDuringOutage(t *testing.T) {
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()
	before := obs.EventsOverflowDropped.Value()

	limit := r.retainCap()
	over := 2*shedChunk + 25
	total := limit + over
	for i := range total {
		// Flush attempts past BatchSize fail transiently; the batch is retained
		// for the retry, which is exactly the retention path under test.
		if err := r.handle(ctx, watch.Event{Type: watch.Added,
			Object: event(fmt.Sprintf("e%d", i), "R", "m", "Normal", strconv.Itoa(100+i), 1, now)}); err != nil {
			t.Fatalf("handle returned %v — a failed export must not surface as a stream failure", err)
		}
	}
	if len(r.batch) > limit {
		t.Fatalf("batch=%d, want at most the cap %d", len(r.batch), limit)
	}
	dropped := int(obs.EventsOverflowDropped.Value() - before)
	if dropped+len(r.batch) != total {
		t.Fatalf("dropped=%d + retained=%d != ingested=%d — the loss must be counted exactly", dropped, len(r.batch), total)
	}
	// Shedding a run costs at most one chunk more than the strict surplus.
	if dropped < over || dropped >= over+shedChunk {
		t.Fatalf("dropped=%d, want in [%d,%d)", dropped, over, over+shedChunk)
	}
	// The rendered prefix survives (its entries are in the retained payload,
	// not lost) and the newest entries survive (drop-oldest); the shed range
	// sits in between.
	if r.batch[0].rv != "100" {
		t.Fatalf("prefix rv=%q, want 100 — shedding inside the rendered prefix orphans the payload", r.batch[0].rv)
	}
	if got, want := r.batch[len(r.batch)-1].rv, strconv.Itoa(100+total-1); got != want {
		t.Fatalf("newest rv=%q, want %s retained", got, want)
	}

	// Recovery: everything retained ships exactly once and the position lands
	// on the newest entry — the shed range cost nothing extra.
	retained := len(r.batch)
	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	for len(r.batch) > 0 {
		if err := r.flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(exp.records()); got != retained {
		t.Fatalf("exported %d records, want the %d retained, each exactly once", got, retained)
	}
	if got, want := r.committed.ResourceVersion, strconv.Itoa(100+total-1); got != want {
		t.Fatalf("committed=%q, want %s", got, want)
	}
}

// One shed must drop a RUN. Dropping exactly one entry per admitted event made
// the shed O(batch): at the cap EVERY event sheds, and each shed memmoved the
// whole post-prefix tail (measured 47.5 µs against 2.8 µs below the cap,
// 1.18 MB moved per event). That was masked while a failed export tore the
// watch down and throttled arrivals to one per backoff; with the watch held
// open it is the binding cost.
func TestShedDropsARunSoTheMemmoveAmortises(t *testing.T) {
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()
	before := obs.EventsOverflowDropped.Value()

	limit := r.retainCap()
	// Fewer over-cap events than one chunk: a per-event shed drops exactly
	// this many, a chunked shed drops a whole chunk once.
	over := shedChunk / 2
	for i := 0; i < limit+over; i++ {
		if err := r.handle(ctx, watch.Event{Type: watch.Added,
			Object: event(fmt.Sprintf("e%d", i), "R", "m", "Normal", strconv.Itoa(100+i), 1, now)}); err != nil {
			t.Fatal(err)
		}
	}
	dropped := int(obs.EventsOverflowDropped.Value() - before)
	if dropped < shedChunk {
		t.Fatalf("dropped=%d after %d over-cap admissions, want a whole chunk (%d): one entry per event memmoves the tail per event",
			dropped, over, shedChunk)
	}
	if len(r.batch) > limit {
		t.Fatalf("batch=%d, want at most the cap %d", len(r.batch), limit)
	}
}

// The cap's floor exists so the count-triggered flush stays reachable however
// BatchSize is tuned — but -events-batch-size has no upper bound, so an
// unfloored max() let it repeal the memory bound outright (100000 => ~400 MB
// retained at the measured ~2 KB per entry, against a 256Mi limit).
func TestRetainCapIsBoundedHoweverBatchSizeIsTuned(t *testing.T) {
	for _, batchSize := range []int{1, 100, 512, 8192, 100000} {
		r, _, _ := newReader(t, Config{BatchSize: batchSize})
		got := r.retainCap()
		if got < maxRetained {
			t.Errorf("BatchSize=%d: cap=%d, want at least %d", batchSize, got, maxRetained)
		}
		if got > maxRetainedCeiling {
			t.Errorf("BatchSize=%d: cap=%d exceeds the ceiling %d — the cap is no longer a memory bound",
				batchSize, got, maxRetainedCeiling)
		}
		// The ceiling stops the cap following BatchSize, so above it the RAW
		// count trigger becomes unreachable: the batch sits at the cap shedding
		// the oldest entries and never fires. Survivable on the watch path (the
		// ticker flushes), fatal in the backlog walk, which services no ticker
		// and shed a whole backlog unexported. Both paths trigger on flushAt,
		// which is why it may never exceed what the batch can reach.
		if at := r.flushAt(); at > got {
			t.Errorf("BatchSize=%d: flush trigger %d is above the retain cap %d and can never fire",
				batchSize, at, got)
		}
	}
}

// A transient export failure is a FLUSH failure, not a STREAM failure. It used
// to propagate handle -> stream and tear down the API-server watch; past
// BatchSize the batch is retained, so the condition held forever and every
// subsequent event bought another failing export and another teardown. Only
// one event was handled per round, so seenRV fell behind the cluster's event
// rate, aged out of the watch window within minutes, and the Gone expired into
// a relist a cold reader cannot take — the whole gap discarded, counted only
// by a metric whose name asserts a relist that did not happen.
func TestExportFailureKeepsTheWatchOpen(t *testing.T) {
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	// FlushInterval an hour: the only export attempts are the count-triggered
	// ones, so the pacing is observable.
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 2, FlushInterval: time.Hour})
	ctx := context.Background()
	now := time.Now()

	const n = 10
	for i := range n {
		if err := r.handle(ctx, watch.Event{Type: watch.Added,
			Object: event(fmt.Sprintf("e%d", i), "R", "m", "Normal", strconv.Itoa(100+i), 1, now)}); err != nil {
			t.Fatalf("event %d: handle returned %v; stream() turns that into a watch teardown", i, err)
		}
	}
	// The watch is still the reader's position: seenRV tracks the stream even
	// though nothing has been acked.
	if want := strconv.Itoa(100 + n - 1); r.seenRV != want {
		t.Fatalf("seenRV=%q, want %s — the reader must keep tracking the live stream while the collector is down", r.seenRV, want)
	}
	if len(r.batch) != n {
		t.Fatalf("batch=%d, want all %d retained for the retry", len(r.batch), n)
	}
	if r.committed.ResourceVersion != "" {
		t.Fatalf("committed=%q, want nothing committed — no export succeeded", r.committed.ResourceVersion)
	}
	// And the retry is PACED: one attempt, not one per event past BatchSize.
	if got := exp.attempts(); got != 1 {
		t.Fatalf("export attempts=%d, want 1 per FlushInterval — a batch parked at BatchSize must not re-export per event", got)
	}

	// Recovery goes through the same door.
	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	for len(r.batch) > 0 {
		if err := r.flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := r.committed.ResourceVersion, strconv.Itoa(100+n-1); got != want {
		t.Fatalf("committed=%q, want %s once the collector recovered", got, want)
	}
	if got := len(exp.records()); got != n {
		t.Fatalf("exported %d records, want all %d, each exactly once", got, n)
	}
}

// logchain.Groups.Get fills a group's resource from the FIRST entry that lands
// in it, so a resource built per EVENT was discarded unread for every repeat —
// and repeats dominate here by construction, since Kubernetes aggregates
// recurrences into one object re-sent as Modified. Retained heap was flat in
// the number of distinct involved objects, which is the tell.
func TestResourceIsBuiltOncePerInvolvedObject(t *testing.T) {
	meta := &countingMeta{pod: &kubemeta.Pod{Name: "web-abc", Namespace: "default", UID: "pod-uid"}}
	r, _, _ := newReader(t, Config{Meta: meta, BatchSize: 1000})
	ctx := context.Background()
	now := time.Now()

	// 50 occurrences of the same event object (the "BackOff x47" shape).
	for i := range 50 {
		e := event("a", "BackOff", "back-off", "Warning", strconv.Itoa(100+i), int32(i+1), now)
		if err := r.handle(ctx, watch.Event{Type: watch.Modified, Object: e}); err != nil {
			t.Fatal(err)
		}
	}
	if meta.calls != 1 {
		t.Fatalf("resolved the involved pod %d times for 50 occurrences of one object, want 1", meta.calls)
	}
	// A different involved object is a different resource.
	e := event("b", "Pulled", "pulled", "Normal", "200", 1, now)
	e.InvolvedObject.Name = "web-def"
	e.InvolvedObject.UID = "pod-uid-2"
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: e}); err != nil {
		t.Fatal(err)
	}
	if meta.calls != 2 {
		t.Fatalf("meta lookups = %d, want 2 (one per distinct involved object)", meta.calls)
	}
	// The payload still groups per object, with the identity intact.
	ld := r.convert()
	if got := ld.ResourceLogs().Len(); got != 2 {
		t.Fatalf("resource groups = %d, want 2", got)
	}
	if got := ld.LogRecordCount(); got != 51 {
		t.Fatalf("records = %d, want 51", got)
	}

	// The memo is per BATCH: a settled batch must not keep resolving from it.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(r.resCache) != 0 {
		t.Fatalf("resCache holds %d entries after the batch settled", len(r.resCache))
	}
}

// The event's own attributes render in ONE order. They were a map[string]any
// retained per batch entry and RANGED into the record at convert, so one event
// came out in a different attribute order on every render (12 orders in 50),
// and identical events never rendered byte-identically. The set is unchanged:
// an unset string field is absent, the count always present, a series count
// wins over the legacy one.
func TestEventAttributesAreWrittenInOneFixedOrder(t *testing.T) {
	e := event("a", "BackOff", "back-off", "Warning", "10", 3, time.Now())
	e.Action = "Restarting"
	e.InvolvedObject.FieldPath = "spec.containers{app}"
	e.ReportingInstance = "node-1"
	e.Series = &corev1.EventSeries{Count: 47}
	want := []string{
		"k8s.event.uid", "k8s.event.name", "k8s.event.reason", "k8s.event.action", "k8s.event.type",
		"k8s.event.count", "k8s.event.involved_object.kind", "k8s.event.involved_object.name",
		"k8s.event.involved_object.uid", "k8s.event.involved_object.field_path",
		"k8s.event.reporting_component", "k8s.event.reporting_instance",
	}
	for i := range 20 {
		lr := plog.NewLogRecord()
		m := newEventMeta(e)
		m.put(lr.Attributes())
		var got []string
		lr.Attributes().Range(func(k string, _ pcommon.Value) bool {
			got = append(got, k)
			return true
		})
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("render %d attribute order =\n  %v\nwant\n  %v", i, got, want)
		}
		if v, _ := lr.Attributes().Get("k8s.event.count"); v.Int() != 47 {
			t.Fatalf("k8s.event.count = %d, want the series count 47", v.Int())
		}
	}

	// Unset fields are absent, never "".
	bare := event("b", "Pulled", "pulled", "Normal", "11", 0, time.Now())
	bare.Source.Component = ""
	lr := plog.NewLogRecord()
	m := newEventMeta(bare)
	m.put(lr.Attributes())
	for _, k := range []string{"k8s.event.action", "k8s.event.involved_object.field_path",
		"k8s.event.reporting_component", "k8s.event.reporting_instance"} {
		if _, ok := lr.Attributes().Get(k); ok {
			t.Errorf("%s present on an event that does not set it", k)
		}
	}
	if v, ok := lr.Attributes().Get("k8s.event.count"); !ok || v.Int() != 0 {
		t.Errorf("k8s.event.count = %v (present %v), want 0 and present", v.AsRaw(), ok)
	}
}

// recordingStore records whether the context Save ran on was already expired.
type recordingStore struct {
	saved   Position
	savedAt error
	calls   int
}

func (s *recordingStore) Load(context.Context) (Position, bool, error) { return Position{}, false, nil }

func (s *recordingStore) Save(ctx context.Context, pos Position) error {
	s.calls++
	s.savedAt = ctx.Err()
	s.saved = pos
	return ctx.Err()
}

// budgetBurner fails transiently while the reader is live (so nothing settles
// before the shutdown) and, on the DEADLINED shutdown context, consumes the
// whole budget before succeeding — the shape of an exporter whose retries fill
// it. live signals the first live attempt, which proves the event reached the
// batch without the test racing the reader's own fields.
type budgetBurner struct{ live chan struct{} }

func (b *budgetBurner) ExportLogs(ctx context.Context, _ plog.Logs) error {
	if _, deadlined := ctx.Deadline(); !deadlined {
		select {
		case b.live <- struct{}{}:
		default:
		}
		return context.DeadlineExceeded
	}
	<-ctx.Done()
	return nil
}

// The final flush and the final position write shared ONE deadline, so the
// exporter's retries could spend all of it and leave persist a Get+Update on
// an expired context that failed instantly — the successor then replayed up to
// PersistInterval of events at exactly the handover the ConfigMap position
// exists for.
func TestShutdownPersistGetsItsOwnDeadline(t *testing.T) {
	store := &recordingStore{}
	exp := &budgetBurner{live: make(chan struct{}, 1)}
	r, _, w := newReader(t, Config{
		Exporter:   exp,
		Positions:  store,
		StopBudget: 300 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()

	w.Add(event("a", "R", "m", "Normal", "42", 1, time.Now()))
	select {
	case <-exp.live: // the event is in the batch
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		t.Fatal("timed out waiting for the first export attempt")
	}
	cancel()
	<-done

	if store.calls == 0 {
		t.Fatal("the final position was never written")
	}
	if store.savedAt != nil {
		t.Fatalf("persist ran on an expired context (%v): the flush spent the whole shutdown budget", store.savedAt)
	}
	if store.saved.ResourceVersion != "42" {
		t.Fatalf("saved position = %q, want 42", store.saved.ResourceVersion)
	}
}
