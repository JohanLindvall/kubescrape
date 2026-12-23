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

// captureExporter records exported payloads; failN fails the first N sends. calls
// counts every attempt, failed ones included.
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

type fakeMeta struct{ pod *kubemeta.Pod }

func (f fakeMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	if f.pod == nil {
		return nil, context.Canceled
	}
	return f.pod, nil
}

// countingMeta counts lookups, which is also the number of resources built.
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

// The API server closes a watch opened without TimeoutSeconds every 30-60 minutes, so
// a routine close after a healthy run is not worth a Warn. A quick close, and every
// real error, is.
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

// Kubernetes aggregates repeats into one object with a growing count, so handling only
// Added would lose "BackOff x47".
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

// A bookmark carries only a position. Applied while a batch is pending it would put
// the committed position ahead of unexported records.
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

	// With nothing buffered a bookmark applies at once, which keeps an idle
	// cluster's position inside the API server's watch window.
	bookmark2 := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "120"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: bookmark2}); err != nil {
		t.Fatal(err)
	}
	if r.committed.ResourceVersion != "120" {
		t.Fatalf("idle bookmark not applied, got %q", r.committed.ResourceVersion)
	}
}

// A failed export must not advance the position, so a process death replays from what
// the collector last acknowledged.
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

// A relist delivers the whole TTL window again; the watermark drops what was already
// exported, biased toward re-emitting.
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

// The involved pod's identity becomes the resource, so events correlate with its logs
// and metrics; an unresolvable pod still correlates by name.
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
	// The singleton's own node must never leak onto records about other nodes.
	if _, ok := rl.Get("k8s.node.name"); ok {
		if v, _ := rl.Get("k8s.node.name"); v.Str() != "node1" {
			t.Errorf("k8s.node.name = %q, want the involved pod's node", v.Str())
		}
	}
}

// A UID mismatch means a recreated pod of the same name, which must not lend its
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

// A kubelet event about a static pod carries the UID the kubelet minted from the
// manifest; the mirror pod has another and names the first in an annotation.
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
	// Dropped records still advance the position.
	if r.committed.ResourceVersion != "11" {
		t.Fatalf("position = %q, want 11 (a dropped record still advances)", r.committed.ResourceVersion)
	}
}

// An expired resourceVersion clears the resume point so the next stream relists, while
// keeping the watermark that filters the replay.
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
	// A pending bookmark that survived into the replay would be applied by the first
	// flush that empties the batch, mid-walk, and secure a backlog only partly read.
	// expire is the only path into a relist that can be carrying one.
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

// "end" takes a resourceVersion without ingesting the backlog; "start" replays
// whatever the API server still holds.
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

	r = New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "77" || !start.redelivers || start.replay {
		t.Fatalf("a stored position must win and redeliver without a replay (%+v, err=%v)", start, err)
	}
}

// A 410 Gone must replay the watch window. Taking the cold-start policy there would
// drop every event between the expired version and now.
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
	// A watch that dies before anything commits must relist again, or the gap is
	// lost after all.
	if start, err = r.startResourceVersion(context.Background()); err != nil || !start.replay {
		t.Fatalf("an uncommitted relist must persist (%+v, err=%v)", start, err)
	}
	r.settle(Position{ResourceVersion: "1001", Watermark: time.Now()}, len(r.batch))
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "1001" || start.replay {
		t.Fatalf("after a commit the reader resumes from it (%+v, err=%v)", start, err)
	}
	if r.relist {
		t.Fatal("a commit must disarm the relist")
	}

	// With a zero watermark a replay is unfiltered, so -events-start=end must not
	// turn its first expiry into the full backlog.
	r = New(Config{Client: client, StartMode: StartEnd})
	r.committed.ResourceVersion = "77"
	r.expire("watch")
	if start, err = r.startResourceVersion(context.Background()); err != nil || start.rv != "999" || start.replay {
		t.Fatalf("a watermark-less expiry must honour the start mode (%+v, err=%v)", start, err)
	}
}

// A stream resumed from the committed position re-delivers everything buffered, so
// keeping the batch would export it once per restart and grow without bound. Only the
// cold skip-the-backlog start, whose revision is past the buffered entries, keeps it.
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

	// Cold skip-the-backlog restart: the buffered entries are not re-delivered and
	// must be retained.
	r = New(Config{Client: newStopped(), Exporter: &captureExporter{}, StartMode: StartEnd})
	r.batch = []entry{{rv: "80"}}
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if len(r.batch) != 1 {
		t.Fatalf("batch=%d, want the un-redelivered entry retained", len(r.batch))
	}
}

// Event timestamps come from whichever component reported the event, with
// unsynchronised clocks and different precisions. Filtering a live stream on them
// would drop events from every reporter whose clock trails the watermark.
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

// The filter's boundary is frozen for the whole walk. A page that flushes raises the
// exported high-water, and later pages carry older timestamps because a list arrives
// in key order; filtered against the live watermark they would be lost. The commit is
// held for the same reason, with the high-water accumulating aside.
//
// Driven through the real walk, so the mid-walk state is what replayBacklog produces.
func TestReplayFilterSurvivesACommit(t *testing.T) {
	base := time.Now()
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	var r *Reader
	// The reader's state when the second page is requested: page one's entry has
	// been exported and acked by then (BatchSize 1).
	var midReplaying bool
	var midFrom, midWatermark, midHeld time.Time
	var midPos string
	page := 0
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		page++
		if page == 1 {
			// The newest in the backlog: exporting it would advance a live
			// watermark.
			return true, backlogPage("9900500", "page-2",
				event("newest", "BackOff", "m", "Warning", "9900400", 1, base.Add(time.Second))), nil
		}
		midReplaying, midFrom = r.replaying, r.replayFrom
		midWatermark, midHeld, midPos = r.committed.Watermark, r.heldWatermark, r.committed.ResourceVersion
		// Older than the entry page 1 exported but newer than the frozen
		// boundary, so still owed.
		return true, backlogPage("9900500", "",
			event("owed", "Started", "m", "Normal", "9900100", 1, base.Add(-30*time.Second))), nil
	})
	client.stopWatches()
	exp := &captureExporter{}
	r = New(Config{Client: client, Exporter: exp, BatchSize: 1, FlushInterval: time.Hour})
	// Everything up to an hour ago was exported before the Gone.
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
	// snapshot revision is committed.
	if !r.committed.Watermark.Equal(midHeld) {
		t.Errorf("committed watermark = %v after the walk, want the held %v folded in", r.committed.Watermark, midHeld)
	}
	if r.committed.ResourceVersion != "9900500" {
		t.Errorf("committed = %q after the walk, want the list snapshot", r.committed.ResourceVersion)
	}
}

// The backlog arrives in store order, so a position committed mid-replay lies past
// entries the dead stream never delivered. The commits are held until the replay is
// secured, so the next attempt relists.
//
// The entries go in through replayItem, the walk's own step: handle() with the backlog
// flag set is a state the stream cannot produce.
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

	// Store order: [100, 900] flush and ack while 200 is still undelivered.
	for _, ev := range []string{"9900100", "9900900"} {
		if _, err := r.replayItem(ctx, event("e"+ev, "R", "m", "Normal", ev, 1, base.Add(time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}

	// The stream dies here; the next attempt must relist, not resume at 900.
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

// A relist delivers in store order, so the last entry is routinely older than one
// earlier in the batch.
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

// A bookmark observed before the last entries of a flush window is older than the
// batch. Applied unconditionally it would roll the position back, and the next restart
// would redeliver every event in between.
func TestBookmarkNeverWalksThePositionBackwards(t *testing.T) {
	exp := &captureExporter{}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 1000}) // never auto-flushes
	ctx := context.Background()
	now := time.Now()

	// A bookmark arrives mid-window, then events with higher revisions.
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

// The bookmark arm handle() takes when nothing is buffered must apply the same guards
// as settle: never backwards, and the pending copy is spent.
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

	// A newer one still applies immediately.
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

// A relist delivers in store order, so a later flush can carry entries older than an
// earlier one committed. settle must keep the maximum.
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

	// A non-numeric resourceVersion is not comparable, so it is refused: a wrong
	// guess forward would be a loss.
	r.settle(Position{ResourceVersion: "not-a-number", Watermark: mark}, len(r.batch))
	if got := r.committed.ResourceVersion; got != "9900400" {
		t.Errorf("committed %q from an uncomparable resourceVersion; want the known-good 9900400 kept", got)
	}
}

// The shutdown budget derives from the lease renew deadline. A longer one makes a slow
// final flush report that leader work did not stop, which startEvents treats as fatal
// for the whole process.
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
	// An explicit budget is honoured, for a caller with a longer lease.
	r, _, _ = newReader(t, Config{StopBudget: 3 * time.Second})
	if got := r.shutdownBudget(); got != 3*time.Second {
		t.Errorf("explicit budget = %v, want 3s", got)
	}
	// A negative one must fall back, or the final flush starts with an expired
	// context.
	r, _, _ = newReader(t, Config{StopBudget: -time.Second})
	if got := r.shutdownBudget(); got <= 0 {
		t.Errorf("budget = %v for a negative StopBudget; the final flush would run on an already-expired context and the last events would be lost", got)
	}
}

// Whether a stream replays is derived per stream, from where it can start. It arms the
// watermark filter and the position hold: stuck on, it drops live events from lagging
// clocks; cleared early, it re-exports the backlog.
//
// The observable is the position: a replay commits its list's snapshot revision once
// the backlog is exported, while a positioned or cold-skip stream commits nothing of
// its own.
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
		// setup runs before the stream; wantPos is the committed position it must
		// leave behind ("" = nothing committed).
		setup   func(*Reader)
		mode    string
		replays bool
		wantPos string
	}{
		// Skip the backlog: positioned at the List revision, nothing consumed.
		{"cold-end", func(*Reader) {}, StartEnd, false, ""},
		// The whole TTL backlog is re-read.
		{"cold-start", func(*Reader) {}, StartBeginning, true, "500"},
		// The API server delivers only what follows a committed position.
		{"committed-resume", func(r *Reader) { r.committed.ResourceVersion = "77" }, StartEnd, false, "77"},
		// A relist re-reads the backlog, filtered by the watermark.
		{"relist-after-gone", func(r *Reader) {
			r.committed.ResourceVersion = "77"
			r.committed.Watermark = time.Now().Add(-time.Minute)
			r.expire("watch")
		}, StartEnd, true, "500"},
		// With nothing ever exported there is no watermark to filter by, so the
		// start mode applies.
		{"expiry-without-watermark", func(r *Reader) {
			r.committed.ResourceVersion = "77"
			r.expire("watch")
		}, StartEnd, false, ""},
		// The previous stream's flag must be re-derived, not inherited.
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
			// The filter must never outlive the backlog.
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
			// The boundary is the watermark minus replaySlack: the watermark is a
			// maximum over unsynchronised clocks at two precisions, so a strict one
			// would drop never-exported events. A zero watermark stays zero (the
			// filter is off).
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

// A relist delivers in store order, so a batch committed mid-replay can be newer than
// events still to come. Filtering against the live watermark would drop those as
// already exported.
func TestReplayFilterIsFrozenAtStreamStart(t *testing.T) {
	r, _, _ := newReader(t, Config{})
	base := time.Now()
	r.committed.Watermark = base.Add(-time.Hour) // everything since is unexported
	r.replaying = true
	r.replayFrom = r.committed.Watermark

	// A batch commits mid-replay, carrying the newest event of the backlog.
	r.committed.Watermark = base

	// Older than that commit but newer than where the replay started: still owed.
	owed := event("owed", "R", "m", "Normal", "7", 1, base.Add(-30*time.Minute))
	if !r.wanted(owed) {
		t.Fatal("an unexported event was dropped because a mid-replay commit advanced the live watermark past it")
	}

	if r.wanted(event("done", "R", "m", "Normal", "8", 1, base.Add(-2*time.Hour))) {
		t.Fatal("an event exported before this replay began was re-emitted")
	}
}

// Severity casing is a cross-producer contract: enrich overwrites it with lowercase
// names whenever the message parses, so uppercase here would give one stream two
// spellings.
func TestSeverityTextIsLowercase(t *testing.T) {
	for _, typ := range []string{"Warning", "Normal", "", "Something"} {
		_, text := severityOf(typ)
		if text == "" || text != strings.ToLower(text) {
			t.Errorf("severityOf(%q) text = %q, want a lowercase level name", typ, text)
		}
	}
}

// A permanently rejected batch is deliberate loss. The batch counter says whether it
// happened; only the record count says how big it was.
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

// While the collector is down nothing commits, so a watch that restarts then has no
// committed position. A fresh List would start at the current revision and silently skip
// the gap, so a stream that has already run resumes from the highest revision it saw.
func TestColdRestartResumesFromTheHighestSeenRevision(t *testing.T) {
	var lists int
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists++
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "500"}}, nil
	})
	r := New(Config{Client: client, Exporter: &captureExporter{}, StartMode: StartEnd})

	// First stream: no committed position and nothing seen, so it Lists.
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

	// Events are observed, but nothing is acked.
	r.noteSeen("501")
	r.noteSeen("507")
	r.noteSeen("503") // out of order: the highest must win
	if r.committed.ResourceVersion != "" {
		t.Fatal("setup: nothing should be committed")
	}

	// The restart must resume at 507, not re-List.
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

	// A revision that is Gone cannot be resumed from, so seenRV goes too.
	r.expire("watch")
	if r.seenRV != "" {
		t.Error("expire() must clear seenRV; a Gone revision cannot be resumed from")
	}
}

// The watermark is a maximum over reporters' timestamps, so one fast clock would put it
// in the future and make the relist filter discard everything until real time caught
// up.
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

// A cold restart keeps the batch and its rendered payload while the new watch appends
// entries. The next flush exports only the rendered prefix, so it must commit over that
// prefix alone, or the tail is silently lost.
func TestColdRestartGrowthDoesNotCommitPastUnexported(t *testing.T) {
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()

	// Ingest A (rv 10); the first flush fails, so the batch and its rendering are
	// retained.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "R", "m", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err == nil {
		t.Fatal("first flush should fail transiently")
	}

	// The new watch appends B (rv 11) past the frozen prefix.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("b", "R", "m", "Normal", "11", 1, now.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}

	// The second flush ships only [A]; it must not commit past B.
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

// A bookmark's revision vouches for everything delivered before it, including entries
// past the rendered prefix. Applied after a flush of only the prefix it would commit
// past the unexported tail.
func TestBookmarkStaysPendingWhileATailIsRetained(t *testing.T) {
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()

	// Ingest A (rv 10); the first flush fails, so the batch and its rendering are
	// retained.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("a", "R", "m", "Normal", "10", 1, now)}); err != nil {
		t.Fatal(err)
	}
	if err := r.flush(ctx); err == nil {
		t.Fatal("first flush should fail transiently")
	}

	// The new watch appends B (rv 11) past the frozen prefix, then a bookmark
	// whose revision covers B.
	if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event("b", "R", "m", "Normal", "11", 1, now.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	bm := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "12"}}
	if err := r.handle(ctx, watch.Event{Type: watch.Bookmark, Object: bm}); err != nil {
		t.Fatal(err)
	}

	// This flush ships only [A], so the bookmark must not commit.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r.committed.ResourceVersion; got != "10" {
		t.Fatalf("committed=%q, want 10 (A's rv) — a bookmark above the retained tail must not commit", got)
	}
	if r.pendingRV != "12" {
		t.Fatalf("pendingRV=%q, want the bookmark kept pending for the flush that covers the tail", r.pendingRV)
	}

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

// Before anything commits, every restart retains the batch while the watch appends to
// it, and a down collector never empties it. The cap keeps that from becoming an OOM,
// shedding the oldest entry the pending payload does not cover and counting it.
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
		// Flush attempts past BatchSize fail and the batch is retained.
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
	if dropped < over || dropped >= over+shedChunk {
		t.Fatalf("dropped=%d, want in [%d,%d)", dropped, over, over+shedChunk)
	}
	// The rendered prefix survives, since its entries are in the retained payload,
	// and so do the newest; the shed range sits in between.
	if r.batch[0].rv != "100" {
		t.Fatalf("prefix rv=%q, want 100 — shedding inside the rendered prefix orphans the payload", r.batch[0].rv)
	}
	if got, want := r.batch[len(r.batch)-1].rv, strconv.Itoa(100+total-1); got != want {
		t.Fatalf("newest rv=%q, want %s retained", got, want)
	}

	// Everything retained ships once and the position lands on the newest entry.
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

// Each shed memmoves the whole tail, and at the cap every event sheds, so one shed must
// drop a run of entries to amortise it.
func TestShedDropsARunSoTheMemmoveAmortises(t *testing.T) {
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, BatchSize: 100})
	ctx := context.Background()
	now := time.Now()
	before := obs.EventsOverflowDropped.Value()

	limit := r.retainCap()
	// Fewer over-cap events than one chunk: a per-event shed drops exactly this
	// many, a chunked shed drops a whole chunk once.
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

// -events-batch-size has no upper bound, so the cap must not follow it past its
// ceiling, or the memory bound is gone.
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
		// Above the ceiling the raw count trigger would never fire: the batch would
		// sit at the cap, shedding. In the backlog walk, which services no ticker,
		// that sheds everything unexported.
		if at := r.flushAt(); at > got {
			t.Errorf("BatchSize=%d: flush trigger %d is above the retain cap %d and can never fire",
				batchSize, at, got)
		}
	}
}

// A failed export must not tear down the watch. Each round would then handle one event,
// so seenRV would fall behind, age out of the watch window and discard the gap.
func TestExportFailureKeepsTheWatchOpen(t *testing.T) {
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	// With an hour's FlushInterval the only export attempts are count-triggered.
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
	// seenRV tracks the stream even though nothing has been acked.
	if want := strconv.Itoa(100 + n - 1); r.seenRV != want {
		t.Fatalf("seenRV=%q, want %s — the reader must keep tracking the live stream while the collector is down", r.seenRV, want)
	}
	if len(r.batch) != n {
		t.Fatalf("batch=%d, want all %d retained for the retry", len(r.batch), n)
	}
	if r.committed.ResourceVersion != "" {
		t.Fatalf("committed=%q, want nothing committed — no export succeeded", r.committed.ResourceVersion)
	}
	// The retry is paced: one attempt, not one per event past BatchSize.
	if got := exp.attempts(); got != 1 {
		t.Fatalf("export attempts=%d, want 1 per FlushInterval — a batch parked at BatchSize must not re-export per event", got)
	}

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

// Repeats dominate, since Kubernetes re-sends an aggregated object as Modified, so the
// resource must be built once per involved object and not per event.
func TestResourceIsBuiltOncePerInvolvedObject(t *testing.T) {
	meta := &countingMeta{pod: &kubemeta.Pod{Name: "web-abc", Namespace: "default", UID: "pod-uid"}}
	r, _, _ := newReader(t, Config{Meta: meta, BatchSize: 1000})
	ctx := context.Background()
	now := time.Now()

	for i := range 50 {
		e := event("a", "BackOff", "back-off", "Warning", strconv.Itoa(100+i), int32(i+1), now)
		if err := r.handle(ctx, watch.Event{Type: watch.Modified, Object: e}); err != nil {
			t.Fatal(err)
		}
	}
	if meta.calls != 1 {
		t.Fatalf("resolved the involved pod %d times for 50 occurrences of one object, want 1", meta.calls)
	}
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

	// The memo is per batch: a settled batch must not keep resolving from it.
	if err := r.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(r.resCache) != 0 {
		t.Fatalf("resCache holds %d entries after the batch settled", len(r.resCache))
	}
}

// Identical events must render identically, so the attribute order is fixed. An unset
// string field is absent, the count is always present, and a series count wins over the
// legacy one.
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

// budgetBurner fails while the reader is live, so nothing settles before the shutdown,
// and on the deadlined shutdown context consumes the whole budget before succeeding.
// live signals that the event reached the batch.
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

// The position write needs its own deadline: the exporter's retries can spend the final
// flush's, and the successor would then replay up to PersistInterval of events.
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
