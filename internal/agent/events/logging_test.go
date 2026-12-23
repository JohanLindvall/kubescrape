// SPDX-License-Identifier: MIT

package events

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// capturedLog logs at Debug, so both the Warn and Debug halves are visible.
func capturedLog() (*slog.Logger, func() string) {
	var buf bytes.Buffer
	h := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	return slog.New(h), buf.String
}

type failingMeta struct{ err error }

func (f failingMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	return nil, f.err
}

// An event whose pod cannot be resolved still exports, without the pod's identity, so
// nothing else reports it.
func TestUnresolvedInvolvedPodIsCountedAndLogged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		meta   MetadataSource
		reason string
	}{
		{"lookup", failingMeta{err: errors.New("metadata service unreachable")}, reasonLookup},
		// A recreated pod of the same name: the lookup succeeds, so no request
		// counter shows it.
		{"uid mismatch", fakeMeta{pod: &kubemeta.Pod{UID: "someone-else", Name: "web-abc"}}, reasonUIDMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, dump := capturedLog()
			before := obs.EventsUnresolved.WithLabelValues(tc.reason).Value()
			r, _, _ := newReader(t, Config{Meta: tc.meta, Logger: log, BatchSize: 100})
			ctx := context.Background()
			r.ingest(ctx, event("a", "OOMKilled", "boom", "Warning", "10", 1, time.Now()))

			if got := obs.EventsUnresolved.WithLabelValues(tc.reason).Value(); got <= before {
				t.Errorf("kubescrape_events_unresolved_total{reason=%q} did not move (%v -> %v)", tc.reason, before, got)
			}
			out := dump()
			if !strings.Contains(out, "reason="+tc.reason) || !strings.Contains(out, "pod=web-abc") {
				t.Errorf("no line naming the object and the reason:\n%s", out)
			}
			// The counter cannot say which pod, so there must be one warning.
			if !strings.Contains(out, "level=WARN") {
				t.Errorf("the condition was never warned about:\n%s", out)
			}
		})
	}
}

// hangingMeta accepts a lookup and never answers until the caller's context gives up,
// or `fallback` elapses so that an unbounded caller still finishes.
type hangingMeta struct {
	calls    int
	fallback time.Duration
}

func (m *hangingMeta) PodByName(ctx context.Context, _, _ string) (*kubemeta.Pod, error) {
	m.calls++
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(m.fallback):
		return nil, errors.New("hung metadata service finally answered")
	}
}

// The lookup runs on the reader's only goroutine, so a hanging metadata service must
// cost attribution, not the stream: one lookup that exceeds its bound pauses the rest.
func TestHangingMetadataServiceCostsAttributionNotTheStream(t *testing.T) {
	log, dump := capturedLog()
	meta := &hangingMeta{fallback: 300 * time.Millisecond}
	r, _, _ := newReader(t, Config{Meta: meta, Logger: log, BatchSize: 1000})
	r.lookupTimeout = 20 * time.Millisecond
	now := time.Now()
	r.now = func() time.Time { return now }

	before := obs.EventsUnresolved.WithLabelValues(reasonLookup).Value()
	const pods = 10
	for i := range pods {
		e := event(fmt.Sprintf("e%d", i), "BackOff", "m", "Warning", strconv.Itoa(10+i), 1, now)
		e.InvolvedObject.Name = fmt.Sprintf("web-%d", i)
		e.InvolvedObject.UID = types.UID(fmt.Sprintf("pod-uid-%d", i))
		r.ingest(context.Background(), e)
	}
	if meta.calls != 1 {
		t.Fatalf("issued %d lookups for %d distinct pods against a hung metadata service, want 1: "+
			"the first that runs out of its bound must pause the rest", meta.calls, pods)
	}
	if len(r.batch) != pods {
		t.Fatalf("batched %d of %d events; an unresolvable pod must still export", len(r.batch), pods)
	}
	if got := obs.EventsUnresolved.WithLabelValues(reasonLookup).Value() - before; got != pods {
		t.Errorf("kubescrape_events_unresolved_total{reason=lookup} delta = %v, want %d: every event the "+
			"pause skipped lost its pod identity and must be counted", got, pods)
	}
	for _, e := range r.batch {
		if v, ok := e.res.Attributes().Get("k8s.pod.name"); !ok || !strings.HasPrefix(v.Str(), "web-") {
			t.Fatalf("an unresolved event lost even the identity it carries: %v", e.res.Attributes().AsRaw())
		}
	}
	if out := dump(); !strings.Contains(out, "pausing pod lookups") {
		t.Errorf("the pause was not announced:\n%s", out)
	}

	// Past the pause, the next distinct pod is looked up again.
	now = now.Add(podLookupPause + time.Second)
	e := event("late", "BackOff", "m", "Warning", "99", 1, now)
	e.InvolvedObject.Name, e.InvolvedObject.UID = "web-late", "pod-uid-late"
	r.ingest(context.Background(), e)
	if meta.calls != 2 {
		t.Fatalf("lookups = %d after the pause expired, want 2", meta.calls)
	}
}

// A refused connection costs microseconds, and pausing on it would discard attribution
// once the service is back.
func TestFastFailingLookupDoesNotPauseLookups(t *testing.T) {
	meta := &countingFailMeta{}
	r, _, _ := newReader(t, Config{Meta: meta, BatchSize: 1000})
	for i := range 3 {
		e := event(fmt.Sprintf("e%d", i), "BackOff", "m", "Warning", strconv.Itoa(10+i), 1, time.Now())
		e.InvolvedObject.Name = fmt.Sprintf("web-%d", i)
		e.InvolvedObject.UID = types.UID(fmt.Sprintf("pod-uid-%d", i))
		r.ingest(context.Background(), e)
	}
	if meta.calls != 3 {
		t.Fatalf("lookups = %d for 3 distinct pods against a REFUSING service, want 3 (no pause)", meta.calls)
	}
}

type switchMeta struct {
	pod   *kubemeta.Pod
	down  bool
	calls int
}

func (m *switchMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	m.calls++
	if m.down {
		return nil, errors.New("connection refused")
	}
	return m.pod, nil
}

// The memo lives as long as the batch, and a collector outage settles nothing, so a
// failed resolution must be memoized only briefly. Otherwise events ingested long after
// the metadata service came back still export unresolved.
func TestFailedPodResolutionIsRetriedOnceTheMetadataServiceIsBack(t *testing.T) {
	meta := &switchMeta{pod: &kubemeta.Pod{Name: "web-abc", Namespace: "default", UID: "pod-uid"}, down: true}
	exp := &captureExporter{failN: 1, err: errors.New("collector down")}
	r, _, _ := newReader(t, Config{Meta: meta, Exporter: exp, BatchSize: 1000})
	now := time.Unix(1_700_000_000, 0)
	r.now = func() time.Time { return now }
	ctx := context.Background()
	handle := func(name, rv string) {
		t.Helper()
		if err := r.handle(ctx, watch.Event{Type: watch.Added, Object: event(name, "BackOff", "m", "Warning", rv, 1, now)}); err != nil {
			t.Fatal(err)
		}
	}

	handle("e1", "10") // metadata down: exported under the identity it carries
	if err := r.flush(ctx); err == nil {
		t.Fatal("precondition: the collector is down, the flush must fail")
	}
	handle("e2", "11") // still inside the window: answered from the memo
	if meta.calls != 1 {
		t.Fatalf("lookups = %d inside the retry window, want 1: a failure is still memoized briefly", meta.calls)
	}

	// The metadata service comes back while the collector is still down.
	meta.down = false
	now = now.Add(unresolvedRetryAfter)
	handle("e3", "12")
	handle("e4", "13")
	if meta.calls != 2 {
		t.Fatalf("lookups = %d once the window passed, want 2 (one retry, then memoized for the batch)", meta.calls)
	}

	// The retained payload ([e1]) ships first, then the tail.
	for len(r.batch) > 0 {
		if err := r.flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	resolved := map[string]bool{}
	for _, ld := range exp.sent {
		for i := 0; i < ld.ResourceLogs().Len(); i++ {
			rl := ld.ResourceLogs().At(i)
			_, hasUID := rl.Resource().Attributes().Get("k8s.pod.uid")
			lrs := rl.ScopeLogs().At(0).LogRecords()
			for j := 0; j < lrs.Len(); j++ {
				name, _ := lrs.At(j).Attributes().Get("k8s.event.name")
				resolved[name.Str()] = hasUID
			}
		}
	}
	want := map[string]bool{"e1": false, "e2": false, "e3": true, "e4": true}
	for name, w := range want {
		if got, ok := resolved[name]; !ok || got != w {
			t.Errorf("%s exported with the pod's resolved identity = %v (present %v), want %v — e2 shares a "+
				"render with e3/e4, so a shared group would also hand them e2's name-only resource", name, got, ok, w)
		}
	}
}

// ctxMeta resolves pod unless the caller's context is done, as the real client does for
// any lookup its cache cannot answer.
type ctxMeta struct{ pod *kubemeta.Pod }

func (m ctxMeta) PodByName(ctx context.Context, _, _ string) (*kubemeta.Pod, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.pod, nil
}

// A shutdown mid-page is not a metadata failure. Ingesting the rest of the page under a
// dead context would count, warn about and export unresolved events that the successor
// ships again resolved.
func TestShutdownMidReplayIsNotAMetadataFailure(t *testing.T) {
	log, dump := capturedLog()
	meta := ctxMeta{pod: &kubemeta.Pod{Name: "web-abc", Namespace: "default", UID: "pod-uid"}}
	r, _, _ := newReader(t, Config{Meta: meta, Logger: log, BatchSize: 1000})
	r.replaying, r.replaySecured = true, false
	before := obs.EventsUnresolved.WithLabelValues(reasonLookup).Value()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	kept, err := r.replayItem(ctx, event("a", "BackOff", "m", "Warning", "10", 1, time.Now()))
	if !errors.Is(err, context.Canceled) || kept {
		t.Fatalf("replayItem under a cancelled context = (%v, %v), want (false, context.Canceled): the walk must stop", kept, err)
	}
	if len(r.batch) != 0 || r.replayOwed != 0 {
		t.Fatalf("batch = %d, owed = %d: nothing may be ingested once the walk's context is done", len(r.batch), r.replayOwed)
	}

	// From the watch path, the last in-flight event exports, but the lookup is
	// neither reported nor memoized.
	r.ingest(ctx, event("b", "BackOff", "m", "Warning", "11", 1, time.Now()))
	if got := obs.EventsUnresolved.WithLabelValues(reasonLookup).Value() - before; got != 0 {
		t.Errorf("kubescrape_events_unresolved_total{reason=lookup} moved by %v for a lookup our own shutdown cancelled", got)
	}
	if len(r.resCache) != 0 {
		t.Errorf("a lookup cut short by shutdown was memoized: %d entries", len(r.resCache))
	}
	if out := dump(); strings.Contains(out, "did not resolve") || strings.Contains(out, "without the pod's resolved identity") {
		t.Errorf("a shutdown was reported as a metadata failure:\n%s", out)
	}
}

type countingFailMeta struct{ calls int }

func (m *countingFailMeta) PodByName(context.Context, string, string) (*kubemeta.Pod, error) {
	m.calls++
	return nil, errors.New("connection refused")
}

// A healthy cluster must not get a Debug line per event.
func TestResolvedInvolvedPodIsSilent(t *testing.T) {
	log, dump := capturedLog()
	r, _, _ := newReader(t, Config{
		Meta:   fakeMeta{pod: &kubemeta.Pod{UID: "pod-uid", Name: "web-abc", Namespace: "default"}},
		Logger: log, BatchSize: 100,
	})
	r.ingest(context.Background(), event("a", "Started", "ok", "Normal", "10", 1, time.Now()))
	if out := dump(); out != "" {
		t.Errorf("a resolved event logged something:\n%s", out)
	}
}

type failingStore struct{ fail bool }

func (s *failingStore) Load(context.Context) (Position, bool, error) { return Position{}, false, nil }

func (s *failingStore) Save(context.Context, Position) error {
	if s.fail {
		return errors.New("configmaps is forbidden")
	}
	return nil
}

// An unwritable position loses the resume point while exports continue. It warns on the
// transition, reports the recovery at Info, and logs each write at Debug.
func TestPositionWriteFailureWarnsOnceAndRecovers(t *testing.T) {
	log, dump := capturedLog()
	store := &failingStore{fail: true}
	r, _, _ := newReader(t, Config{Positions: store, Logger: log, PersistInterval: time.Nanosecond})
	r.committed.ResourceVersion = "42"
	ctx := context.Background()

	r.persist(ctx, true)
	r.persist(ctx, true) // the repeat must be throttled, not a second line
	out := dump()
	if n := strings.Count(out, "writing the event position failed"); n != 1 {
		t.Errorf("want exactly one transition warning, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "resourceVersion=42") {
		t.Errorf("the warning does not say where the position stood:\n%s", out)
	}

	store.fail = false
	r.persist(ctx, true)
	out = dump()
	if !strings.Contains(out, "writing the event position recovered") {
		t.Errorf("the recovery is silent, which reads the same as a still-broken write:\n%s", out)
	}
	if !strings.Contains(out, "event position written") {
		t.Errorf("a successful write leaves no Debug trace:\n%s", out)
	}
}

// An outage warns on its first failure, again after each flushWarnEvery, and on
// recovery. The next outage warns at once, even inside the throttle's interval.
func TestExportFailureWarnsOnTheTransitionAndThrottlesTheRest(t *testing.T) {
	log, dump := capturedLog()
	exp := &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded}
	r, _, _ := newReader(t, Config{Exporter: exp, Logger: log, BatchSize: 100})
	now := time.Now()
	r.now = func() time.Time { return now }
	ctx := context.Background()
	r.ingest(ctx, event("a", "R", "m", "Normal", "10", 1, now))

	const failed = "event export failed"
	fail := func() {
		t.Helper()
		if r.tryFlush(ctx) {
			t.Fatal("a flush landed against a failing collector")
		}
	}
	warnings := func(want int, when string) {
		t.Helper()
		if n := strings.Count(dump(), failed); n != want {
			t.Fatalf("%s: %d export-failure warnings, want %d:\n%s", when, n, want, dump())
		}
	}

	fail()
	fail()
	now = now.Add(flushWarnEvery / 2)
	fail()
	warnings(1, "three failures inside one interval")
	now = now.Add(flushWarnEvery / 2)
	fail()
	warnings(2, "a failure once the interval elapsed")

	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	if !r.tryFlush(ctx) {
		t.Fatal("the flush did not land once the collector recovered")
	}
	if !strings.Contains(dump(), "event export recovered") {
		t.Fatalf("the recovery is silent:\n%s", dump())
	}
	// The recovery sizes the outage: four failed attempts, the first a minute before
	// the one that landed.
	if out := dump(); !strings.Contains(out, "failures=4") || !strings.Contains(out, "outage=1m0s") {
		t.Fatalf("the recovery line does not say how long the collector refused or how often:\n%s", out)
	}

	exp.mu.Lock()
	exp.failN = 1 << 30
	exp.mu.Unlock()
	r.ingest(ctx, event("b", "R", "m", "Normal", "11", 1, now))
	now = now.Add(time.Second)
	fail()
	warnings(3, "the first failure of a new outage, a second after the last re-warn")
}

// The position write follows the same shape, at most every positionWarnEvery.
func TestPositionWriteFailureRewarnsOnlyOnceTheIntervalElapses(t *testing.T) {
	log, dump := capturedLog()
	store := &failingStore{fail: true}
	r, _, _ := newReader(t, Config{Positions: store, Logger: log})
	now := time.Now()
	r.now = func() time.Time { return now }
	r.committed.ResourceVersion = "42"
	ctx := context.Background()

	const failed = "writing the event position failed"
	warnings := func(want int, when string) {
		t.Helper()
		if n := strings.Count(dump(), failed); n != want {
			t.Fatalf("%s: %d position-write warnings, want %d:\n%s", when, n, want, dump())
		}
	}
	r.persist(ctx, true)
	now = now.Add(positionWarnEvery - time.Second)
	r.persist(ctx, true)
	warnings(1, "two failures inside one interval")
	now = now.Add(time.Second)
	r.persist(ctx, true)
	warnings(2, "a failure once the interval elapsed")

	store.fail = false
	r.persist(ctx, true)
	if out := dump(); !strings.Contains(out, "writing the event position recovered") ||
		!strings.Contains(out, "failures=3") || !strings.Contains(out, "outage=5m0s") {
		t.Fatalf("the recovery line does not size the outage (3 failed writes over 5m):\n%s", out)
	}
	store.fail = true
	now = now.Add(time.Second)
	r.persist(ctx, true)
	warnings(3, "the first failure after a recovery")
}

// The overflow warning re-arms on the flush that recovers, or a long-lived singleton
// would report only its first outage.
func TestOverflowWarningReArmsAfterRecovery(t *testing.T) {
	r, _, _ := newReader(t, Config{BatchSize: 1})
	r.overflowWarned = true
	failedAt := time.Now().Add(-time.Minute)
	r.flushFailedAt = failedAt
	r.exportOutage.Fail(failedAt, flushWarnEvery)
	r.tryFlush(context.Background()) // an empty batch flushes cleanly
	if r.overflowWarned {
		t.Error("the overflow warning stayed latched after the export recovered")
	}
}

// A watch that decodes into something other than an Event exports nothing while looking
// healthy. Throttled, because it would be one line per delivery.
func TestNonEventObjectIsWarnedAndThrottled(t *testing.T) {
	log, dump := capturedLog()
	r, _, _ := newReader(t, Config{Logger: log, BatchSize: 100})
	ctx := context.Background()
	odd := watch.Event{Type: watch.Added, Object: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "not-an-event"}}}
	for range 3 {
		if err := r.handle(ctx, odd); err != nil {
			t.Fatal(err)
		}
	}
	out := dump()
	if n := strings.Count(out, "is not a core/v1 Event"); n != 1 {
		t.Errorf("want exactly one (throttled) warning, got %d:\n%s", n, out)
	}
	if !strings.Contains(out, "type=*v1.Pod") {
		t.Errorf("the warning does not name what arrived:\n%s", out)
	}
}

func uidEvent(uid types.UID) *corev1.Event {
	e := event("a", "Started", "ok", "Normal", "10", 1, time.Now())
	e.InvolvedObject.UID = uid
	return e
}

// The UID cross-check guards against adopting the wrong pod; it does not require every
// event to carry a UID.
func TestInvolvedObjectWithoutUIDStillResolves(t *testing.T) {
	log, dump := capturedLog()
	r, _, _ := newReader(t, Config{
		Meta:   fakeMeta{pod: &kubemeta.Pod{UID: "pod-uid", Name: "web-abc", Namespace: "default"}},
		Logger: log, BatchSize: 100,
	})
	r.ingest(context.Background(), uidEvent(""))
	if out := dump(); strings.Contains(out, "did not resolve") {
		t.Errorf("a uid-less involved object was reported unresolved:\n%s", out)
	}
}
