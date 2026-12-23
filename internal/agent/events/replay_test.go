// SPDX-License-Identifier: MIT

package events

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// backlogClient answers List with the given pages and every Watch with a pre-stopped
// watcher that never sends a bookmark, as kube-apiserver behaves for core/v1 events. It
// records the ListOptions and each watch's resourceVersion.
type backlogClient struct {
	*fake.Clientset
	lists   []metav1.ListOptions
	watches []string
	// onWatch runs when a watch is established.
	onWatch func()
}

func newBacklogClient(t *testing.T, pages ...*corev1.EventList) *backlogClient {
	t.Helper()
	c := &backlogClient{Clientset: fake.NewSimpleClientset()}
	page := 0
	c.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		c.lists = append(c.lists, a.(k8stesting.ListActionImpl).ListOptions)
		if page >= len(pages) {
			t.Errorf("unexpected List #%d: the backlog had only %d pages", page+1, len(pages))
			return true, &corev1.EventList{}, nil
		}
		out := pages[page]
		page++
		return true, out, nil
	})
	c.stopWatches()
	return c
}

// stopWatches answers every Watch with a pre-stopped watcher, so a test whose list step
// unexpectedly succeeds fails instead of blocking.
func (c *backlogClient) stopWatches() {
	c.PrependWatchReactor("events", func(a k8stesting.Action) (bool, watch.Interface, error) {
		c.watches = append(c.watches, a.(k8stesting.WatchActionImpl).WatchRestrictions.ResourceVersion)
		if c.onWatch != nil {
			c.onWatch()
		}
		w := watch.NewFake()
		w.Stop() // the stream sees a closed channel and returns at once
		return true, w, nil
	})
}

// cancellingExporter cancels the reader's context after `after` export attempts. That is
// the only thing that ends a backlog walk holding for a down collector (exportUntil).
type cancellingExporter struct {
	*captureExporter
	after  int
	cancel context.CancelFunc
}

func (c *cancellingExporter) ExportLogs(ctx context.Context, ld plog.Logs) error {
	err := c.captureExporter.ExportLogs(ctx, ld)
	if c.attempts() >= c.after {
		c.cancel()
	}
	return err
}

// backlogPage builds one list page: rv is the snapshot revision, the same on every page
// of a continued list, and cont the next page's token.
func backlogPage(rv, cont string, items ...*corev1.Event) *corev1.EventList {
	out := &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: cont}}
	for _, e := range items {
		out.Items = append(out.Items, *e)
	}
	return out
}

// No bookmark ever arrives for core/v1 events, so nothing may wait for one: the position
// must advance to the list's snapshot revision once the backlog has been exported.
// Otherwise every restart replays the whole event TTL.
func TestReplayCommitsWithoutABookmark(t *testing.T) {
	now := time.Now()
	// Store order, not revision order, which is what makes a mid-replay commit
	// unsafe.
	client := newBacklogClient(t, backlogPage("9900500", "",
		event("b", "BackOff", "m", "Warning", "9900300", 1, now.Add(-2*time.Minute)),
		event("a", "Started", "m", "Normal", "9900100", 1, now.Add(-time.Minute)),
	))
	exp := &captureExporter{}
	// BatchSize 1: every entry exports as it is read, so the walk ends with nothing
	// owed.
	r := New(Config{Client: client, Exporter: exp, BatchSize: 1, FlushInterval: time.Hour})
	r.committed.Watermark = now.Add(-time.Hour) // something was exported before the Gone
	r.expire(stageWatch)
	if !r.relist {
		t.Fatal("precondition: the expiry must arm a relist")
	}

	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if got := len(exp.records()); got != 2 {
		t.Fatalf("exported %d backlog records, want 2", got)
	}
	if got := r.committed.ResourceVersion; got != "9900500" {
		t.Fatalf("committed = %q after a fully exported backlog, want the list snapshot 9900500 — "+
			"the position stopped advancing after the first relist and every restart replays the whole event TTL", got)
	}
	if !r.replaySecured || r.relist {
		t.Fatalf("secured=%v relist=%v after a fully exported backlog, want secured with the relist disarmed",
			r.replaySecured, r.relist)
	}
	// The watch is positioned at the snapshot, and the next stream resumes from the
	// committed position with no second backlog read.
	if len(client.watches) != 1 || client.watches[0] != "9900500" {
		t.Fatalf("watch resourceVersions = %q, want one watch positioned at the list snapshot", client.watches)
	}
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if len(client.lists) != 1 {
		t.Fatalf("the second stream re-read the backlog (%d lists total): the resume position never took effect", len(client.lists))
	}
	if len(client.watches) != 2 || client.watches[1] != "9900500" {
		t.Fatalf("watch resourceVersions = %q, want the second stream positioned at the committed position", client.watches)
	}
}

// A position committed while backlog entries are unexported points past them, and a
// restart would never re-deliver them. Only exporting every listed entry releases the
// hold. The walk waits for the collector, so the test ends it through its context, as a
// lost lease would.
func TestReplayHoldsThePositionUntilTheBacklogIsExported(t *testing.T) {
	now := time.Now()
	client := newBacklogClient(t, backlogPage("9900500", "",
		event("b", "BackOff", "m", "Warning", "9900300", 1, now),
		event("a", "Started", "m", "Normal", "9900100", 1, now),
	))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exp := &cancellingExporter{
		captureExporter: &captureExporter{failN: 1 << 30, err: context.DeadlineExceeded},
		after:           3, cancel: cancel,
	}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 1, FlushInterval: time.Hour, RestartBackoff: time.Millisecond})
	r.relist = true

	if err := r.stream(ctx); err == nil {
		t.Fatal("a walk cut short by its context must fail the stream")
	}
	if len(client.watches) != 0 {
		t.Fatalf("a watch was opened (%q) with the backlog unexported", client.watches)
	}
	if got := r.committed.ResourceVersion; got != "" {
		t.Fatalf("committed = %q with the backlog unexported: a restart from it skips the backlog outright", got)
	}
	if r.replaySecured || !r.relist {
		t.Fatalf("secured=%v relist=%v with the backlog unexported, want held and re-armed", r.replaySecured, r.relist)
	}
	if r.replayOwed != 2 {
		t.Fatalf("replayOwed = %d, want the 2 unexported backlog entries", r.replayOwed)
	}

	// The flush that drains the last owed entry releases the hold and commits the
	// snapshot.
	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	exp.cancel = func() {}
	for len(r.batch) > 0 {
		if err := r.flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := r.committed.ResourceVersion; got != "9900500" {
		t.Fatalf("committed = %q once the backlog shipped, want the list snapshot 9900500", got)
	}
	if !r.replaySecured || r.relist {
		t.Fatalf("secured=%v relist=%v once the backlog shipped, want secured", r.replaySecured, r.relist)
	}
}

// The backlog is paged, because one unbounded List of a whole event TTL could OOM the
// singleton. The hold spans the whole walk: later pages carry lower revisions, so a
// position taken from the first page's maximum would strand them.
func TestReplayPagesTheBacklogAndHoldsAcrossPages(t *testing.T) {
	now := time.Now()
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	var r *Reader
	// The position when the second page is requested; page one's entry has been
	// acked by then (BatchSize 1).
	var betweenPages string
	page := 0
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		page++
		if page == 1 {
			return true, backlogPage("9900500", "page-2",
				event("b", "BackOff", "m", "Warning", "9900400", 1, now)), nil
		}
		betweenPages = r.committed.ResourceVersion
		return true, backlogPage("9900500", "",
			event("a", "Started", "m", "Normal", "9900100", 1, now)), nil
	})
	client.stopWatches()
	exp := &captureExporter{}
	r = New(Config{Client: client, Exporter: exp, BatchSize: 1, FlushInterval: time.Hour})
	r.relist = true

	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if len(client.lists) != 2 {
		t.Fatalf("issued %d Lists, want 2 (the continue token must be followed)", len(client.lists))
	}
	if got := client.lists[0].Limit; got != replayPageSize {
		t.Errorf("first page Limit = %d, want %d: an unpaged backlog List is an OOM before anything exports", got, replayPageSize)
	}
	if got := client.lists[0].Continue; got != "" {
		t.Errorf("first page Continue = %q, want empty", got)
	}
	if got := client.lists[1].Continue; got != "page-2" {
		t.Errorf("second page Continue = %q, want the token the first page returned", got)
	}
	if got := len(exp.records()); got != 2 {
		t.Fatalf("exported %d records, want both pages' entries", got)
	}
	if betweenPages != "" {
		t.Fatalf("committed %q after the first page's ack; the lower-revision entries of page 2 were still "+
			"undelivered and a restart from that position loses them", betweenPages)
	}
	if got := r.committed.ResourceVersion; got != "9900500" {
		t.Fatalf("committed = %q after the whole walk, want the snapshot 9900500", got)
	}
}

// A continue token's snapshot can expire. A second snapshot cannot complete the pages
// already read, so the replay is abandoned and re-armed.
//
// The assertions are what only expire() does, since the rest of the state holds without
// it: it counts the fall-back under its stage and clears the resume point.
func TestReplayContinuationExpiryRearmsTheRelist(t *testing.T) {
	now := time.Now()
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	page := 0
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		page++
		if page == 1 {
			return true, backlogPage("9900500", "page-2",
				event("b", "BackOff", "m", "Warning", "9900400", 1, now)), nil
		}
		return true, nil, apierrors.NewResourceExpired("continue token expired")
	})
	client.stopWatches()
	exp := &captureExporter{}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 1000, FlushInterval: time.Hour})
	r.committed.Watermark = now.Add(-time.Hour)
	r.relist = true
	// A revision seen before the relist. It is dead once the walk's snapshot
	// expires: resuming from it would fail Gone or skip the gap.
	r.seenRV = "9900450"
	relistsBefore := obs.EventRelists.WithLabelValues(stageReplay).Value()

	err := r.stream(context.Background())
	if err == nil {
		t.Fatal("an expired continuation must fail the stream")
	}
	if got := obs.EventRelists.WithLabelValues(stageReplay).Value(); got != relistsBefore+1 {
		t.Errorf("EventRelists{stage=%q} delta = %v, want 1: the expiry of a continue token mid-walk is a "+
			"relist fall-back and is the only thing that writes that label", stageReplay, got-relistsBefore)
	}
	if r.seenRV != "" {
		t.Errorf("seenRV = %q after the snapshot expired; the next stream resumes a watch from a revision "+
			"the API server has already dropped", r.seenRV)
	}
	if r.committed.ResourceVersion != "" {
		t.Fatalf("committed = %q from a half-read backlog", r.committed.ResourceVersion)
	}
	if !r.relist || r.replaySecured {
		t.Fatalf("relist=%v secured=%v after an expired continuation, want the replay re-armed",
			r.relist, r.replaySecured)
	}
	start, serr := r.startResourceVersion(context.Background())
	if serr != nil || !start.replay {
		t.Fatalf("next start = (%+v, %v), want another replay", start, serr)
	}
}

// Entries shed at the cap can never be exported, so they must stop being owed, or the
// position is held forever.
func TestShedBacklogEntriesStopBeingOwed(t *testing.T) {
	r, _, _ := newReader(t, Config{BatchSize: 1000})
	const n = shedChunk + 40
	for i := range n {
		r.batch = append(r.batch, entry{rv: strconv.Itoa(100 + i)})
	}
	r.replaying, r.replaySecured = false, false
	r.replayOwed = n
	r.replayRV = "9900500"

	r.shedOldest() // drops [0, shedChunk) — the whole prefix is unrendered
	if want := n - shedChunk; r.replayOwed != want {
		t.Fatalf("replayOwed = %d after shedding %d entries, want %d", r.replayOwed, shedChunk, want)
	}
	if r.replaySecured {
		t.Fatal("shedding is not exporting: the remaining owed entries still hold the position")
	}

	// Draining the remainder secures the replay.
	r.settle(Position{ResourceVersion: "9900400", Watermark: time.Now()}, len(r.batch))
	if !r.replaySecured || r.committed.ResourceVersion != "9900500" {
		t.Fatalf("secured=%v committed=%q, want the snapshot committed once nothing is owed",
			r.replaySecured, r.committed.ResourceVersion)
	}
}

// A bookmark still secures a replay early, though nothing may depend on one.
//
// The state is forced: an unsecured replay has owed entries in the batch, and a bookmark
// arriving then stays pending. This pins the branch, not a scenario.
func TestBookmarkStillSecuresAReplay(t *testing.T) {
	r, _, _ := newReader(t, Config{Exporter: &captureExporter{}})
	r.replaySecured = false
	r.replayRV = "9900500"
	r.heldWatermark = time.Now().Add(-time.Minute)

	bm := &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "9900600"}}
	if err := r.handle(context.Background(), watch.Event{Type: watch.Bookmark, Object: bm}); err != nil {
		t.Fatal(err)
	}
	if !r.replaySecured {
		t.Fatal("a bookmark must still secure the replay")
	}
	if got := r.committed.ResourceVersion; got != "9900600" {
		t.Fatalf("committed = %q, want the bookmark's revision", got)
	}
	if r.committed.Watermark.IsZero() {
		t.Fatal("the held watermark must fold in when the replay secures")
	}
}

// The walk blocks the reader goroutine, so no ticker runs and the count trigger is the
// only export. With a BatchSize above the retention cap a raw count would never trigger,
// and the whole backlog would be shed unexported.
func TestBacklogIsNotShedWhenBatchSizeExceedsTheRetainCap(t *testing.T) {
	now := time.Now()
	const batchSize = 20000
	// One entry past the cap is enough to shed; a further chunk also catches a
	// trigger that sheds once and then recovers.
	sizing := New(Config{BatchSize: batchSize})
	if batchSize <= sizing.retainCap() {
		t.Fatalf("precondition: BatchSize %d must exceed the retain cap %d for the trigger to be unreachable",
			batchSize, sizing.retainCap())
	}
	total := sizing.retainCap() + shedChunk + 50
	// The snapshot revision is above every item's, as a real list's is.
	client := pagedBacklogClient(t, "9999999", total, func(i int) *corev1.Event {
		return event("e"+strconv.Itoa(i), "R", "m", "Normal", strconv.Itoa(9900000+i), 1, now)
	})
	exp := &captureExporter{}
	r := New(Config{Client: client, Exporter: exp, BatchSize: batchSize, FlushInterval: time.Hour})
	r.relist = true

	shedBefore := obs.EventsOverflowDropped.Value()
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if shed := obs.EventsOverflowDropped.Value() - shedBefore; shed != 0 {
		t.Errorf("the walk shed %v of %d backlog entries: the count trigger is unreachable at BatchSize=%d "+
			"(cap %d) and the walk services no ticker, so the backlog is dropped before the watch opens",
			shed, total, r.cfg.BatchSize, r.retainCap())
	}
	if got := len(exp.records()); got != total {
		t.Errorf("exported %d of %d backlog records", got, total)
	}
	if !r.replaySecured || r.committed.ResourceVersion != "9999999" {
		t.Errorf("secured=%v committed=%q after a fully exported backlog, want the snapshot committed",
			r.replaySecured, r.committed.ResourceVersion)
	}
}

// After a failed export no flush is due for a FlushInterval, while the walk pages at
// API-server speed. It must wait at the cap rather than shed entries that nothing would
// ever re-list.
func TestOneFailedExportDuringTheWalkShedsNothing(t *testing.T) {
	now := time.Now()
	const total = 30000
	client := pagedBacklogClient(t, "9999999", total, func(i int) *corev1.Event {
		return event("e"+strconv.Itoa(i), "R", "m", "Normal", strconv.Itoa(9900000+i), 1, now)
	})
	// The count trigger's own failure and two in-place retries at the cap, so the
	// backoff between them is exercised too.
	exp := &captureExporter{failN: 3, err: context.DeadlineExceeded}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 512, FlushInterval: 2 * time.Second,
		RestartBackoff: time.Millisecond})
	r.relist = true

	// The replay must be complete and secured before the watch opens.
	var exportedAtWatch int
	var committedAtWatch string
	client.onWatch = func() { exportedAtWatch, committedAtWatch = len(exp.records()), r.committed.ResourceVersion }

	shedBefore := obs.EventsOverflowDropped.Value()
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if shed := obs.EventsOverflowDropped.Value() - shedBefore; shed != 0 {
		t.Errorf("one transient export failure shed %v of %d backlog entries during the walk; they were still "+
			"in the API server and nothing re-lists them once the replay secures", shed, total)
	}
	if exportedAtWatch != total || committedAtWatch != "9999999" {
		t.Errorf("at the watch: exported %d of %d, committed %q; want the whole backlog shipped and the "+
			"snapshot 9999999 committed before the watch opens", exportedAtWatch, total, committedAtWatch)
	}
	if exp.attempts() < 4 {
		t.Errorf("export attempts = %d, want the three failures retried in place", exp.attempts())
	}
}

// A recently failed export also leaves the tail's flush undue. The tail must be held
// until it lands: handed to the watch loop with the collector down, it would be shed
// once live events fill the batch.
func TestReplayTailIsExportedEvenRightAfterAFailedExport(t *testing.T) {
	now := time.Now()
	const total = 600 // one count-triggered export at 512, then an 88-entry tail
	client := pagedBacklogClient(t, "9999999", total, func(i int) *corev1.Event {
		return event("e"+strconv.Itoa(i), "R", "m", "Normal", strconv.Itoa(9900000+i), 1, now)
	})
	exp := &captureExporter{failN: 1, err: context.DeadlineExceeded}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 512, FlushInterval: time.Hour,
		RestartBackoff: time.Millisecond})
	r.relist = true

	var exportedAtWatch, owedAtWatch int
	var securedAtWatch bool
	client.onWatch = func() {
		exportedAtWatch, owedAtWatch, securedAtWatch = len(exp.records()), r.replayOwed, r.replaySecured
	}
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if exportedAtWatch != total || owedAtWatch != 0 || !securedAtWatch {
		t.Fatalf("at the watch: exported=%d owed=%d secured=%v, want all %d shipped and the replay secured "+
			"before the watch opens", exportedAtWatch, owedAtWatch, securedAtWatch, total)
	}
}

// Every walk leaves a tail the count trigger never reaches. If opening the watch then
// fails, which an aged snapshot revision can cause, owed entries hold the position and
// the whole backlog is replayed. So the tail is exported and the replay secured first.
func TestReplayExportsTheTailBeforeOpeningTheWatch(t *testing.T) {
	now := time.Now()
	client := newBacklogClient(t, backlogPage("9900500", "",
		event("a", "Started", "m", "Normal", "9900100", 1, now),
		event("b", "BackOff", "m", "Warning", "9900300", 1, now),
	))
	exp := &captureExporter{}
	// BatchSize 1000: the whole backlog is the tail.
	r := New(Config{Client: client, Exporter: exp, BatchSize: 1000, FlushInterval: time.Hour})
	r.relist = true

	var exportedAtWatch, owedAtWatch int
	var securedAtWatch bool
	client.onWatch = func() {
		exportedAtWatch, owedAtWatch, securedAtWatch = len(exp.records()), r.replayOwed, r.replaySecured
	}

	if err := r.stream(context.Background()); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	if exportedAtWatch != 2 || owedAtWatch != 0 || !securedAtWatch {
		t.Fatalf("at the watch: exported=%d owed=%d secured=%v, want the tail shipped and the replay secured "+
			"(a failure opening the watch strands them, and the position is held for as long as they are owed)",
			exportedAtWatch, owedAtWatch, securedAtWatch)
	}
}

// The watch is positioned at a snapshot taken before the walk, so a long walk can find
// it compacted and relist. The completed lap must commit its watermark, so the next one
// drops what was already shipped, bar the replaySlack window.
func TestGoneWatchAfterAReplayDoesNotReExportTheBacklog(t *testing.T) {
	now := time.Now()
	backlog := []*corev1.Event{
		event("old", "Started", "m", "Normal", "9900100", 1, now.Add(-time.Hour)),
		event("mid", "Pulled", "m", "Normal", "9900200", 1, now.Add(-30*time.Minute)),
		event("new", "BackOff", "m", "Warning", "9900300", 1, now.Add(-2*time.Minute)),
	}
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		return true, backlogPage("9900500", "", backlog...), nil
	})
	// The snapshot aged out while the walk ran.
	client.PrependWatchReactor("events", func(a k8stesting.Action) (bool, watch.Interface, error) {
		client.watches = append(client.watches, a.(k8stesting.WatchActionImpl).WatchRestrictions.ResourceVersion)
		return true, nil, apierrors.NewResourceExpired("too old resource version")
	})
	exp := &captureExporter{}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 1000, FlushInterval: time.Hour})
	r.relist = true

	if err := r.stream(context.Background()); err == nil {
		t.Fatal("an expired watch revision must fail the stream")
	}
	if got := len(exp.records()); got != 3 {
		t.Fatalf("first lap exported %d records, want the whole backlog", got)
	}
	if !r.relist {
		t.Fatal("the Gone watch must arm another relist")
	}

	// Only entries inside the slack window of the committed watermark may ship again.
	if err := r.stream(context.Background()); err == nil {
		t.Fatal("an expired watch revision must fail the stream")
	}
	shipped := map[string]int{}
	for _, rec := range exp.records() {
		v, ok := rec.Attributes().Get("k8s.event.name")
		if !ok {
			t.Fatal("record without k8s.event.name")
		}
		shipped[v.Str()]++
	}
	for _, name := range []string{"old", "mid"} {
		if shipped[name] != 1 {
			t.Errorf("%q shipped %d times across two laps, want 1: a completed lap commits the watermark, "+
				"so the relist after a Gone watch must not re-export what it already delivered",
				name, shipped[name])
		}
	}
	if shipped["new"] != 2 {
		t.Errorf("%q shipped %d times, want 2 — the replaySlack window is the documented duplicate bias",
			"new", shipped["new"])
	}
}

// pagedBacklogClient serves n generated events in replayPageSize pages off one snapshot
// revision, and answers every watch with a pre-stopped watcher.
func pagedBacklogClient(t *testing.T, rv string, n int, mk func(int) *corev1.Event) *backlogClient {
	t.Helper()
	c := &backlogClient{Clientset: fake.NewSimpleClientset()}
	next := 0
	c.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		c.lists = append(c.lists, a.(k8stesting.ListActionImpl).ListOptions)
		from := next
		next = min(from+replayPageSize, n)
		cont := "page-" + strconv.Itoa(next)
		if next >= n {
			cont = ""
		}
		page := backlogPage(rv, cont)
		for i := from; i < next; i++ {
			page.Items = append(page.Items, *mk(i))
		}
		return true, page, nil
	})
	c.stopWatches()
	return c
}

// A continue token that does not advance would loop forever. It must be an error:
// breaking out would secure the replay over a backlog only partly read.
func TestReplayRefusesANonAdvancingContinueToken(t *testing.T) {
	now := time.Now()
	client := &backlogClient{Clientset: fake.NewSimpleClientset()}
	client.PrependReactor("list", "events", func(a k8stesting.Action) (bool, runtime.Object, error) {
		client.lists = append(client.lists, a.(k8stesting.ListActionImpl).ListOptions)
		if len(client.lists) > 8 {
			t.Fatal("the backlog walk did not stop on a repeated continue token")
		}
		return true, backlogPage("9900500", "stuck",
			event("b", "BackOff", "m", "Warning", "9900400", 1, now)), nil
	})
	client.stopWatches()
	r := New(Config{Client: client, Exporter: &captureExporter{}, BatchSize: 1000, FlushInterval: time.Hour})
	r.relist = true

	err := r.stream(context.Background())
	if err == nil || !strings.Contains(err.Error(), "continue token") {
		t.Fatalf("err = %v, want the walk refused for making no progress", err)
	}
	if r.committed.ResourceVersion != "" || r.replaySecured {
		t.Fatalf("committed=%q secured=%v; a half-read backlog must commit nothing",
			r.committed.ResourceVersion, r.replaySecured)
	}
}
