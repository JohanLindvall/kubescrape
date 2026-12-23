// SPDX-License-Identifier: MIT

package azurediag

// Which retained records reach the exporter, across which restart, over a real
// consumer group against kfake.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

const (
	testHub   = "insights-logs-audit"
	otherHub  = "insights-logs-other"
	testGroup = "kubescrape-position-test"
	// testWait bounds every wait for a state; it is reached only on failure.
	testWait = 30 * time.Second
)

// syncLog is a log sink that the reader and kgo write to concurrently.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// linesWith returns the logged lines containing every one of wants.
func (l *syncLog) linesWith(wants ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		if !slices.ContainsFunc(wants, func(w string) bool { return !strings.Contains(line, w) }) {
			out = append(out, line)
		}
	}
	return out
}

func newHubCluster(t *testing.T, hubs ...string) *kfake.Cluster {
	t.Helper()
	return newCluster(t, kfake.SeedTopics(1, hubs...))
}

func newCluster(t *testing.T, opts ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	cluster, err := kfake.NewCluster(append(opts, kfake.NumBrokers(1))...)
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	t.Cleanup(cluster.Close)
	return cluster
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	t.Cleanup(cancel)
	return ctx
}

// produceNamed writes one single-record envelope per name; the name comes back
// as azure.category (see delivered).
func produceNamed(t *testing.T, cluster *kfake.Cluster, hub string, at time.Time, names ...string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic(hub))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for _, name := range names {
		value := fmt.Sprintf(`{"records":[{"time":"2026-07-28T10:00:00Z","resourceId":%q,"category":%q,"level":"Informational","operationName":"op"}]}`, armID, name)
		if err := cl.ProduceSync(testContext(t), &kgo.Record{Value: []byte(value), Timestamp: at}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

func names(prefix string, from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("%s%d", prefix, i))
	}
	return out
}

func delivered(exp *captureExporter) []string {
	var out []string
	for _, lr := range exp.records() {
		v, _ := lr.Attributes().Get("azure.category")
		out = append(out, v.AsString())
	}
	return out
}

// commitAs stores a commit the way an earlier process would have left it.
func commitAs(t *testing.T, cluster *kfake.Cluster, hub string, offset int64, epoch int32, opts ...kgo.Opt) {
	t.Helper()
	cl, err := kgo.NewClient(append(opts, kgo.SeedBrokers(cluster.ListenAddrs()...))...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = testGroup
	topic := kmsg.NewOffsetCommitRequestTopic()
	topic.Topic = hub
	topic.TopicID = cluster.TopicInfo(hub).TopicID
	part := kmsg.NewOffsetCommitRequestTopicPartition()
	part.Offset, part.LeaderEpoch = offset, epoch
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(testContext(t), cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := kerr.ErrorForCode(resp.Topics[0].Partitions[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
}

func committedOffset(g *kfake.GroupInfo, hub string) (int64, bool) {
	if g == nil {
		return 0, false
	}
	c, ok := g.Commits[hub][0]
	return c.Offset, ok
}

func waitCommitted(t *testing.T, cluster *kfake.Cluster, group, hub string, want int64) {
	t.Helper()
	g, err := cluster.WaitGroupInfo(testContext(t), group, func(g *kfake.GroupInfo) bool {
		got, ok := committedOffset(g, hub)
		return ok && got == want
	})
	if err != nil {
		got, ok := committedOffset(g, hub)
		t.Fatalf("committed offset of %s = %d (present: %v), want %d", hub, got, ok, want)
	}
}

// waitUntil polls for a state that nothing signals.
func waitUntil(t *testing.T, what string, reached func() bool) {
	t.Helper()
	ctx := testContext(t)
	for !reached() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func waitDelivered(t *testing.T, exp *captureExporter, enough func([]string) bool) []string {
	t.Helper()
	var got []string
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("delivered %v", got)
		}
	})
	waitUntil(t, "the records to be delivered", func() bool {
		got = delivered(exp)
		return enough(got)
	})
	return got
}

func contains(name string) func([]string) bool {
	return func(got []string) bool { return slices.Contains(got, name) }
}

// runningReader is a Reader on the default ^insights-.* subscription.
type runningReader struct {
	exp     *captureExporter
	log     *syncLog
	clients chan *kgo.Client
	ready   chan struct{} // closed by the first Ready call; a second one panics
	stop    func()
}

func startReader(t *testing.T, cluster *kfake.Cluster, start string, opts ...func(*Reader)) *runningReader {
	t.Helper()
	rr := &runningReader{exp: &captureExporter{}, log: &syncLog{}, clients: make(chan *kgo.Client, 1), ready: make(chan struct{})}
	cfg := Config{
		Kafka:    KafkaConfig{Brokers: cluster.ListenAddrs(), Group: testGroup, Start: start},
		Exporter: rr.exp,
		Logger:   slog.New(slog.NewTextHandler(rr.log, nil)),
		Ready:    func() { close(rr.ready) },
	}
	r := New(cfg)
	for _, opt := range opts {
		opt(r)
	}
	open := r.open
	r.open = func() (source, error) {
		src, err := open()
		if err == nil {
			select {
			case rr.clients <- src.(*kafkaSource).cl:
			default:
			}
		}
		return src, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	rr.stop = func() { cancel(); <-done }
	t.Cleanup(rr.stop)
	return rr
}

func (rr *runningReader) wantOneResetWarning(t *testing.T, hub string) {
	t.Helper()
	if got := rr.log.linesWith("level=WARN", "topic="+hub, "partition=0"); len(got) != 1 {
		t.Errorf("want exactly one warning naming the hub and partition, got %d: %q", len(got), got)
	}
}

// An expired commit resumes at the oldest retained record in both start modes:
// -azure-start is for a group without a commit.
func TestExpiredCommitResumesAtOldestRetainedRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		epoch int32
	}{{"commit with a leader epoch", 0}, {"commit without a leader epoch", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newHubCluster(t, testHub)
			produceNamed(t, cluster, testHub, time.Now(), names("r", 0, 10)...)
			commitAs(t, cluster, testHub, 2, tc.epoch)
			if err := cluster.DeleteRecords(testHub, 0, 5); err != nil {
				t.Fatal(err)
			}
			resets := obs.AzureOffsetResets.Value()

			rr := startReader(t, cluster, StartEnd)
			got := waitDelivered(t, rr.exp, contains("r9"))
			if want := names("r", 5, 10); !slices.Equal(got, want) {
				t.Errorf("delivered %v, want every retained record %v", got, want)
			}
			rr.wantOneResetWarning(t, testHub)
			if n := obs.AzureOffsetResets.Value() - resets; n != 1 {
				t.Errorf("kubescrape_azure_offset_resets_total moved by %v, want 1", n)
			}
		})
	}
}

// A commit past the end means the hub was truncated or recreated while nothing
// was reading. What it holds may never have been read, so none of it is skipped.
func TestCommitPastTheEndSkipsNothing(t *testing.T) {
	for _, epoch := range []int32{0, -1} {
		t.Run(fmt.Sprintf("epoch %d", epoch), func(t *testing.T) {
			cluster := newHubCluster(t, testHub)
			commitAs(t, cluster, testHub, 20, epoch)
			produceNamed(t, cluster, testHub, time.Now(), names("r", 0, 5)...)

			rr := startReader(t, cluster, StartEnd)
			got := waitDelivered(t, rr.exp, contains("r4"))
			if want := names("r", 0, 5); !slices.Equal(got, want) {
				t.Errorf("delivered %v, want %v", got, want)
			}
			rr.wantOneResetWarning(t, testHub)
		})
	}
}

// A hub truncated under a running reader is re-read from one minute back, not
// from its start.
func TestTruncationWhileConsumingRereadsOnlyTheLastMinute(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	now := time.Now()
	produceNamed(t, cluster, testHub, now.Add(-time.Hour), names("old", 0, 5)...)
	produceNamed(t, cluster, testHub, now, names("new", 0, 5)...)

	rr := startReader(t, cluster, StartBeginning)
	waitCommitted(t, cluster, testGroup, testHub, 10)
	cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Topic: testHub, Err: kerr.OffsetOutOfRange})

	got := waitDelivered(t, rr.exp, func(got []string) bool {
		return len(slices.DeleteFunc(slices.Clone(got), func(n string) bool { return n != "new4" })) == 2
	})
	want := slices.Concat(names("old", 0, 5), names("new", 0, 5), names("new", 0, 5))
	if !slices.Equal(got, want) {
		t.Errorf("delivered %v, want only the last minute repeated: %v", got, want)
	}
	if got := rr.log.linesWith("level=WARN", "position was reset", "topic="+testHub, "partition=0"); len(got) != 1 {
		t.Errorf("want one reset warning, got %q", got)
	}
}

// The chart recreates the pod on every rollout, so a reader that never exported
// anything must still resume where it first started.
func TestRestartBeforeTheFirstExportSkipsNothing(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	produceNamed(t, cluster, testHub, time.Now().Add(-time.Hour), names("backlog", 0, 3)...)

	first := startReader(t, cluster, StartEnd)
	waitCommitted(t, cluster, testGroup, testHub, 3)
	first.stop()
	if got := delivered(first.exp); len(got) != 0 {
		t.Errorf("end mode delivered the backlog: %v", got)
	}

	produceNamed(t, cluster, testHub, time.Now(), names("gap", 0, 4)...)
	second := startReader(t, cluster, StartEnd)
	got := waitDelivered(t, second.exp, contains("gap3"))
	if want := names("gap", 0, 4); !slices.Equal(got, want) {
		t.Errorf("delivered %v, want %v", got, want)
	}
}

// A hub created while the agent runs is discovered late; what it received
// before that is not backlog.
func TestHubCreatedWhileRunningIsReadFromItsFirstRecord(t *testing.T) {
	const newHub = "insights-logs-new"
	cluster := newHubCluster(t, testHub)
	rr := startReader(t, cluster, StartEnd)
	waitCommitted(t, cluster, testGroup, testHub, 0)

	if err := cluster.CreateTopic(newHub, 1, nil); err != nil {
		t.Fatal(err)
	}
	produceNamed(t, cluster, newHub, time.Now(), names("n", 0, 5)...)
	rr.waitDiscovered(t, newHub)
	got := waitDelivered(t, rr.exp, contains("n4"))
	if want := names("n", 0, 5); !slices.Equal(got, want) {
		t.Errorf("delivered %v, want %v", got, want)
	}
}

// An upgrade finds commits the previous version left: they win over either
// start mode.
func TestExistingCommitIsTheResumePosition(t *testing.T) {
	for _, start := range []string{StartEnd, StartBeginning} {
		t.Run(start, func(t *testing.T) {
			cluster := newHubCluster(t, testHub)
			produceNamed(t, cluster, testHub, time.Now().Add(-time.Hour), names("r", 0, 6)...)
			commitAs(t, cluster, testHub, 3, 0)

			rr := startReader(t, cluster, start)
			got := waitDelivered(t, rr.exp, contains("r5"))
			if want := names("r", 3, 6); !slices.Equal(got, want) {
				t.Errorf("delivered %v, want %v", got, want)
			}
			if got := rr.log.linesWith("level=WARN"); len(got) != 0 {
				t.Errorf("a valid commit was warned about: %q", got)
			}
		})
	}
}

// stoppingExporter ends the run from inside the export that delivers.
type stoppingExporter struct {
	captureExporter
	stop context.CancelFunc
}

func (e *stoppingExporter) ExportLogs(ctx context.Context, ld plog.Logs) error {
	err := e.captureExporter.ExportLogs(ctx, ld)
	e.stop()
	return err
}

func TestFinalCommitSucceedsAtShutdown(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	produceNamed(t, cluster, testHub, time.Now(), "r0")

	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	New(Config{
		Kafka:    KafkaConfig{Brokers: cluster.ListenAddrs(), Group: testGroup, Start: StartBeginning},
		Exporter: &stoppingExporter{stop: cancel},
	}).Run(ctx)

	if got, ok := committedOffset(cluster.GroupInfo(testGroup), testHub); !ok || got != 1 {
		t.Errorf("committed offset after shutdown = %d (present: %v), want 1", got, ok)
	}
}

// A hub whose position cannot be looked up or committed keeps the group and its
// other hubs running, and the failure is reported.
func TestUnfixedStartingPositionIsReportedAndScoped(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  kmsg.Key
	}{{"lookup refused", kmsg.ListOffsets}, {"commit refused", kmsg.OffsetCommit}} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newHubCluster(t, testHub, otherHub)
			produceNamed(t, cluster, testHub, time.Now(), "refused")
			produceNamed(t, cluster, otherHub, time.Now(), "fine")
			cluster.Fault(kfake.Fault{Keys: []kmsg.Key{tc.key}, Topic: testHub, Err: kerr.TopicAuthorizationFailed, Count: -1})
			before := obs.AzureCommitErrors.Value()

			rr := startReader(t, cluster, StartBeginning)
			waitDelivered(t, rr.exp, contains("fine"))
			waitCommitted(t, cluster, testGroup, otherHub, 1)
			if got := rr.log.linesWith("level=WARN", "starting position", testHub); len(got) != 1 {
				t.Errorf("want one warning naming the hub, got %q", got)
			}
			if obs.AzureCommitErrors.Value() == before {
				t.Error("kubescrape_azure_commit_errors_total did not move")
			}
		})
	}
}

// The client retries such an error for as long as it is allowed to, which must
// not use up the time of the healthy hubs.
func TestRetriableErrorOnOneHubLeavesTheOthersCommitted(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  kmsg.Key
		err  *kerr.Error
	}{
		{"lookup", kmsg.ListOffsets, kerr.NotLeaderForPartition},
		{"commit", kmsg.OffsetCommit, kerr.UnknownTopicOrPartition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newHubCluster(t, testHub, otherHub)
			produceNamed(t, cluster, otherHub, time.Now().Add(-time.Hour), names("backlog", 0, 3)...)
			cluster.Fault(kfake.Fault{Keys: []kmsg.Key{tc.key}, Topic: testHub, Err: tc.err, Count: -1})
			rr := startReader(t, cluster, StartEnd)
			waitCommitted(t, cluster, testGroup, otherHub, 3)
			rr.waitLogged(t, 1, "level=WARN", "starting position", testHub)
		})
	}
}

// waitDiscovered waits until rr was assigned a hub created while it runs.
func (rr *runningReader) waitDiscovered(t *testing.T, hub string) {
	t.Helper()
	cl := <-rr.clients
	waitUntil(t, "the new hub assigned", func() bool {
		cl.ForceMetadataRefresh() // stands in for the periodic refresh
		return len(rr.log.linesWith("partitions assigned", "topics="+hub)) > 0
	})
}

// A reader that is ready already still owes a hub it finds later a starting
// position.
func TestRefusedStartOfALateHubIsRetried(t *testing.T) {
	const newHub = "insights-logs-new"
	cluster := newHubCluster(t, testHub)
	refused := cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: newHub, Err: kerr.TopicAuthorizationFailed, Count: 1})
	first := startReader(t, cluster, StartEnd)
	first.waitReady(t)
	if err := cluster.CreateTopic(newHub, 1, nil); err != nil {
		t.Fatal(err)
	}
	first.waitDiscovered(t, newHub)
	waitHits(t, refused, 1)
	waitCommitted(t, cluster, testGroup, newHub, 0)
	first.waitLogged(t, 1, "level=INFO", "starting positions settled")
	first.stop()

	produceNamed(t, cluster, newHub, time.Now(), names("gap", 0, 3)...)
	second := startReader(t, cluster, StartEnd)
	got := waitDelivered(t, second.exp, contains("gap2"))
	if want := names("gap", 0, 3); !slices.Equal(got, want) {
		t.Errorf("delivered %v, want %v", got, want)
	}
}

// Nor may the retry move what a ready reader exported from such a hub.
func TestRetryForALateHubDoesNotRewindIt(t *testing.T) {
	const newHub = "insights-logs-new"
	cluster := newHubCluster(t, testHub)
	refused := cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: newHub, Err: kerr.TopicAuthorizationFailed, Count: -1})
	rr := startReader(t, cluster, StartEnd)
	rr.waitReady(t)
	if err := cluster.CreateTopic(newHub, 1, nil); err != nil {
		t.Fatal(err)
	}
	rr.waitDiscovered(t, newHub)
	waitHits(t, refused, 2)
	produceNamed(t, cluster, newHub, time.Now(), names("n", 0, 3)...)
	waitDelivered(t, rr.exp, contains("n2"))
	refused.Remove()
	produceNamed(t, cluster, newHub, time.Now(), "n3")
	waitCommitted(t, cluster, testGroup, newHub, 4)
	// Settled is logged by a later look at the starting positions.
	rr.waitLogged(t, 1, "level=INFO", "starting positions settled")
	rr.stop()
	if got, _ := committedOffset(cluster.GroupInfo(testGroup), newHub); got != 4 {
		t.Errorf("committed offset = %d after the reader stopped, want 4", got)
	}
}

// The client resets a reader that has consumed nothing yet without telling the
// poll.
func TestEachResetBeforeTheFirstRecordIsReported(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	commitAs(t, cluster, testHub, 0, 0)
	resets := obs.AzureOffsetResets.Value()
	rr := startReader(t, cluster, StartEnd)
	rr.waitReady(t)
	for n := 1; n <= 2; n++ {
		waitHits(t, cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Topic: testHub, Err: kerr.OffsetOutOfRange}), 1)
		rr.waitLogged(t, n, "level=WARN", "position was reset", "topic="+testHub, "partition=0")
	}
	produceNamed(t, cluster, testHub, time.Now(), "r0")
	waitDelivered(t, rr.exp, contains("r0"))
	if got := rr.log.linesWith("level=WARN"); len(got) != 2 {
		t.Errorf("want one warning per reset, got %q", got)
	}
	if n := obs.AzureOffsetResets.Value() - resets; n != 2 {
		t.Errorf("kubescrape_azure_offset_resets_total moved by %v, want 2", n)
	}
}

// When the lookup on assignment fails, the client finds the expired commit
// itself; the retry must not report the same reset again.
func TestExpiredCommitWithAFailedLookupIsReportedOnce(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	produceNamed(t, cluster, testHub, time.Now(), names("r", 0, 10)...)
	commitAs(t, cluster, testHub, 2, -1)
	if err := cluster.DeleteRecords(testHub, 0, 5); err != nil {
		t.Fatal(err)
	}
	fault := cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: testHub, Err: kerr.NotLeaderForPartition, Count: -1})
	resets := obs.AzureOffsetResets.Value()
	rr := startReader(t, cluster, StartEnd)
	rr.waitLogged(t, 1, "level=WARN", "starting position", testHub)
	fault.Remove()
	got := waitDelivered(t, rr.exp, contains("r9"))
	if want := names("r", 5, 10); !slices.Equal(got, want) {
		t.Errorf("delivered %v, want %v", got, want)
	}
	waitCommitted(t, cluster, testGroup, testHub, 10)
	rr.wantOneResetWarning(t, testHub)
	if n := obs.AzureOffsetResets.Value() - resets; n != 1 {
		t.Errorf("kubescrape_azure_offset_resets_total moved by %v, want 1", n)
	}
}
