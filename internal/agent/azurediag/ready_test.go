// SPDX-License-Identifier: MIT

package azurediag

// When the reader reports ready, over a real consumer group against kfake.

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func (rr *runningReader) waitReady(t *testing.T) {
	t.Helper()
	select {
	case <-rr.ready:
	case <-testContext(t).Done():
		t.Fatal("the reader never reported ready")
	}
}

func (rr *runningReader) wantNotReady(t *testing.T) {
	t.Helper()
	select {
	case <-rr.ready:
		t.Error("the reader reported ready")
	default:
	}
}

// waitLogged waits for n lines containing every one of wants.
func (rr *runningReader) waitLogged(t *testing.T, n int, wants ...string) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("%d log lines with %q", n, wants), func() bool { return len(rr.log.linesWith(wants...)) >= n })
}

func refuseCommits(cluster *kfake.Cluster, count int) *kfake.FaultHandle {
	return cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: testHub, Err: kerr.TopicAuthorizationFailed, Count: count})
}

func waitHits(t *testing.T, h *kfake.FaultHandle, n int) {
	t.Helper()
	if err := h.Wait(testContext(t), n); err != nil {
		t.Fatalf("waiting for %d faulted requests, had %d: %v", n, h.Hits(), err)
	}
}

func TestQuietHubBecomesReady(t *testing.T) {
	t.Run("without a commit", func(t *testing.T) {
		cluster := newHubCluster(t, testHub)
		startReader(t, cluster, StartEnd).waitReady(t)
	})
	t.Run("with an existing commit", func(t *testing.T) {
		cluster := newHubCluster(t, testHub)
		produceNamed(t, cluster, testHub, time.Now().Add(-time.Hour), names("r", 0, 3)...)
		commitAs(t, cluster, testHub, 3, 0)
		rr := startReader(t, cluster, StartBeginning)
		rr.waitReady(t)
		rr.stop()
		got := cluster.GroupInfo(testGroup).Commits[testHub][0]
		if got.Offset != 3 || got.LeaderEpoch != 0 {
			t.Errorf("the commit is now %+v, want offset 3 and epoch 0 as before", got)
		}
	})
}

// A client that may describe the hub but not read it is assigned partitions and
// polls without an error; the only refusal is the code of each partition.
func TestReaderWithoutReadPermissionStaysNotReady(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "without a commit"
		if committed {
			name = "with an existing commit"
		}
		t.Run(name, func(t *testing.T) {
			cluster := newCluster(t, kfake.SeedTopics(1, testHub),
				kfake.EnableSASL(), kfake.EnableACLs(),
				kfake.Superuser("PLAIN", "admin", "admin"),
				kfake.User("PLAIN", "reader", "reader-pw",
					kfake.ACL{Resource: kmsg.ACLResourceTypeTopic, Name: testHub, Pattern: kmsg.ACLResourcePatternTypeLiteral, Operation: kmsg.ACLOperationDescribe, Allow: true},
					kfake.ACL{Resource: kmsg.ACLResourceTypeGroup, Name: testGroup, Pattern: kmsg.ACLResourcePatternTypeLiteral, Operation: kmsg.ACLOperationAll, Allow: true},
				))
			if committed {
				commitAs(t, cluster, testHub, 0, 0, kgo.SASL(plain.Auth{User: "admin", Pass: "admin"}.AsMechanism()))
			}
			before := obs.AzureCommitErrors.Value()

			rr := startReader(t, cluster, StartEnd, func(r *Reader) {
				r.cfg.Kafka.Mechanism = plain.Auth{User: "reader", Pass: "reader-pw"}.AsMechanism()
			})
			// The third attempt follows the evaluation of the first two.
			waitUntil(t, "three refused attempts", func() bool { return obs.AzureCommitErrors.Value()-before >= 3 })
			rr.wantNotReady(t)
			if got := rr.log.linesWith("starting position", testHub, "TOPIC_AUTHORIZATION_FAILED"); len(got) != 1 {
				t.Errorf("want one warning naming the hub and the refusal, got %q", got)
			}
		})
	}
}

func TestReceivedRecordMakesReady(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	refuseCommits(cluster, -1)
	rr := startReader(t, cluster, StartEnd)
	rr.waitLogged(t, 1, "starting position", testHub)
	rr.wantNotReady(t)
	produceNamed(t, cluster, testHub, time.Now(), "r0")
	rr.waitReady(t)
}

// A quiet hub offers no second chance by itself, so a refusal that passes must
// be retried.
func TestFailedStartingPositionIsRetried(t *testing.T) {
	for name, key := range map[string]kmsg.Key{"commit": kmsg.OffsetCommit, "lookup": kmsg.ListOffsets} {
		t.Run(name, func(t *testing.T) {
			cluster := newHubCluster(t, testHub)
			produceNamed(t, cluster, testHub, time.Now().Add(-time.Hour), names("backlog", 0, 3)...)
			fault := cluster.Fault(kfake.Fault{Keys: []kmsg.Key{key}, Topic: testHub, Err: kerr.TopicAuthorizationFailed, Count: -1})
			rr := startReader(t, cluster, StartEnd)
			rr.waitLogged(t, 1, "starting position", testHub)
			fault.Remove()
			rr.waitReady(t)
			waitCommitted(t, cluster, testGroup, testHub, 3)
		})
	}
}

// The retry must not move a position the export path has committed since.
func TestRetryDoesNotRewindAnExportedPosition(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	fault := refuseCommits(cluster, -1)
	rr := startReader(t, cluster, StartEnd)
	waitHits(t, fault, 2)
	produceNamed(t, cluster, testHub, time.Now(), names("r", 0, 3)...)
	waitDelivered(t, rr.exp, contains("r2"))
	fault.Remove()
	produceNamed(t, cluster, testHub, time.Now(), "r3")
	waitCommitted(t, cluster, testGroup, testHub, 4)
	rr.stop()
	if got, _ := committedOffset(cluster.GroupInfo(testGroup), testHub); got != 4 {
		t.Errorf("committed offset = %d after the reader stopped, want 4", got)
	}
}

// Once a partition has gone to another member, its position is that member's.
func TestRetryLeavesAPartitionThatMovedAlone(t *testing.T) {
	cluster := newCluster(t, kfake.SeedTopics(2, testHub))
	produceNamed(t, cluster, testHub, time.Now().Add(-time.Hour), names("backlog", 0, 20)...)

	fault := refuseCommits(cluster, -1)
	rr := startReader(t, cluster, StartEnd)
	waitHits(t, fault, 1)

	moved := make(chan int32, 4)
	other, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumerGroup(testGroup),
		kgo.ConsumeTopics(testHub), kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			for _, p := range m[testHub] {
				moved <- p
			}
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var partition int32
	select {
	case partition = <-moved:
	case <-testContext(t).Done():
		t.Fatal("the second member was never assigned a partition")
	}
	fault.Remove()
	const theirs = 7
	if _, err := commitPosition(testContext(t), other, byPartition[kgo.EpochOffset]{testHub: {partition: {Epoch: -1, Offset: theirs}}}); err != nil {
		t.Fatal(err)
	}
	rr.waitReady(t)
	rr.stop()
	if got := cluster.GroupInfo(testGroup).Commits[testHub][partition].Offset; got != theirs {
		t.Errorf("the other member's commit is now %d, want %d", got, theirs)
	}
}

func TestReplicaWithoutPartitionsIsReady(t *testing.T) {
	cluster := newHubCluster(t, testHub)
	startReader(t, cluster, StartEnd).waitReady(t)
	second := startReader(t, cluster, StartEnd, func(r *Reader) { r.emptySettle = time.Millisecond })
	second.waitReady(t)
	g, err := cluster.WaitGroupInfo(testContext(t), testGroup, func(g *kfake.GroupInfo) bool {
		return g.State == "Stable" && len(g.Members) == 2 && g.NumAssigned() == 1
	})
	if err != nil {
		t.Fatalf("the group never settled: %v; last seen %+v", err, g)
	}
	second.waitLogged(t, 1, "partitions assigned", "partitions=0")
	if got := second.log.linesWith("partitions assigned", "partitions=1"); len(got) != 0 {
		t.Errorf("the second replica was assigned the partition, so it proves nothing: %q", got)
	}
}

func TestOwningNothingSettlesAfterFifteenSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := New(Config{})
		s := newStarter(r.log, StartEnd, time.Now(), r.emptySettle)
		wait := func(d time.Duration, want bool, when string) {
			t.Helper()
			time.Sleep(d)
			if got := s.settle(t.Context(), nil); got != want {
				t.Errorf("%s: proven = %v, want %v", when, got, want)
			}
		}
		wait(time.Hour, false, "before joining the group")
		s.assigned(nil)
		wait(15*time.Second-1, false, "just before 15 s without a partition")
		wait(1, true, "after 15 s without a partition")

		s.assigned(map[string][]int32{testHub: {0}})
		s.revoked(map[string][]int32{testHub: {0}})
		wait(15*time.Second-1, false, "just before 15 s after the last partition was revoked")
		wait(1, true, "15 s after the last partition was revoked")
	})
}

// A joining replica owns nothing until the others have given partitions up.
// That is not yet a replica without partitions.
func TestAssignmentStillMovingIsNotReady(t *testing.T) {
	cluster := newCluster(t, kfake.SeedTopics(2, testHub))
	never := func(r *Reader) { r.emptySettle = time.Hour }
	first := startReader(t, cluster, StartEnd, never)
	first.waitReady(t)

	fault := refuseCommits(cluster, -1)
	second := startReader(t, cluster, StartEnd, never)
	second.waitLogged(t, 1, "partitions assigned", "partitions=0")
	waitHits(t, fault, 2)
	second.wantNotReady(t)
	fault.Remove()
	second.waitReady(t)
}

// A rebuilt consumer has to prove itself like the first one did.
func TestReadyAfterARejectedCredentialIsReplaced(t *testing.T) {
	cluster := newCluster(t, kfake.SeedTopics(1, testHub),
		kfake.EnableSASL(), kfake.Superuser("PLAIN", "admin", "admin"))
	var replaced atomic.Bool
	rr := startReader(t, cluster, StartEnd, func(r *Reader) {
		r.cfg.Kafka.Mechanism = plain.Plain(func(context.Context) (plain.Auth, error) {
			if replaced.Load() {
				return plain.Auth{User: "admin", Pass: "admin"}, nil
			}
			return plain.Auth{User: "admin", Pass: "expired"}, nil
		})
		r.cfg.Kafka.Invalidate = func() { replaced.Store(true) } // called between consumers
	})
	rr.waitLogged(t, 1, "consumer stopped; reopening")
	rr.waitReady(t)
}
