// SPDX-License-Identifier: MIT

package azurediag

// A real kgo consumer group against an in-memory cluster, covering the wiring that
// the fakeSource tests bypass: group join, regex topic selection and offset commit.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func TestKafkaEndToEnd(t *testing.T) {
	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(1, "insights-logs-audit"),
	)
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	defer cluster.Close()

	produce := func(payload string) {
		t.Helper()
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(cluster.ListenAddrs()...),
			kgo.DefaultProduceTopic("insights-logs-audit"),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte(payload)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	produce(logEnvelope)

	run := func(exp *captureExporter, wantRecords int) {
		t.Helper()
		r := New(Config{
			Kafka: KafkaConfig{
				Brokers: cluster.ListenAddrs(),
				Group:   "kubescrape-test",
				Start:   StartBeginning,
				// No Topics: the ^insights-.* regex path is under test.
			},
			Exporter: exp,
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { r.Run(ctx); close(done) }()
		deadline := time.After(20 * time.Second)
		for {
			exp.mu.Lock()
			got := 0
			for _, ld := range exp.logs {
				got += ld.LogRecordCount()
			}
			exp.mu.Unlock()
			if got >= wantRecords {
				break
			}
			select {
			case <-deadline:
				cancel()
				<-done
				t.Fatalf("timed out; got %d of %d records", got, wantRecords)
			case <-time.After(20 * time.Millisecond):
			}
		}
		// The reader commits its starting position too, so wait for the offset
		// past the exported message, or the second reader re-consumes it.
		waitCommitted(t, cluster, "kubescrape-test", "insights-logs-audit", 1)
		cancel()
		<-done
	}

	first := &captureExporter{}
	run(first, 2)

	// A replacement reader in the same group resumes past the committed offset.
	produce(metricEnvelope)
	second := &captureExporter{}
	r := New(Config{
		Kafka: KafkaConfig{
			Brokers: cluster.ListenAddrs(),
			Group:   "kubescrape-test",
			Start:   StartBeginning,
		},
		Exporter: second,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	deadline := time.After(20 * time.Second)
	for {
		second.mu.Lock()
		metrics := len(second.metrics)
		logs := len(second.logs)
		second.mu.Unlock()
		if metrics > 0 {
			if logs != 0 {
				t.Error("the second reader re-consumed committed records")
			}
			break
		}
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("timed out waiting for the second reader")
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	<-done
}

// errFetch is the record-less shape kgo injects for every partition-level
// notification.
func errFetch(topic string, partition int32, err error) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic:      topic,
		Partitions: []kgo.FetchPartition{{Partition: partition, Err: err}},
	}}}}
}

// Failing the poll makes Run leave the group and rebuild. For an error scoped to one
// topic that would be a permanent rebalance loop taking the healthy hubs down too.
func TestScopedFetchErrorsAreNotFatal(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, tc := range []struct {
		name    string
		fetches kgo.Fetches
	}{
		// With ConsumeRegex this is the shape of a per-hub ACL gap.
		{"topic authorization", errFetch("insights-logs-audit", -1, kerr.TopicAuthorizationFailed)},
		{"unknown topic", errFetch("insights-logs-audit", -1, kerr.UnknownTopicOrPartition)},
		// Informational: kgo resets consuming itself.
		{"data loss", errFetch("insights-logs-audit", 0, &kgo.ErrDataLoss{Topic: "insights-logs-audit"})},
		// Informational: kgo rejoins the group itself, which is routine with
		// Event Hubs. These are Retriable=false like the authorization refusals,
		// so the fatal set is an allow-list and not "!Retriable".
		{"group session", errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.RebalanceInProgress})},
		{"group session, illegal generation", errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.IllegalGeneration})},
		{"group session, unknown member", errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.UnknownMemberID})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msgs, err := pollResult(tc.fetches, log, nil)
			if err != nil {
				t.Fatalf("err = %v, want nil: a rebuilt client cannot fix this and the LeaveGroup takes every other hub with it", err)
			}
			if len(msgs) != 0 {
				t.Errorf("msgs = %q, want none", msgs)
			}
		})
	}
}

// A credential refused for the whole namespace can only recover through a fresh
// client, so it must fail the poll. kgo injects every group-management failure
// unscoped, as *kgo.ErrGroupSession wrapping the broker's error; the fixtures must
// keep that shape, not raw kerr errors.
func TestUnscopedFatalFetchErrorsFailThePoll(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	for _, tc := range []struct {
		name    string
		fetches kgo.Fetches
		want    error
	}{
		{"group authorization", errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.GroupAuthorizationFailed}), kerr.GroupAuthorizationFailed},
		{"cluster authorization", errFetch("", 0, &kgo.ErrGroupSession{Err: kerr.ClusterAuthorizationFailed}), kerr.ClusterAuthorizationFailed},
		{"client closed", errFetch("", -1, kgo.ErrClientClosed), kgo.ErrClientClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msgs, err := pollResult(tc.fetches, log, nil)
			if err == nil {
				t.Fatal("a cluster-wide failure must fail the poll and reach the reopen arm")
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want the partition error preserved for errors.Is", err)
			}
			if msgs != nil {
				t.Errorf("msgs=%v, want none from a failed poll", msgs)
			}
		})
	}
}

// A credential with read on the hub but not on the consumer group. kgo reports it
// only through the group session, and it must reach Run's rebuild rather than be
// logged as a hiccup while nothing streams.
func TestGroupAuthorizationRefusalFailsThePoll(t *testing.T) {
	const hub = "insights-logs-audit"
	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(1, hub),
		kfake.EnableSASL(),
		kfake.EnableACLs(),
		kfake.Superuser("PLAIN", "admin", "admin"),
		kfake.User("PLAIN", "reader", "reader-pw",
			kfake.ACL{Resource: kmsg.ACLResourceTypeTopic, Name: hub, Pattern: kmsg.ACLResourcePatternTypeLiteral, Operation: kmsg.ACLOperationAll, Allow: true},
			kfake.ACL{Resource: kmsg.ACLResourceTypeCluster, Name: "kafka-cluster", Pattern: kmsg.ACLResourcePatternTypeLiteral, Operation: kmsg.ACLOperationAll, Allow: true},
		),
	)
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	defer cluster.Close()

	src, err := New(Config{
		Kafka: KafkaConfig{
			Brokers: cluster.ListenAddrs(), Group: "kubescrape-test", Topics: []string{hub},
			Mechanism: plain.Auth{User: "reader", Pass: "reader-pw"}.AsMechanism(),
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).open()
	if err != nil {
		t.Fatal(err)
	}
	defer src.close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		_, _, err := src.poll(ctx)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			t.Fatal("no poll failed within 20s: a group authorization refusal was treated as a retried, " +
				"per-hub fetch error, so the consumer is never rebuilt with fresh credentials")
		}
		if !errors.Is(err, kerr.GroupAuthorizationFailed) {
			t.Fatalf("poll failed with %v, want the group authorization refusal", err)
		}
		return
	}
}

// A credential rejected at the SASL handshake reaches the rebuild too, once kgo's
// metadata requests have kept failing.
func TestRejectedCredentialFailsThePoll(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, testHub),
		kfake.EnableSASL(), kfake.Superuser("PLAIN", "admin", "admin"))
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	defer cluster.Close()

	src, err := New(Config{
		Kafka: KafkaConfig{
			Brokers: cluster.ListenAddrs(), Group: testGroup,
			Mechanism: plain.Auth{User: "reader", Pass: "wrong"}.AsMechanism(),
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).open()
	if err != nil {
		t.Fatal(err)
	}
	defer src.close()
	if _, _, err := src.poll(testContext(t)); !errors.Is(err, kerr.SaslAuthenticationFailed) {
		t.Fatalf("poll returned %v, want the rejected credential", err)
	}
}

// kgo retries the broken partitions; the records beside them are processed.
func TestRecordsBesideErrorsAreKept(t *testing.T) {
	partial := kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic: "insights-logs-audit",
		Partitions: []kgo.FetchPartition{
			{Partition: 0, Records: []*kgo.Record{{Value: []byte("x")}}},
			{Partition: 1, Err: kerr.NotLeaderForPartition},
		},
	}}}}
	msgs, err := pollResult(partial, slog.New(slog.DiscardHandler), nil)
	if err != nil {
		t.Fatalf("errors beside records: err=%v, want nil", err)
	}
	if len(msgs) != 1 || string(msgs[0]) != "x" {
		t.Fatalf("msgs = %q, want the fetched record kept", msgs)
	}
}

func writeCS(t *testing.T, cs string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cs")
	if err := os.WriteFile(path, []byte(cs+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// An entity-scoped credential can read one hub and cannot list the namespace, so the
// `^insights-.*` default would join the group and sit at zero topics, looking like a
// quiet hub.
func TestResolveDerivesTopicFromEntityPath(t *testing.T) {
	const key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	cs := "Endpoint=sb://mydiag-we-0a1b2c3d.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=" + key + ";EntityPath=azure"

	k := KafkaConfig{ConnectionStringFile: writeCS(t, cs)}
	if err := k.Resolve(slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	if want := []string{"mydiag-we-0a1b2c3d.servicebus.windows.net:9093"}; !slices.Equal(k.Brokers, want) {
		t.Fatalf("brokers = %v, want %v", k.Brokers, want)
	}
	if want := []string{"azure"}; !slices.Equal(k.Topics, want) {
		t.Fatalf("topics = %v, want %v (the EntityPath hub)", k.Topics, want)
	}
	if k.Mechanism == nil || k.Mechanism.Name() != "PLAIN" {
		t.Fatalf("mechanism = %v, want PLAIN", k.Mechanism)
	}
	if k.TLSConfig == nil {
		t.Fatal("Event Hubs' Kafka surface is TLS-only; TLSConfig must be set")
	}
}

// No EntityPath, so Topics stays empty: newKafkaSource reads that as ^insights-.*.
func TestResolveNamespaceScopedKeepsRegexDefault(t *testing.T) {
	k := KafkaConfig{ConnectionStringFile: writeCS(t,
		"Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=AAAA=")}
	if err := k.Resolve(slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	if len(k.Topics) != 0 {
		t.Fatalf("topics = %v, want empty (the ^insights-.* regex path)", k.Topics)
	}
}

// Explicit topics win, but a list that omits the entity is warned about at startup:
// every fetch would otherwise fail with the reason only in kgo's error log.
func TestResolveExplicitTopicsWinOverEntityPath(t *testing.T) {
	cs := "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=AAAA=;EntityPath=azure"

	var buf bytes.Buffer
	k := KafkaConfig{ConnectionStringFile: writeCS(t, cs), Topics: []string{"azure", "other"}}
	if err := k.Resolve(slog.New(slog.NewTextHandler(&buf, nil))); err != nil {
		t.Fatal(err)
	}
	if want := []string{"azure", "other"}; !slices.Equal(k.Topics, want) {
		t.Fatalf("topics = %v, want %v (explicit wins)", k.Topics, want)
	}
	if strings.Contains(buf.String(), "fail authorization") {
		t.Fatalf("warned although the entity IS in the list: %s", buf.String())
	}

	buf.Reset()
	k = KafkaConfig{ConnectionStringFile: writeCS(t, cs), Topics: []string{"other"}}
	if err := k.Resolve(slog.New(slog.NewTextHandler(&buf, nil))); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "fail authorization") {
		t.Fatalf("no warning for topics excluding the entity: %s", buf.String())
	}
}

// The namespace override and the EntityPath are independent.
func TestResolveExplicitNamespaceStillTakesEntityPath(t *testing.T) {
	k := KafkaConfig{
		Namespace:            "override.servicebus.windows.net",
		ConnectionStringFile: writeCS(t, "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=AAAA=;EntityPath=azure"),
	}
	if err := k.Resolve(slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	if k.Brokers[0] != "override.servicebus.windows.net:9093" {
		t.Fatalf("brokers = %v, want the explicit namespace", k.Brokers)
	}
	if want := []string{"azure"}; !slices.Equal(k.Topics, want) {
		t.Fatalf("topics = %v, want %v", k.Topics, want)
	}
}

// No Endpoint and no namespace leaves nothing to dial: refuse, naming the file.
func TestResolveWithoutEndpointFails(t *testing.T) {
	k := KafkaConfig{ConnectionStringFile: writeCS(t, "SharedAccessKeyName=test;SharedAccessKey=AAAA=")}
	err := k.Resolve(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "Endpoint=sb://") {
		t.Fatalf("err = %v, want a refusal naming the missing Endpoint", err)
	}
}

// A hub whose name does not match ^insights-.* is consumed when the EntityPath named
// it: a populated Topics must select ConsumeTopics rather than ConsumeRegex.
func TestKafkaConsumesEntityPathTopic(t *testing.T) {
	const hub = "azure" // deliberately not an insights-* name
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, hub))
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	defer cluster.Close()

	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic(hub))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte(logEnvelope)}).FirstErr(); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	cl.Close()

	// What Resolve derives from ...;EntityPath=azure.
	exp := &captureExporter{}
	r := New(Config{
		Kafka: KafkaConfig{
			Brokers: cluster.ListenAddrs(),
			Group:   "kubescrape-entity-test",
			Start:   StartBeginning,
			Topics:  []string{hub},
		},
		Exporter: exp,
	})
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(runCtx); close(done) }()
	defer func() { stop(); <-done }()

	deadline := time.After(20 * time.Second)
	for {
		exp.mu.Lock()
		got := 0
		for _, ld := range exp.logs {
			got += ld.LogRecordCount()
		}
		exp.mu.Unlock()
		if got >= 2 { // the envelope carries two records
			return
		}
		select {
		case <-deadline:
			t.Fatal("timed out: the EntityPath hub was never consumed")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Each Reader owns its client, group and offsets, and both deliver into the shared
// exporter, as N entity-scoped credentials in one process do.
func TestKafkaMultipleSourcesConsumeInParallel(t *testing.T) {
	const hubA, hubB = "azure", "otherhub"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, hubA, hubB))
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	defer cluster.Close()

	for _, hub := range []string{hubA, hubB} {
		cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic(hub))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte(logEnvelope)}).FirstErr(); err != nil {
			cancel()
			cl.Close()
			t.Fatal(err)
		}
		cancel()
		cl.Close()
	}

	// What ResolveSources produces for two entity-scoped credentials in one
	// namespace: a client per hub, each in its own group.
	exp := &captureExporter{}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{}, 2)
	for _, hub := range []string{hubA, hubB} {
		r := New(Config{
			Kafka: KafkaConfig{
				Brokers: cluster.ListenAddrs(),
				Group:   "kubescrape-multi." + hub,
				Start:   StartBeginning,
				Topics:  []string{hub},
			},
			Exporter: exp,
		})
		go func() { r.Run(runCtx); done <- struct{}{} }()
	}
	defer func() {
		stop()
		<-done
		<-done
	}()

	// Both hubs carry the two-record envelope.
	deadline := time.After(30 * time.Second)
	for {
		exp.mu.Lock()
		got := 0
		for _, ld := range exp.logs {
			got += ld.LogRecordCount()
		}
		exp.mu.Unlock()
		if got >= 4 {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out: only %d of 4 records arrived from the two hubs", got)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
