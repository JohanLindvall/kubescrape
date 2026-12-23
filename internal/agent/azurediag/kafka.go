// SPDX-License-Identifier: MIT

package azurediag

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// KafkaConfig is the connection half of Config. Resolve derives brokers, TLS and SASL from
// the namespace and auth fields; tests fill them directly for a plaintext broker.
type KafkaConfig struct {
	// Namespace is the Event Hubs host, with an optional port; the portal's sb://host/ form
	// is accepted too.
	Namespace string
	// Topics are the hubs to consume; empty consumes every hub matching
	// ^insights- — the names diagnostic settings create by default.
	Topics []string
	// Group is the consumer group (default "$Default", which every namespace has).
	Group string
	// Start is where a group with NO committed offsets begins: end | start.
	Start string

	// ConnectionStringFile selects SASL PLAIN with the file's connection
	// string; empty selects managed identity (OAUTHBEARER).
	ConnectionStringFile string
	// ClientID / TenantID override $AZURE_CLIENT_ID / $AZURE_TENANT_ID for
	// the managed-identity path.
	ClientID, TenantID string

	// Resolved connectivity (tests fill these directly).
	Brokers   []string
	TLSConfig *tls.Config
	Mechanism sasl.Mechanism
	// Invalidate drops a cached credential, so that the next SASL session fetches a fresh
	// one. It is nil for a connection string, which is re-read per session.
	Invalidate func()
}

func (k *KafkaConfig) invalidateCredentials() {
	if k.Invalidate != nil {
		k.Invalidate()
	}
}

// Resolve derives Brokers/TLSConfig/Mechanism from the Azure-facing fields.
func (k *KafkaConfig) Resolve(log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	host := normalizeNamespace(k.Namespace)
	if k.ConnectionStringFile != "" {
		// Read once: a rotated key changes neither the host nor the entity.
		cs, err := readTrimmed(k.ConnectionStringFile)
		if err != nil {
			return err
		}
		parsed := parseConnectionString(cs)
		if host == "" {
			if host = parsed.Namespace; host == "" {
				return fmt.Errorf("connection string in %s carries no Endpoint=sb://... to derive the namespace from", k.ConnectionStringFile)
			}
		}
		k.applyEntityPath(parsed.EntityPath, log)
		k.Mechanism = connectionStringMechanism(k.ConnectionStringFile)
	} else {
		if host == "" {
			return errors.New("azure event hubs: set -azure-eventhub-namespace or -azure-eventhub-connection-string-file")
		}
		ts := managedIdentitySource(hostOnly(host), k.ClientID, k.TenantID, nil, log)
		k.Mechanism, k.Invalidate = ts.mechanism(), ts.invalidate
	}
	if !strings.Contains(host, ":") {
		host += ":9093"
	}
	k.Brokers = []string{host}
	k.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return nil
}

// applyEntityPath selects the one hub an entity-scoped connection string is valid for.
//
// The default pattern would usually match nothing there. It also requests metadata for the
// whole namespace, on which brokers have been reported to close an entity-scoped connection
// (azure-event-hubs-for-kafka#159). Explicit topics win, but without the entity they can
// only fail authorization, which is easier to diagnose at startup.
func (k *KafkaConfig) applyEntityPath(entity string, log *slog.Logger) {
	if entity == "" {
		return
	}
	if len(k.Topics) == 0 {
		k.Topics = []string{entity}
		log.Info("azure event hubs: consuming the hub the connection string's EntityPath names",
			"topic", entity)
		return
	}
	if !slices.Contains(k.Topics, entity) {
		log.Warn("azure event hubs: the connection string is scoped to one hub that the configured topics do not include — fetches will fail authorization",
			"entityPath", entity, "topics", k.Topics)
	}
}

func hostOnly(h string) string {
	if before, _, ok := strings.Cut(h, ":"); ok {
		return before
	}
	return h
}

func readTrimmed(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", path, err)
	}
	return strings.TrimSpace(string(b)), nil
}

// defaultTopicPattern matches the hubs that diagnostic settings create by default.
const defaultTopicPattern = "^insights-.*"

type kafkaSource struct {
	cl    *kgo.Client
	log   *slog.Logger
	start *starter
	// proven is whether this consumer has proved that it can work.
	proven bool
	// fetchWarn is keyed by topic and partition: a hub without read permission fails on
	// every poll.
	fetchWarn *logdedupe.Table
}

const (
	fetchWarnKeys  = 64
	fetchWarnEvery = 5 * time.Minute
)

// assignedPartitions is summed over every source: the gauge is one series per process.
var assignedPartitions atomic.Int64

func AssignedPartitions() float64 { return float64(assignedPartitions.Load()) }

func countPartitions(m map[string][]int32) int {
	n := 0
	for _, ps := range m {
		n += len(ps)
	}
	return n
}

func topicList(m map[string][]int32) string {
	return strings.Join(slices.Sorted(maps.Keys(m)), ",")
}

// newKafkaSource opens a consumer. started is when the reader was created: a
// rebuilt consumer must not move where a new hub begins. emptySettle is how long
// owning no partition must last to count as ready.
func newKafkaSource(cfg *Config, started time.Time, emptySettle time.Duration) (source, error) {
	k := &cfg.Kafka
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.Brokers...),
		kgo.ClientID("kubescrape-agent"),
		kgo.ConsumerGroup(k.Group),
		// Offsets are committed only after the collector acknowledges (source.commit).
		kgo.DisableAutoCommit(),
		// One poll becomes one OTLP conversion in memory; the default 50 MiB
		// fetch would balloon that.
		kgo.FetchMaxBytes(16 << 20),
		// Explicit, and inside Event Hubs' accepted window, to keep membership stable
		// across quiet hubs.
		kgo.SessionTimeout(sessionTimeout),
		kgo.RetryTimeoutFn(retryTimeout),
	}
	if len(k.Topics) > 0 {
		opts = append(opts, kgo.ConsumeTopics(k.Topics...))
	} else {
		opts = append(opts, kgo.ConsumeTopics(defaultTopicPattern), kgo.ConsumeRegex())
	}
	start := newStarter(log, k.Start, started, emptySettle)
	// The group is joined before NewClient has returned the client that the
	// callback needs.
	opened := make(chan *kgo.Client, 1)
	opts = append(opts,
		kgo.ConsumeStartOffset(start.start),
		// For an offset that turns out not to be in the log: the log start if
		// this consumer has read nothing yet, else a minute back, so that a
		// truncated hub is not re-read whole.
		kgo.ConsumeResetOffset(kgo.RewindOffset(time.Minute)),
		kgo.AdjustFetchOffsetsFn(func(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			select {
			case cl := <-opened:
				opened <- cl
				return start.adjust(ctx, cl, offsets)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}),
	)
	if k.TLSConfig != nil {
		opts = append(opts, kgo.DialTLSConfig(k.TLSConfig))
	}
	if k.Mechanism != nil {
		opts = append(opts, kgo.SASL(k.Mechanism))
	}
	opts = append(opts, kgo.WithLogger(kgoLoggerFor(log)))
	// Logged because a consumer that owns nothing otherwise looks like a quiet hub. Lost is
	// a Warn: the group gave this member up without a handshake.
	opts = append(opts,
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			start.assigned(assigned)
			n := countPartitions(assigned)
			total := assignedPartitions.Add(int64(n))
			log.Info("event hubs partitions assigned", "group", k.Group, "topics", topicList(assigned),
				"partitions", n, "assignedTotal", total)
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			start.revoked(revoked)
			n := countPartitions(revoked)
			total := assignedPartitions.Add(-int64(n))
			log.Info("event hubs partitions revoked (rebalance)", "group", k.Group, "topics", topicList(revoked),
				"partitions", n, "assignedTotal", total)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			start.lost(lost)
			n := countPartitions(lost)
			total := assignedPartitions.Add(-int64(n))
			log.Warn("event hubs partitions lost: the group gave this member up without a rebalance handshake; they are reassigned by the next one",
				"group", k.Group, "topics", topicList(lost), "partitions", n, "assignedTotal", total)
		}),
	)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("building the kafka client: %w", err)
	}
	opened <- cl
	// The topic selection may be derived, so name it. Of the credential, only the
	// mechanism's name may be logged.
	log.Info("event hubs consumer opened", "brokers", strings.Join(k.Brokers, ","),
		"topics", topicSelection(k), "group", k.Group, "mechanism", describeMechanism(k),
		"startMode", startOrDefault(k.Start))
	return &kafkaSource{cl: cl, log: log, start: start, fetchWarn: logdedupe.New(fetchWarnKeys, fetchWarnEvery)}, nil
}

const sessionTimeout = 30 * time.Second

// retryTimeout is how long the client retries a request by itself: its defaults,
// except for lookups (lookupRetry).
func retryTimeout(key int16) time.Duration {
	switch kmsg.Key(key) {
	case kmsg.ListOffsets:
		return lookupRetry
	case kmsg.JoinGroup, kmsg.SyncGroup, kmsg.Heartbeat, kmsg.ConsumerGroupHeartbeat:
		return sessionTimeout
	}
	return 30 * time.Second
}

func (s *kafkaSource) poll(ctx context.Context) ([][]byte, bool, error) {
	for {
		if s.start.settle(ctx, s.cl) && !s.proven {
			s.proven = true
			return nil, true, nil
		}
		// The client does not return for an empty fetch, so a quiet namespace is
		// polled for a limited time between looks at the starting positions.
		pctx, cancel := context.WithTimeout(ctx, settleEvery)
		fetches := s.cl.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if timedOut(fetches) {
			continue
		}
		s.start.received(fetches)
		s.proven = s.proven || fetches.NumRecords() > 0
		msgs, err := pollResult(fetches, s.log, s.fetchWarn)
		return msgs, s.proven && err == nil, err
	}
}

// timedOut reports whether a poll ended because its context expired, which the
// client returns as a single unscoped error.
func timedOut(fetches kgo.Fetches) bool {
	errs := fetches.Errors()
	return fetches.NumRecords() == 0 && len(errs) == 1 && errs[0].Topic == "" && errs[0].Err == context.DeadlineExceeded
}

// pollResult separates a fetch's records from its errors. An error naming a topic never
// fails the poll: kgo retries it, and rebuilding the client would stop every healthy hub
// and rebalance the group twice over one hub's permission. Only a fatalFetchErr does.
func pollResult(fetches kgo.Fetches, log *slog.Logger, warn *logdedupe.Table) (msgs [][]byte, err error) {
	fetches.EachRecord(func(rec *kgo.Record) {
		if len(rec.Value) > 0 {
			msgs = append(msgs, rec.Value)
		}
	})
	errs := fetches.Errors()
	var fatal error
	for _, fe := range errs {
		obs.AzureFetchErrors.Inc()
		// A fatal error rebuilds the client, so it is always logged; a scoped one persists
		// and is throttled.
		isFatal := fatalFetchErr(fe)
		if loss, ok := errors.AsType[*kgo.ErrDataLoss](fe.Err); ok {
			obs.AzureOffsetResets.Inc()
			log.Warn("event hubs lost records that were already read; the position was reset, so a gap or duplicates are possible",
				"topic", fe.Topic, "partition", fe.Partition, "consumedTo", loss.ConsumedTo, "resetTo", loss.ResetTo)
		} else if isFatal {
			log.Warn("event hubs fetch failed for the whole namespace; the consumer is closed and rebuilt with freshly read credentials",
				"topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
		} else if allow, saturated := warnAllow(warn, fe); allow {
			log.Warn("event hubs fetch error; kgo retries it and the rest of the namespace keeps streaming",
				"topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
			if saturated {
				// Logged once, when the table fills: the errors above are truncated from
				// here on.
				log.Warn("further event hubs fetch errors from other topics are suppressed; this namespace has more failing partitions than the log throttle holds",
					"maxKeys", fetchWarnKeys)
			}
		}
		if fatal == nil && isFatal {
			fatal = fmt.Errorf("event hubs fetch (topic %q partition %d): %w", fe.Topic, fe.Partition, fe.Err)
		}
	}
	if fatal != nil {
		return nil, fatal
	}
	return msgs, nil
}

// warnAllow asks the throttle whether this error may log. A nil table always allows.
func warnAllow(t *logdedupe.Table, fe kgo.FetchError) (allow, saturated bool) {
	if t == nil {
		return true, false
	}
	// Not keyed by the error text: it can vary per attempt, which would defeat the
	// throttle.
	return t.Allow(fe.Topic + "/" + strconv.Itoa(int(fe.Partition)))
}

// fatalFetchErr reports an error that only a new client can clear: a closed client, or a
// credential refused for the whole namespace. An error naming a topic concerns only that
// topic.
//
// Unscoped errors are matched against an allow-list, not !Retriable: RebalanceInProgress,
// IllegalGeneration and UnknownMemberID are not Retriable either, but kgo heals them by
// rejoining.
func fatalFetchErr(fe kgo.FetchError) bool {
	if errors.Is(fe.Err, kgo.ErrClientClosed) {
		return true
	}
	if fe.Topic != "" {
		return false
	}
	return credentialRefusal(fe.Err)
}

// credentialRefusal reports a broker error that refuses this credential for the whole
// namespace. kgo reports a rejected SASL session only after several seconds of failed
// metadata requests, unscoped and outside any ErrGroupSession.
func credentialRefusal(err error) bool {
	return errors.Is(err, kerr.GroupAuthorizationFailed) ||
		errors.Is(err, kerr.ClusterAuthorizationFailed) ||
		errors.Is(err, kerr.SaslAuthenticationFailed)
}

func topicSelection(k *KafkaConfig) string {
	if len(k.Topics) > 0 {
		return strings.Join(k.Topics, ",")
	}
	return defaultTopicPattern + " (regex)"
}

func startOrDefault(start string) string {
	if start == StartBeginning {
		return StartBeginning
	}
	return StartEnd
}

func (s *kafkaSource) commit(ctx context.Context) error {
	return s.cl.CommitUncommittedOffsets(ctx)
}

func (s *kafkaSource) close() { s.cl.Close() }
