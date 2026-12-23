// SPDX-License-Identifier: MIT

package azurediag

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// The bounds on fixing the starting positions of one assignment, which together
// stay well inside the rebalance timeout. The requests are bounded one by one, and
// the client gives up on a retriable error after lookupRetry, because a request
// answers for many hubs: the error of one must not cost the others their answer or
// their commit. The commit is bounded by commitTimeout.
const (
	lookupTimeout = 4 * time.Second
	lookupRetry   = time.Second
)

// ListOffsets timestamps with a special meaning.
const (
	listEnd   = -1
	listStart = -2
)

// byPartition is a value per topic and partition, in the client's own shape.
type byPartition[V any] map[string]map[int32]V

func (m byPartition[V]) set(topic string, partition int32, v V) {
	if m[topic] == nil {
		m[topic] = map[int32]V{}
	}
	m[topic][partition] = v
}

func (m byPartition[V]) get(topic string, partition int32) (V, bool) {
	v, ok := m[topic][partition]
	return v, ok
}

// startOffset is where a partition without a commit begins. StartEnd is the
// first record after the process started rather than the log end, so a hub
// created later is read from its first record.
func startOffset(mode string, started time.Time) kgo.Offset {
	if mode == StartBeginning {
		return kgo.NewOffset().AtStart()
	}
	return kgo.NewOffset().AfterMilli(started.UnixMilli())
}

const (
	// settleEvery is how often poll looks for starting positions to retry.
	settleEvery = time.Second
	// defaultEmptySettle is how long a member must own nothing before that is
	// its share. A joining member first owns nothing while the others learn of
	// it, by a heartbeat, and give partitions up.
	defaultEmptySettle = 15 * time.Second
	// startWarnEvery re-warns while a starting position cannot be fixed.
	startWarnEvery = 5 * time.Minute
)

type topicPartition struct {
	topic     string
	partition int32
}

// owned is one partition assigned to this member.
type owned struct {
	// offset is where the partition starts; it is not known until fetched.
	offset  kgo.Offset
	fetched bool
	// committed is whether the broker accepted a commit of offset.
	committed bool
	// received is whether a record was polled. From then on the position is the
	// exporter's to commit.
	received bool
}

func (o *owned) outstanding() bool { return !o.committed && !o.received }

// starter fixes where newly assigned partitions begin, and thereby finds out
// whether the reader can work: a client without read permission is assigned
// partitions and fetches without an error, but its commits are refused.
type starter struct {
	log *slog.Logger
	// start is the client's ConsumeStartOffset, which is how it marks a
	// partition without a commit.
	start       kgo.Offset
	mode        string
	started     time.Time
	emptySettle time.Duration

	// fixing is held while positions are looked up and committed, so that a
	// partition is not handed to another member during its commit. It guards the
	// fields up to mu and is taken before it.
	fixing     sync.Mutex
	outage     logdedupe.Outage
	retryAt    time.Time
	retryDelay time.Duration

	// mu is held only briefly: the exporting goroutine takes it for every poll.
	mu         sync.Mutex
	joined     bool
	emptySince time.Time
	owned      map[topicPartition]*owned
}

func newStarter(log *slog.Logger, mode string, started time.Time, emptySettle time.Duration) *starter {
	return &starter{
		log: log, start: startOffset(mode, started), mode: mode, started: started, emptySettle: emptySettle,
		owned: map[topicPartition]*owned{},
	}
}

func (s *starter) assigned(added map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.joined {
		s.joined, s.emptySince = true, time.Now()
	}
	for topic, partitions := range added {
		for _, partition := range partitions {
			s.owned[topicPartition{topic, partition}] = &owned{}
		}
	}
}

func (s *starter) revoked(gone map[string][]int32) {
	s.fixing.Lock()
	defer s.fixing.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.owned) == 0 {
		return
	}
	for topic, partitions := range gone {
		for _, partition := range partitions {
			delete(s.owned, topicPartition{topic, partition})
		}
	}
	s.emptySince = time.Now()
}

// lost is revoked for a member that has also left the group.
func (s *starter) lost(gone map[string][]int32) {
	s.revoked(gone)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.joined = false
}

// received notes the partitions that fetches holds records of. The goroutine
// that polls calls it before anything else can commit.
func (s *starter) received(fetches kgo.Fetches) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if o := s.owned[topicPartition{p.Topic, p.Partition}]; o != nil && len(p.Records) > 0 {
			o.received = true
		}
	})
}

// settle retries the starting positions that are not committed yet, and commits
// one that existed again as it is. It reports whether the reader has proved that
// it can work: the broker accepted a commit for every partition it owns, or it
// settled without any.
//
// Only the goroutine that polls may call it: a partition it has polled a record
// of is left alone, so no exported position is rewound.
func (s *starter) settle(ctx context.Context, cl *kgo.Client) (proven bool) {
	if !s.fixing.TryLock() {
		return false // an assignment is being fixed
	}
	defer s.fixing.Unlock()
	if open := s.fixable(); len(open) > 0 && !time.Now().Before(s.retryAt) {
		err := s.fix(ctx, cl, open, true)
		s.retryDelay = backoff.Double(s.retryDelay)
		s.retryAt = time.Now().Add(s.retryDelay)
		if err != nil && ctx.Err() == nil {
			s.report(err, startWarnEvery)
		}
	}
	outstanding, proven := s.state()
	if !outstanding {
		if failures, lasted, ok := s.outage.Recover(time.Now()); ok {
			s.log.Info("event hubs starting positions settled: each one is committed, superseded by a received record, or another member's",
				"failures", failures, "outage", lasted)
		}
	}
	return proven
}

// fixable is where each outstanding partition starts, once that is known.
func (s *starter) fixable() byPartition[kgo.Offset] {
	s.mu.Lock()
	defer s.mu.Unlock()
	open := byPartition[kgo.Offset]{}
	for tp, o := range s.owned {
		if o.fetched && o.outstanding() {
			open.set(tp.topic, tp.partition, o.offset)
		}
	}
	return open
}

func (s *starter) state() (outstanding, proven bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.owned) == 0 {
		return false, s.joined && time.Since(s.emptySince) >= s.emptySettle
	}
	proven = true
	for _, o := range s.owned {
		outstanding = outstanding || o.outstanding()
		proven = proven && o.committed
	}
	return outstanding, proven
}

func (s *starter) report(err error, every time.Duration) {
	obs.AzureCommitErrors.Inc()
	if _, loud := s.outage.Fail(time.Now(), every); loud {
		s.log.Warn("fixing the starting position of event hubs partitions failed; until a commit succeeds, "+
			"records that arrive during a restart are skipped", "error", err)
	}
}

// adjust replaces the offset of every partition that has no usable commit with
// an exact one, and commits it, so that a restart before the first export
// resumes there. A usable commit is never moved.
//
// A partition whose position cannot be looked up keeps the offset the client
// chose; one that cannot be committed still starts at its exact offset. Neither
// fails the assignment, which would stop every other hub of the namespace.
func (s *starter) adjust(ctx context.Context, cl *kgo.Client, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	s.fixing.Lock()
	defer s.fixing.Unlock()
	err := s.fix(ctx, cl, offsets, false)
	if ctx.Err() != nil {
		return nil, ctx.Err() // the group session ended; the next one starts over
	}
	s.retryDelay, s.retryAt = settleEvery, time.Time{}
	if err != nil {
		s.retryAt = time.Now().Add(s.retryDelay)
		s.report(err, 0) // always loud: it may concern another hub than the last one
	}
	return offsets, nil
}

// fix makes offsets exact, commits them and records the outcome. On a retry the
// client already reads from offsets: a usable commit is committed again, and an
// unusable one is not reported, because the client reports its own reset.
func (s *starter) fix(ctx context.Context, cl *kgo.Client, offsets byPartition[kgo.Offset], retry bool) error {
	first, last, sinceStart, lookupErr := s.lookup(ctx, cl, offsets)
	at := byPartition[kgo.EpochOffset]{}
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			start, haveStart := first.get(topic, partition)
			end, haveEnd := last.get(topic, partition)
			if !haveStart || !haveEnd {
				continue
			}
			if offset != s.start {
				commit := offset.EpochOffset()
				if commit.Offset >= start && commit.Offset <= end {
					if retry {
						at.set(topic, partition, commit)
					}
					continue
				}
				if !retry {
					obs.AzureOffsetResets.Inc()
					s.log.Warn("event hubs committed offset is not in the log: it expired, or the hub was truncated or recreated; "+
						"resuming at the oldest retained record, so a gap or duplicates are possible",
						"topic", topic, "partition", partition, "committed", commit.Offset, "logStart", start, "logEnd", end)
				}
				partitions[partition] = kgo.NewOffset().At(start)
			} else if s.mode == StartBeginning {
				partitions[partition] = kgo.NewOffset().At(start)
			} else if since, ok := sinceStart.get(topic, partition); !ok {
				continue
			} else if since < 0 { // no record since the process started
				partitions[partition] = kgo.NewOffset().At(end)
			} else {
				partitions[partition] = kgo.NewOffset().At(since)
			}
			at.set(topic, partition, partitions[partition].EpochOffset())
		}
	}

	accepted, commitErr := commitPosition(ctx, cl, at)
	s.mu.Lock()
	defer s.mu.Unlock()
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			if o := s.owned[topicPartition{topic, partition}]; o != nil {
				o.offset, o.fetched = offset, true
				_, o.committed = accepted.get(topic, partition)
			}
		}
	}
	return errors.Join(lookupErr, commitErr)
}

// lookup lists the bounds of every partition and, in end mode, the first record
// since the process started. The end is listed before sinceStart: in the other
// order a record arriving between the two would be skipped. A partition that one
// request fails for is left out of the next.
func (s *starter) lookup(ctx context.Context, cl *kgo.Client, offsets byPartition[kgo.Offset]) (first, last, sinceStart byPartition[int64], err error) {
	last, endErr := listOffsets(ctx, cl, offsets, listEnd)
	first, startErr := listOffsets(ctx, cl, last, listStart)
	var sinceErr error
	if s.mode != StartBeginning {
		sinceStart, sinceErr = listOffsets(ctx, cl, first, s.started.UnixMilli())
	}
	return first, last, sinceStart, errors.Join(endErr, startErr, sinceErr)
}

// listOffsets returns the offset at a timestamp for each partition that has an
// answer, and the errors of the others. An answer of -1 means no record is that
// recent.
func listOffsets[V any](ctx context.Context, cl *kgo.Client, of byPartition[V], timestamp int64) (byPartition[int64], error) {
	if len(of) == 0 {
		return nil, nil
	}
	req := kmsg.NewPtrListOffsetsRequest()
	for topic, partitions := range of {
		t := kmsg.NewListOffsetsRequestTopic()
		t.Topic = topic
		for partition := range partitions {
			p := kmsg.NewListOffsetsRequestTopicPartition()
			p.Partition, p.Timestamp = partition, timestamp
			t.Partitions = append(t.Partitions, p)
		}
		req.Topics = append(req.Topics, t)
	}
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	out := byPartition[int64]{}
	var errs []error
	for _, shard := range cl.RequestSharded(ctx, req) {
		if shard.Err != nil {
			errs = append(errs, shard.Err)
			continue
		}
		for _, t := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, p := range t.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					errs = append(errs, partitionError(t.Topic, p.Partition, err))
					continue
				}
				out.set(t.Topic, p.Partition, p.Offset)
			}
		}
	}
	return out, errors.Join(errs...)
}

// commitPosition commits exact offsets and returns those the broker accepted. A
// refused partition is reported by its own code under a successful response.
func commitPosition(ctx context.Context, cl *kgo.Client, at byPartition[kgo.EpochOffset]) (accepted byPartition[kgo.EpochOffset], err error) {
	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	accepted = byPartition[kgo.EpochOffset]{}
	var errs []error
	cl.CommitOffsetsSync(ctx, at, func(_ *kgo.Client, req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			errs = append(errs, err)
			return
		}
		names := make(map[[16]byte]string, len(req.Topics))
		for _, t := range req.Topics {
			names[t.TopicID] = t.Topic
		}
		for _, t := range resp.Topics {
			topic := t.Topic
			if topic == "" { // v10+ answers by ID only
				topic = names[t.TopicID]
			}
			for _, p := range t.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					errs = append(errs, partitionError(topic, p.Partition, err))
					continue
				}
				accepted.set(topic, p.Partition, at[topic][p.Partition])
			}
		}
	})
	return accepted, errors.Join(errs...)
}

func partitionError(topic string, partition int32, err error) error {
	return fmt.Errorf("topic %q partition %d: %w", topic, partition, err)
}
