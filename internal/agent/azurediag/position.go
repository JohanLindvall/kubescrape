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

// positionTimeout bounds fixing the starting positions of one assignment. It
// stays well inside the rebalance timeout, which the callback must not exceed.
const positionTimeout = 15 * time.Second

// ListOffsets timestamps with a special meaning.
const (
	listEnd   = -1
	listStart = -2
)

// position is an offset per topic and partition.
type position map[string]map[int32]int64

func (p position) set(topic string, partition int32, offset int64) {
	if p[topic] == nil {
		p[topic] = map[int32]int64{}
	}
	p[topic][partition] = offset
}

func (p position) get(topic string, partition int32) (int64, bool) {
	offset, ok := p[topic][partition]
	return offset, ok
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

// commits is a group commit per topic and partition.
type commits map[string]map[int32]kgo.EpochOffset

func (c commits) set(topic string, partition int32, at kgo.EpochOffset) {
	if c[topic] == nil {
		c[topic] = map[int32]kgo.EpochOffset{}
	}
	c[topic][partition] = at
}

const (
	// proveEvery is how often an unproven reader checks whether it is proven.
	proveEvery = time.Second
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
}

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

	// mu is held across a commit, so that a partition is not handed to another
	// member while its starting position is still being committed.
	mu         sync.Mutex
	joined     bool
	emptySince time.Time
	owned      map[topicPartition]*owned
	warn       logdedupe.Throttle
	retryAt    time.Time
	retryDelay time.Duration
}

func (s *starter) assigned(added map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.joined {
		s.joined, s.emptySince = true, time.Now()
	}
	if s.owned == nil {
		s.owned = map[topicPartition]*owned{}
	}
	for topic, partitions := range added {
		for _, partition := range partitions {
			s.owned[topicPartition{topic, partition}] = &owned{}
		}
	}
}

func (s *starter) revoked(gone map[string][]int32) {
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

// prove reports whether the reader has proved that it can work: the broker
// accepted a commit for every partition it owns, or it settled without any. A
// commit that existed is committed again as it is, and a starting position that
// could not be committed is retried.
//
// Only the goroutine that exports may call it, and only before the first record:
// it would rewind an exported position.
func (s *starter) prove(ctx context.Context, cl *kgo.Client) bool {
	if !s.mu.TryLock() {
		return false // an assignment is being fixed
	}
	defer s.mu.Unlock()
	if !s.joined {
		return false
	}
	if len(s.owned) == 0 {
		return time.Since(s.emptySince) >= s.emptySettle
	}
	if s.proven() {
		return true
	}
	if time.Now().Before(s.retryAt) {
		return false
	}
	open := map[string]map[int32]kgo.Offset{}
	for tp, o := range s.owned {
		if o.committed || !o.fetched {
			continue
		}
		if open[tp.topic] == nil {
			open[tp.topic] = map[int32]kgo.Offset{}
		}
		open[tp.topic][tp.partition] = o.offset
	}
	if len(open) == 0 {
		return false
	}
	rctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	err := s.fix(rctx, cl, open, true)
	s.retryDelay = backoff.Double(s.retryDelay)
	s.retryAt = time.Now().Add(s.retryDelay)
	if err != nil && ctx.Err() == nil {
		s.report(err, s.warn.Allow(startWarnEvery))
	}
	return s.proven()
}

func (s *starter) proven() bool {
	for _, o := range s.owned {
		if !o.committed {
			return false
		}
	}
	return len(s.owned) > 0
}

func (s *starter) report(err error, warn bool) {
	obs.AzureCommitErrors.Inc()
	if warn {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	lctx, cancel := context.WithTimeout(ctx, positionTimeout)
	defer cancel()
	err := s.fix(lctx, cl, offsets, false)
	if ctx.Err() != nil {
		return nil, ctx.Err() // the group session ended; the next one starts over
	}
	s.retryDelay, s.retryAt = proveEvery, time.Time{}
	if err != nil {
		s.retryAt = time.Now().Add(s.retryDelay)
		s.warn.Allow(startWarnEvery) // the retries of this failure stay quiet
		s.report(err, true)
	}
	return offsets, nil
}

// fix makes offsets exact, commits them and records the outcome. A usable
// commit is committed again only if recommit is set.
func (s *starter) fix(ctx context.Context, cl *kgo.Client, offsets map[string]map[int32]kgo.Offset, recommit bool) error {
	first, last, sinceStart, lookupErr := s.lookup(ctx, cl, offsets)
	at := commits{}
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
					if recommit {
						at.set(topic, partition, commit)
					}
					continue
				}
				obs.AzureOffsetResets.Inc()
				s.log.Warn("event hubs committed offset is not in the log: it expired, or the hub was truncated or recreated; "+
					"resuming at the oldest retained record, so a gap or duplicates are possible",
					"topic", topic, "partition", partition, "committed", commit.Offset, "logStart", start, "logEnd", end)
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
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			if o := s.owned[topicPartition{topic, partition}]; o != nil {
				_, ok := accepted[topic][partition]
				o.offset, o.fetched, o.committed = offset, true, ok
			}
		}
	}
	return errors.Join(lookupErr, commitErr)
}

// lookup lists the bounds of every partition and, in end mode, the first record
// since the process started. The end is listed before sinceStart: in the other
// order a record arriving between the two would be skipped.
func (s *starter) lookup(ctx context.Context, cl *kgo.Client, offsets map[string]map[int32]kgo.Offset) (first, last, sinceStart position, err error) {
	first, startErr := listOffsets(ctx, cl, offsets, listStart)
	last, endErr := listOffsets(ctx, cl, offsets, listEnd)
	var sinceErr error
	if s.mode != StartBeginning {
		sinceStart, sinceErr = listOffsets(ctx, cl, offsets, s.started.UnixMilli())
	}
	return first, last, sinceStart, errors.Join(startErr, endErr, sinceErr)
}

// listOffsets returns the offset at a timestamp for each partition that has an
// answer, and the errors of the others. An answer of -1 means no record is that
// recent.
func listOffsets(ctx context.Context, cl *kgo.Client, of map[string]map[int32]kgo.Offset, timestamp int64) (position, error) {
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
	out := position{}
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
func commitPosition(ctx context.Context, cl *kgo.Client, at commits) (accepted commits, err error) {
	accepted = commits{}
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
