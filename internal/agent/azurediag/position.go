// SPDX-License-Identifier: MIT

package azurediag

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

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

// starter fixes where newly assigned partitions begin.
type starter struct {
	log *slog.Logger
	// start is the client's ConsumeStartOffset, which is how it marks a
	// partition without a commit.
	start   kgo.Offset
	mode    string
	started time.Time
}

// adjust replaces the offset of every partition that has no usable commit with
// an exact one, and commits it, so that a restart before the first export
// resumes there. A usable commit is left alone.
//
// A partition whose position cannot be looked up keeps the offset the client
// chose; one that cannot be committed still starts at its exact offset. Neither
// fails the assignment, which would stop every other hub of the namespace.
func (s starter) adjust(ctx context.Context, cl *kgo.Client, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	lctx, cancel := context.WithTimeout(ctx, positionTimeout)
	defer cancel()

	first, last, sinceStart, lookupErr := s.lookup(lctx, cl, offsets)
	fixed := position{}
	for topic, partitions := range offsets {
		for partition, offset := range partitions {
			start, haveStart := first.get(topic, partition)
			end, haveEnd := last.get(topic, partition)
			if !haveStart || !haveEnd {
				continue
			}
			if offset != s.start {
				committed := offset.EpochOffset().Offset
				if committed >= start && committed <= end {
					continue
				}
				obs.AzureOffsetResets.Inc()
				s.log.Warn("event hubs committed offset is not in the log: it expired, or the hub was truncated or recreated; "+
					"resuming at the oldest retained record, so a gap or duplicates are possible",
					"topic", topic, "partition", partition, "committed", committed, "logStart", start, "logEnd", end)
				fixed.set(topic, partition, start)
				continue
			}
			if s.mode == StartBeginning {
				fixed.set(topic, partition, start)
				continue
			}
			at, ok := sinceStart.get(topic, partition)
			if !ok {
				continue
			}
			if at < 0 { // no record since the process started
				at = end
			}
			fixed.set(topic, partition, at)
		}
	}
	for topic, partitions := range fixed {
		for partition, offset := range partitions {
			offsets[topic][partition] = kgo.NewOffset().At(offset)
		}
	}

	commitErr := commitPosition(lctx, cl, fixed)
	if ctx.Err() != nil {
		return nil, ctx.Err() // the group session ended; the next one starts over
	}
	if err := errors.Join(lookupErr, commitErr); err != nil {
		obs.AzureCommitErrors.Inc()
		s.log.Warn("fixing the starting position of event hubs partitions failed; until the first export is committed, "+
			"records that arrive during a restart are skipped", "error", err)
	}
	return offsets, nil
}

// lookup lists the bounds of every partition and, in end mode, the first record
// since the process started. The end is listed before sinceStart: in the other
// order a record arriving between the two would be skipped.
func (s starter) lookup(ctx context.Context, cl *kgo.Client, offsets map[string]map[int32]kgo.Offset) (first, last, sinceStart position, err error) {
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

// commitPosition commits exact offsets. It is nil only if the broker accepted
// every partition: a refused one is reported by its own code under a successful
// response.
func commitPosition(ctx context.Context, cl *kgo.Client, at position) error {
	offsets := make(map[string]map[int32]kgo.EpochOffset, len(at))
	for topic, partitions := range at {
		offsets[topic] = make(map[int32]kgo.EpochOffset, len(partitions))
		for partition, offset := range partitions {
			offsets[topic][partition] = kgo.EpochOffset{Epoch: -1, Offset: offset}
		}
	}
	var errs []error
	cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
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
				}
			}
		}
	})
	return errors.Join(errs...)
}

func partitionError(topic string, partition int32, err error) error {
	return fmt.Errorf("topic %q partition %d: %w", topic, partition, err)
}
