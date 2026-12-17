package monitor

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type replayPage struct {
	records []*kgo.Record
	next    int64 // includes gaps, aborted writes and control batches
}

type replayFetch func(context.Context, replayPartition, replaySpan) (replayPage, error)

// Explicit single-partition fetches let the merger pause each reader simply
// by withholding its next request. There is no consumer prefetch in the
// background, and another partition cannot exhaust this request's byte budget.
func kafkaReplayFetch(client *kgo.Client, topics kadm.TopicDetails) replayFetch {
	decoder := kgo.DefaultDecompressor()
	return func(ctx context.Context, k replayPartition, span replaySpan) (replayPage, error) {
		topic := topics[k.topic]
		p, ok := topic.Partitions[k.number]
		if !ok || topic.Err != nil || p.Err != nil || p.Leader < 0 {
			return replayPage{}, errors.New("missing replay leader")
		}
		part := kmsg.NewFetchRequestTopicPartition()
		part.Partition, part.FetchOffset, part.PartitionMaxBytes = k.number, span.next, 32<<10
		req := kmsg.NewPtrFetchRequest()
		req.IsolationLevel = 1 // READ_COMMITTED
		req.MaxBytes = part.PartitionMaxBytes
		req.Topics = []kmsg.FetchRequestTopic{{Topic: k.topic, TopicID: topic.ID, Partitions: []kmsg.FetchRequestTopicPartition{part}}}
		res, err := req.RequestWith(ctx, client.Broker(int(p.Leader)))
		if err != nil {
			return replayPage{}, err
		}
		if err = kerr.ErrorForCode(res.ErrorCode); err != nil {
			return replayPage{}, err
		}
		if len(res.Topics) != 1 || len(res.Topics[0].Partitions) != 1 {
			return replayPage{}, errors.New("unexpected replay fetch shape")
		}
		raw := &res.Topics[0].Partitions[0]
		if raw.Partition != k.number || raw.LastStableOffset < span.end || raw.LogStartOffset > span.next {
			return replayPage{}, errors.New("replay snapshot no longer readable")
		}
		opts := kgo.ProcessFetchPartitionOpts{Offset: span.next, IsolationLevel: kgo.ReadCommitted(), Topic: k.topic, Partition: k.number}
		page, next := kgo.ProcessFetchPartition(opts, raw, decoder, nil)
		if page.Err != nil {
			return replayPage{}, page.Err
		}
		if len(raw.RecordBatches) == 0 {
			next = span.end // stable empty tail, e.g. all remaining data compacted
		}
		return replayPage{page.Records, next}, nil
	}
}
