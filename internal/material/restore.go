package material

import (
	"context"
	"fmt"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Restore returns only visible metadata, never raw CAP or internal records.
// The writer also restores the guards and emits any overdue tombstones.
func Restore(ctx context.Context) (map[string]live.Alert, error) {
	c, err := live.New()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	s, err := restore(ctx, c, live.Active, false)
	if err != nil {
		return nil, err
	}
	s.expire(time.Now())
	return s.active, nil
}

// Use a fixed per-partition last stable offset (exclusive). Never infer the
// end from an idle timeout, a count of data rows, or the last visible record.
// In particular, a final commit/abort marker has an offset but no alert.
func restore(ctx context.Context, c *kgo.Client, topic string, writer bool) (*state, error) {
	return restoreAt(ctx, c, topic, writer, nil)
}

// Snapshot fixes the tail positions before bootstrapping the API. The HTTP
// listener starts only after all partitions have reached those stable offsets.
func Snapshot(ctx context.Context, c *kgo.Client) (map[string]live.Alert, map[int32]int64, error) {
	ends := map[int32]int64{}
	s, err := restoreAt(ctx, c, live.Active, false, ends)
	if err != nil {
		return nil, nil, err
	}
	s.expire(time.Now())
	return s.active, ends, nil
}

func restoreAt(ctx context.Context, c *kgo.Client, topic string, writer bool, ends map[int32]int64) (*state, error) {
	a := kadm.NewClient(c)
	ts, err := a.ListTopics(ctx, topic)
	if err != nil {
		return nil, err
	}
	t := ts[topic]
	if t.Err != nil {
		return nil, t.Err
	}
	if len(t.Partitions) == 0 {
		return nil, fmt.Errorf("no partitions for %s", topic)
	}
	start, err := a.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	if err = start.Error(); err != nil {
		return nil, err
	}
	var end kadm.ListedOffsets
	for {
		end, err = a.ListCommittedOffsets(ctx, topic)
		if err != nil {
			return nil, err
		}
		if err = end.Error(); err != nil {
			return nil, err
		}
		if !writer {
			break
		}
		// We fenced the preceding writer first. Wait for its decision
		// markers to propagate before trusting the input group position.
		hi, err := a.ListEndOffsets(ctx, topic)
		if err != nil {
			return nil, err
		}
		if err = hi.Error(); err != nil {
			return nil, err
		}
		stable := true
		for p := range t.Partitions {
			if end[topic][p].Offset != hi[topic][p].Offset {
				stable = false
				break
			}
		}
		if stable {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	s := newState()
	for p, detail := range t.Partitions {
		lo, lok := start.Lookup(topic, p)
		hi, hok := end.Lookup(topic, p)
		if !lok || !hok || lo.Offset < 0 || hi.Offset < lo.Offset {
			return nil, fmt.Errorf("invalid restore bounds for %s/%d", topic, p)
		}
		if ends != nil {
			ends[p] = hi.Offset
		}
		if err := s.readPartition(ctx, c, t, detail, lo.Offset, hi.Offset); err != nil {
			return nil, fmt.Errorf("restore %s/%d: %w", topic, p, err)
		}
	}
	return s, nil
}

// franz-go's batch decoder advances its cursor over sparse batches, control
// markers and aborted writes even when it emits no visible records. Request
// one partition per fetch to avoid ambiguity from a shared response budget.
func (s *state) readPartition(ctx context.Context, c *kgo.Client, t kadm.TopicDetail, p kadm.PartitionDetail, offset, end int64) error {
	if p.Err != nil {
		return p.Err
	}
	broker := c.Broker(int(p.Leader))
	decompressor := kgo.DefaultDecompressor()
	for offset < end {
		part := kmsg.NewFetchRequestTopicPartition()
		part.Partition = p.Partition
		part.FetchOffset = offset
		part.PartitionMaxBytes = 4 << 20
		req := kmsg.NewPtrFetchRequest()
		req.IsolationLevel = 1 // READ_COMMITTED on the broker
		req.MaxBytes = part.PartitionMaxBytes
		req.Topics = []kmsg.FetchRequestTopic{{Topic: t.Topic, TopicID: t.ID, Partitions: []kmsg.FetchRequestTopicPartition{part}}}
		res, err := req.RequestWith(ctx, broker)
		if err != nil {
			return err
		}
		if err = kerr.ErrorForCode(res.ErrorCode); err != nil {
			return err
		}
		if len(res.Topics) != 1 || len(res.Topics[0].Partitions) != 1 || res.Topics[0].Partitions[0].Partition != p.Partition {
			return fmt.Errorf("unexpected Kafka fetch shape")
		}
		raw := &res.Topics[0].Partitions[0]
		opts := kgo.ProcessFetchPartitionOpts{Offset: offset, IsolationLevel: kgo.ReadCommitted(), Topic: t.Topic, Partition: p.Partition}
		page, next := kgo.ProcessFetchPartition(opts, raw, decompressor, nil)
		if page.Err != nil {
			return page.Err
		}
		for _, r := range page.Records {
			if r.Offset >= end {
				break
			}
			if err = s.load(r); err != nil {
				return err
			}
		}
		if next <= offset {
			// Entire tail removed by compaction. A true empty fetch is
			// conclusive only if the broker still advertises our stable end.
			if len(raw.RecordBatches) == 0 && raw.LastStableOffset >= end {
				return nil
			}
			return fmt.Errorf("restore cursor stalled at %d of %d", offset, end)
		}
		offset = next
	}
	return nil
}
