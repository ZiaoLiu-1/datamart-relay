//go:build relaybench

package intake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const verifyPartitions = 6

// Restrict both bootstrap and every subsequent metadata-directed dial to
// the three host listeners in compose.yaml. No environment or live client.
func benchVerifyClient(topic string) (*kgo.Client, error) {
	if suffix, ok := strings.CutPrefix(topic, "relaybench-"); !ok || suffix == "" {
		return nil, errors.New("benchmark requires a unique relaybench- topic")
	}
	return kgo.NewClient(
		kgo.SeedBrokers("127.0.0.1:19092"), kgo.Dialer(benchDial),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords(),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(1<<20),
	)
}

func benchTopic(ctx context.Context, topic string) (cleanup func() error, err error) {
	c, err := benchVerifyClient(topic)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	a := kadm.NewClient(c)
	policy, retention, minISR := "delete", "604800000", "2"
	settings := map[string]*string{"cleanup.policy": &policy, "retention.ms": &retention, "min.insync.replicas": &minISR}
	created, err := a.CreateTopic(ctx, verifyPartitions, 3, settings, topic)
	if err != nil {
		return nil, err
	} // never adopt a pre-existing topic
	if created.ID == ([16]byte{}) {
		return nil, errors.New("Kafka did not supply a benchmark topic ID")
	}
	// Delete by immutable Kafka ID so even a replacement using the same
	// name is untouched. Cleanup also works after the run deadline expires.
	cleanup = sync.OnceValue(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c, err := benchVerifyClient(topic)
		if err != nil {
			return err
		}
		defer c.Close()
		req := kmsg.NewPtrDeleteTopicsRequest()
		req.TimeoutMillis = 15000
		req.Topics = []kmsg.DeleteTopicsRequestTopic{{TopicID: created.ID}}
		res, err := req.RequestWith(ctx, c)
		if err != nil {
			return err
		}
		if len(res.Topics) != 1 || res.Topics[0].TopicID != created.ID {
			return errors.New("unexpected benchmark deletion response")
		}
		return kerr.ErrorForCode(res.Topics[0].ErrorCode)
	})
	if err = benchReady(ctx, a, created, settings); err != nil {
		return nil, errors.Join(err, cleanup())
	}
	return cleanup, nil
}

func benchReady(ctx context.Context, a *kadm.Client, created kadm.CreateTopicResponse, settings map[string]*string) error {
	for {
		topics, err := a.ListTopics(ctx, created.Topic)
		if err != nil {
			return err
		}
		t := topics[created.Topic]
		if t.Err == nil && t.ID == created.ID && len(t.Partitions) == verifyPartitions {
			ready := true
			for _, p := range t.Partitions {
				if p.Err != nil || p.Leader < 0 || len(p.Replicas) != 3 || len(p.ISR) != 3 || len(p.OfflineReplicas) != 0 {
					ready = false
					break
				}
			}
			if ready {
				break
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for all six ISR sets: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	res, err := a.DescribeTopicConfigs(ctx, created.Topic)
	if err != nil {
		return err
	}
	config, err := res.On(created.Topic, nil)
	if err != nil || config.Err != nil {
		return errors.Join(err, config.Err)
	}
	actual := make(map[string]string)
	for _, c := range config.Configs {
		actual[c.Key] = c.MaybeValue()
	}
	for k, want := range settings {
		if actual[k] != *want {
			return fmt.Errorf("benchmark topic %s=%q, want %q", k, actual[k], *want)
		}
	}
	return nil
}

// Every input must be unique. The digest indexes the existing input bytes
// without allocating another 200k payloads. It is never proof of equality.
func benchCheck(ctx context.Context, topic string, input []benchMessage) (matched, missing, duplicates, unexpected int, err error) {
	index := make(map[[32]byte]int, len(input))
	seen := make([]bool, len(input))
	for i, msg := range input {
		id := sha256.Sum256(msg.body)
		if _, ok := index[id]; ok || len(msg.body) == 0 || msg.key == "" {
			return 0, 0, 0, 0, fmt.Errorf("invalid or non-unique benchmark input at %d", i)
		}
		index[id] = i
	}

	c, err := benchVerifyClient(topic)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	ends, err := admin.ListCommittedOffsets(ctx, topic)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if len(starts[topic]) != verifyPartitions || len(ends[topic]) != verifyPartitions {
		return 0, 0, 0, 0, errors.New("incomplete benchmark partition metadata")
	}
	assign := map[int32]kgo.Offset{}
	pending := map[int32]int64{}
	for p := int32(0); p < verifyPartitions; p++ {
		lo, ok := starts.Lookup(topic, p)
		hi, found := ends.Lookup(topic, p)
		if !ok || !found || lo.Err != nil || hi.Err != nil || lo.Offset != 0 || hi.Offset < 0 {
			return 0, 0, 0, 0, fmt.Errorf("invalid benchmark range for partition %d", p)
		}
		if hi.Offset > 0 {
			assign[p] = kgo.NewOffset().At(0)
			pending[p] = hi.Offset
		}
	}
	c.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: assign})
	// Stop at the fixed exclusive offset in every partition, never at
	// len(input) rows. Extra deliveries cannot conceal a lost notification.
	for len(pending) > 0 {
		f := c.PollRecords(ctx, 2048)
		if err := f.Err(); err != nil {
			return 0, 0, 0, 0, err
		}
		for it := f.RecordIter(); !it.Done(); {
			r := it.Next()
			end, reading := pending[r.Partition]
			if !reading {
				continue
			}
			if r.Offset+1 >= end {
				delete(pending, r.Partition)
			}
			if r.Offset >= end || r.Attrs.IsControl() {
				continue
			}
			i, expected := index[sha256.Sum256(r.Value)]
			switch {
			case !expected || !bytes.Equal(r.Value, input[i].body) || string(r.Key) != input[i].key:
				unexpected++
			case seen[i]:
				duplicates++
			default:
				seen[i] = true
				matched++
			}
		}
	}
	return matched, len(input) - matched, duplicates, unexpected, nil
}
