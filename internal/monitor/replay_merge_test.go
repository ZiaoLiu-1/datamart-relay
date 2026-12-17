package monitor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReplayMergeOrderedPartitions(t *testing.T) {
	base := time.Now().UTC()
	plan := replayPlan{{live.Obs, 0}: {0, 90}, {live.Obs, 1}: {0, 90}, {live.Alerts, 0}: {0, 90}}
	fetch := func(_ context.Context, k replayPartition, span replaySpan) (replayPage, error) {
		phase := int64(k.number)
		if k.topic == live.Alerts {
			phase = 2
		}
		// Each partition has a different page size. The logical timestamp
		// comes from pubTime, including sub-millisecond differences.
		page := replayPage{next: min(span.next+1+phase*20, span.end)}
		for i := span.next; i < page.next; i++ {
			stamp := base.Add(time.Duration(3*i + phase)).Format(time.RFC3339Nano)
			page.records = append(page.records, &kgo.Record{Topic: k.topic, Partition: k.number, Offset: i, Timestamp: base,
				Headers: []kgo.RecordHeader{{Key: "pubTime", Value: []byte(stamp)}}})
		}
		return page, nil
	}
	count := 0
	err := plan.merge(t.Context(), base, base.Add(time.Second), fetch, func(e event) error {
		if e.Published.Sub(base) != time.Duration(count) || e.Offset != int64(count/3) {
			t.Fatalf("out of order at %d: %+v", count, e)
		}
		count++
		return nil
	})
	if err != nil || count != 200 {
		t.Fatalf("count=%d, err=%v", count, err)
	}
}

func TestReplayWaitsForHeadsAndExhaustsFilteredTails(t *testing.T) {
	base := time.Now().UTC()
	plan := replayPlan{{live.Obs, 0}: {0, 2}, {live.Obs, 1}: {0, 5}, {live.Alerts, 0}: {0, 3}}
	// Partition 1's second eligible event is late. Offset 2 must come
	// before offset 3 despite their publication times.
	times := map[replayPartition][]int{
		{live.Obs, 0}:    {3, 4},
		{live.Obs, 1}:    {-1, -1, 2, 1, -1},
		{live.Alerts, 0}: {-1, -1, -1},
	}
	fetch := func(_ context.Context, k replayPartition, span replaySpan) (replayPage, error) {
		if k.topic == live.Alerts && span.next == 1 {
			return replayPage{next: 3}, nil // only skipped offsets left
		}
		pub := base.Add(time.Duration(times[k][span.next]) * time.Second)
		return replayPage{[]*kgo.Record{{Topic: k.topic, Partition: k.number, Offset: span.next, Timestamp: pub}}, span.next + 1}, nil
	}
	var got []string
	err := plan.merge(t.Context(), base, base.Add(time.Minute), fetch, func(e event) error {
		got = append(got, fmt.Sprintf("%d:%d", e.Partition, e.Offset))
		return nil
	})
	if err != nil || len(plan) != 0 || fmt.Sprint(got) != "[1:2 1:3 0:0 0:1]" {
		t.Fatalf("got=%v, remaining=%v, err=%v", got, plan, err)
	}
}

func TestReplayNeverPassesUnknownHead(t *testing.T) {
	now := time.Now()
	plan := replayPlan{{live.Obs, 0}: {0, 2}, {live.Obs, 1}: {0, 2}}
	unavailable := errors.New("head unavailable")
	fetch := func(_ context.Context, k replayPartition, span replaySpan) (replayPage, error) {
		if span.next == 1 {
			return replayPage{}, unavailable
		}
		return replayPage{[]*kgo.Record{{Topic: k.topic, Partition: k.number, Timestamp: now}}, 1}, nil
	}
	count := 0
	err := plan.merge(t.Context(), now, now, fetch, func(e event) error {
		if e.Partition != 0 {
			t.Fatal("unexpected tie break or emitted with the other head unknown")
		}
		count++
		return nil
	})
	if !errors.Is(err, unavailable) || count != 1 {
		t.Fatalf("count=%d, err=%v", count, err)
	}
}

func TestReplayKafkaFrozenMerge(t *testing.T) {
	if os.Getenv("RELAY_TEST_BROKERS") == "" || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Skip("loopback lab only")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	c, err := live.New(kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	name := fmt.Sprintf("relay-merge-%d", time.Now().UnixNano())
	if _, err = admin.CreateTopic(ctx, 3, 3, nil, name); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(ctx, name)
	base := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Minute)
	var records []*kgo.Record
	for i := range 150 {
		records = append(records, &kgo.Record{Topic: name, Partition: int32(i % 3), Timestamp: base.Add(time.Duration(i) * time.Millisecond), Value: []byte("lab")})
	}
	if err = c.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	ends, err := admin.ListCommittedOffsets(ctx, name)
	if err != nil || ends.Error() != nil {
		t.Fatalf("freeze: %v, %v", err, ends.Error())
	}
	plan := make(replayPlan)
	for n, offset := range ends[name] {
		plan[replayPartition{name, n}] = replaySpan{0, offset.Offset}
	}
	// This record belongs to the time window but arrived after the freeze.
	if err = c.ProduceSync(ctx, &kgo.Record{Topic: name, Partition: 0, Timestamp: base, Value: []byte("later")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	topics, err := admin.ListTopics(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	err = plan.merge(ctx, base, base.Add(time.Second), kafkaReplayFetch(c, topics), func(e event) error {
		if e.Published.Sub(base) != time.Duration(count)*time.Millisecond || e.Offset != int64(count/3) || e.Partition != int32(count%3) {
			t.Fatalf("unexpected event %d: %+v", count, e)
		}
		count++
		return nil
	})
	if err != nil || count != 150 || len(plan) != 0 {
		t.Fatalf("count=%d, remaining=%v, err=%v", count, plan, err)
	}
}
