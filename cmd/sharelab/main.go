// Command sharelab exercises a Kafka share group on a private local topic.
// Jobs are labels, never network addresses. Only the broker writes to the DLQ.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var tasks = []string{"fetch-ok", "fetch-retry", "fetch-invalid"}
var seeds = kgo.SeedBrokers("127.0.0.1:19092", "127.0.0.1:19093", "127.0.0.1:19094")

type delivery struct {
	Task   string `json:"task"`
	Offset int64  `json:"offset"`
	Count  int32  `json:"delivery_count"`
	Ack    string `json:"ack"`
}
type report struct {
	RecordedAt time.Time  `json:"recorded_at"`
	Input      string     `json:"input"`
	Actions    []delivery `json:"actions"`
	Standard   []string   `json:"ordinary_reader"`
	DLQ        string     `json:"broker_dlq_task,omitempty"`
	Verified   bool       `json:"verified"`
}

func main() {
	out := flag.String("out", "-", "report filename, or - for stdout")
	dlq := flag.Bool("dlq", true, "verify the native Kafka 4.4 share-group dead-letter queue")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var r report
	if err := run(ctx, &r, *dlq); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err == nil {
		b = append(b, '\n')
		if *out == "-" {
			_, err = os.Stdout.Write(b)
		} else {
			err = os.WriteFile(*out, b, 0644)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Set or remove only this run's group-specific settings.
func configure(ctx context.Context, p *kgo.Client, group, dlq string, reset bool) error {
	opts := map[string]string{"share.auto.offset.reset": "earliest"}
	if dlq != "" {
		opts["errors.deadletterqueue.topic.name"] = dlq
		opts["errors.deadletterqueue.copy.record.enable"] = "true"
	}
	g := kmsg.IncrementalAlterConfigsRequestResource{ResourceType: kmsg.ConfigResourceTypeGroupConfig, ResourceName: group}
	for name, value := range opts {
		setting := kmsg.IncrementalAlterConfigsRequestResourceConfig{Name: name, Value: &value}
		if reset {
			setting.Op = kmsg.IncrementalAlterConfigOpDelete
			setting.Value = nil
		}
		g.Configs = append(g.Configs, setting)
	}
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	req.Resources = []kmsg.IncrementalAlterConfigsRequestResource{g}
	res, err := req.RequestWith(ctx, p)
	if err != nil {
		return err
	}
	if len(res.Resources) != 1 {
		return fmt.Errorf("incomplete group settings response")
	}
	c := res.Resources[0]
	if err = kerr.ErrorForCode(c.ErrorCode); err != nil && c.ErrorMessage != nil {
		return fmt.Errorf("%w: %s", err, *c.ErrorMessage)
	}
	return err
}

func run(ctx context.Context, r *report, withDLQ bool) error {
	var id [10]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	topic := "relay-jobs-" + hex.EncodeToString(id[:])
	group := topic + "-workers"
	var dlq string
	p, err := kgo.NewClient(seeds, kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return err
	}
	defer p.Close()
	a := kadm.NewClient(p)
	if _, err = a.CreateTopic(ctx, 1, 3, nil, topic); err != nil {
		return err
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = configure(clean, p, group, dlq, true)
		_, _ = a.DeleteGroup(clean, group)
		_, _ = a.DeleteTopic(clean, topic)
		if dlq != "" {
			_, _ = a.DeleteTopic(clean, dlq)
		}
	}()
	if withDLQ {
		enabled := "true"
		if _, err = a.CreateTopic(ctx, 1, 3, map[string]*string{"errors.deadletterqueue.group.enable": &enabled}, "dlq."+topic); err != nil {
			return fmt.Errorf("DLQ creation: %w", err)
		}
		dlq = "dlq." + topic
	}
	if err = configure(ctx, p, group, dlq, false); err != nil {
		return fmt.Errorf("group settings: %w", err)
	}
	r.RecordedAt = time.Now().UTC()
	r.Input = "synthetic download outcomes, no HTTP"
	for i, name := range tasks {
		rec, err := p.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(name), Value: []byte(name)}).First()
		if err != nil {
			return err
		}
		if rec.Offset != int64(i) {
			return fmt.Errorf("unexpected offset %d", rec.Offset)
		}
	}
	if err = work(ctx, r, topic, group); err != nil {
		return fmt.Errorf("share worker: %w", err)
	}
	r.Standard, err = read(ctx, topic, tasks)
	if err != nil {
		return fmt.Errorf("ordinary reader: %w", err)
	}
	if withDLQ {
		values, err := read(ctx, dlq, tasks[2:])
		if err != nil {
			return fmt.Errorf("DLQ reader: %w", err)
		}
		r.DLQ = values[0]
	}
	r.Verified = true
	return nil
}

func work(ctx context.Context, r *report, topic, group string) error {
	results := make(chan kgo.ShareAckResult, 8)
	c, err := kgo.NewClient(seeds, kgo.ShareGroup(group), kgo.ConsumeTopics(topic),
		kgo.ShareMaxRecords(1), kgo.ShareMaxRecordsStrict(),
		kgo.ShareAckCallback(func(_ *kgo.Client, acks kgo.ShareAckResults) {
			for _, a := range acks {
				select {
				case results <- a:
				case <-ctx.Done():
					return
				}
			}
		}))
	if err != nil {
		return err
	}
	defer c.Close()
	attempts := [3]int32{}
	for range 4 {
		rec, err := next(ctx, c)
		if err != nil {
			return err
		}
		n := rec.Offset
		if n < 0 || n >= int64(len(tasks)) || string(rec.Value) != tasks[n] {
			return fmt.Errorf("unexpected task at %d", n)
		}
		attempts[n]++
		if rec.DeliveryCount() != attempts[n] {
			return fmt.Errorf("delivery count %d for %s, expected %d", rec.DeliveryCount(), tasks[n], attempts[n])
		}
		ack := kgo.AckAccept
		if n == 1 && attempts[n] == 1 {
			ack = kgo.AckRelease
		}
		if n == 2 {
			ack = kgo.AckReject
		}
		rec.Ack(ack)
		if err = c.FlushAcks(ctx); err != nil {
			return err
		}
		select {
		case result := <-results:
			if result.Err != nil {
				return result.Err
			}
			if result.Topic != topic || result.Partition != 0 {
				return fmt.Errorf("unexpected acknowledgment")
			}
		case <-ctx.Done():
			return ctx.Err()
		}
		r.Actions = append(r.Actions, delivery{tasks[n], n, attempts[n], strings.ToUpper(ack.String())})
	}
	if attempts != [3]int32{1, 2, 1} {
		return fmt.Errorf("unexpected counts %v", attempts)
	}
	return nil
}

func next(ctx context.Context, c *kgo.Client) (*kgo.Record, error) {
	for {
		f := c.PollRecords(ctx, 1)
		if err := f.Err(); err != nil {
			return nil, err
		}
		if rr := f.Records(); len(rr) > 0 {
			return rr[0], nil
		}
	}
}

func read(ctx context.Context, topic string, want []string) ([]string, error) {
	c, err := kgo.NewClient(seeds, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return nil, err
	}
	defer c.Close()
	var got []string
	for i, name := range want {
		rec, err := next(ctx, c)
		if err != nil {
			return nil, err
		}
		if rec.Offset != int64(i) || string(rec.Key) != name || string(rec.Value) != name {
			return nil, fmt.Errorf("expected %s at %d, got %q / %q at %d", name, i, rec.Key, rec.Value, rec.Offset)
		}
		got = append(got, string(rec.Value))
	}
	return got, nil
}
