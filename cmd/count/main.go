// Command count measures retained, committed records below a saved /api/status
// offset vector. It never joins a group, writes to Kafka or downloads a file.
// Usage: count [-from RFC3339] [-until RFC3339] status.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const limit = 250_000

var names = []string{live.Alerts, live.Obs, live.CAP, live.Active}

type snapshot struct {
	Now       time.Time `json:"now"`
	OffsetsAt time.Time `json:"offsets_at"`
	Topics    map[string]struct {
		End []int64 `json:"end"`
	} `json:"topics"`
}

type report struct {
	AsOf    time.Time          `json:"as_of"`
	From    time.Time          `json:"from"`
	Until   time.Time          `json:"until"`
	Records int                `json:"records"`
	Topics  map[string]*totals `json:"topics"`
}

func inputs(args []string) (snapshot, *report, error) {
	flags := flag.NewFlagSet("count", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	from := flags.String("from", "2026-12-17T02:52:17.197358Z", "publication window start inclusive")
	until := flags.String("until", "2026-12-17T02:54:17.269400Z", "publication window end exclusive")
	var snap snapshot
	errInput := errors.New("usage: count [-from RFC3339] [-until RFC3339] status.json")
	if flags.Parse(args) != nil || flags.NArg() != 1 {
		return snap, nil, errInput
	}
	a, errA := time.Parse(time.RFC3339Nano, *from)
	b, errB := time.Parse(time.RFC3339Nano, *until)
	if errA != nil || errB != nil || !a.Before(b) {
		return snap, nil, errInput
	}
	file, err := os.ReadFile(flags.Arg(0))
	if err != nil || json.Unmarshal(file, &snap) != nil {
		return snap, nil, errors.New("invalid status snapshot")
	}
	for _, name := range names {
		end := snap.Topics[name].End
		if len(end) == 0 {
			return snap, nil, errors.New("missing partition bounds")
		}
		for _, v := range end {
			if v < 0 {
				return snap, nil, errors.New("negative partition bound")
			}
		}
	}
	at := snap.OffsetsAt
	if at.IsZero() {
		at = snap.Now
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	return snap, &report{AsOf: at.UTC(), From: a.UTC(), Until: b.UTC(), Topics: map[string]*totals{}}, nil
}

// Only an explicit loopback lab bypasses the cwd .env file. Never let a
// missing file or field silently fall back to an inherited cloud account.
func credentials() bool {
	if lab := os.Getenv("RELAY_TEST_BROKERS"); lab != "" {
		for _, addr := range strings.Split(lab, ",") {
			host, port, err := net.SplitHostPort(addr)
			if err != nil || host != "127.0.0.1" || port == "" {
				return false
			}
		}
		return os.Unsetenv("KAFKA_BOOTSTRAP") == nil
	}
	b, err := os.ReadFile(".env")
	if err != nil {
		return false
	}
	cfg := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
		switch k {
		case "KAFKA_CLUSTER", "KAFKA_KEY", "KAFKA_SECRET", "KAFKA_BOOTSTRAP":
			cfg[k] = v
		}
	}
	if len(cfg) != 4 || cfg["KAFKA_CLUSTER"] != "BASIC" {
		return false
	}
	for k, v := range cfg {
		if v == "" || os.Setenv(k, v) != nil {
			return false
		}
	}
	return true
}

func run(ctx context.Context, args []string, output io.Writer) error {
	snap, out, err := inputs(args)
	if err != nil {
		return err
	}
	if !credentials() {
		return errors.New("configuration unavailable")
	}
	c, err := live.New()
	if err != nil {
		return errors.New("Kafka initialization failed")
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	meta, err := admin.ListTopics(ctx, names...)
	if err != nil {
		return errors.New("named topic metadata unavailable")
	}
	starts, err := admin.ListStartOffsets(ctx, names...)
	if err != nil || starts.Error() != nil {
		return errors.New("retained offsets unavailable")
	}
	for _, name := range names {
		topic := meta[name]
		end := snap.Topics[name].End
		if topic.Err != nil || len(topic.Partitions) != len(end) {
			return fmt.Errorf("partition mismatch for %s", name)
		}
		counter := newTally(out, name, end)
		for i, bound := range end {
			p, exists := topic.Partitions[int32(i)]
			start, ok := starts.Lookup(name, int32(i))
			if !exists || p.Err != nil || p.Leader < 0 || !ok || start.Offset < 0 || start.Offset > bound {
				return fmt.Errorf("invalid retained range for %s/%d", name, i)
			}
			counter.Start[i] = start.Offset
			if err := counter.scan(ctx, c.Broker(int(p.Leader)), topic, int32(i), start.Offset, bound); err != nil {
				// No raw transport errors, credentials, keys, headers or bodies.
				return fmt.Errorf("scan %s/%d: %w", name, i, err)
			}
		}
		counter.finish()
	}
	enc := json.NewEncoder(output)
	enc.SetIndent("", "  ")
	if enc.Encode(out) != nil {
		return errors.New("output unavailable")
	}
	return nil
}

func (t *tally) scan(ctx context.Context, broker *kgo.Broker, topic kadm.TopicDetail, p int32, offset, end int64) error {
	decoder := kgo.DefaultDecompressor()
	for offset < end {
		if t.report.Records >= limit {
			return errLimit
		}
		part := kmsg.NewFetchRequestTopicPartition()
		part.Partition, part.FetchOffset, part.PartitionMaxBytes = p, offset, 1<<20
		req := kmsg.NewPtrFetchRequest()
		req.IsolationLevel = 1 // READ_COMMITTED, no assignment or group coordinator.
		req.MaxBytes = part.PartitionMaxBytes
		req.Topics = []kmsg.FetchRequestTopic{{Topic: topic.Topic, TopicID: topic.ID, Partitions: []kmsg.FetchRequestTopicPartition{part}}}
		res, err := req.RequestWith(ctx, broker)
		if err != nil || kerr.ErrorForCode(res.ErrorCode) != nil || len(res.Topics) != 1 || len(res.Topics[0].Partitions) != 1 || res.Topics[0].Partitions[0].Partition != p {
			return errors.New("fetch failed")
		}
		offset, err = t.consume(&res.Topics[0].Partitions[0], offset, end, decoder)
		if err != nil {
			return err
		}
	}
	return nil
}

// The decoder advances through commit and abort markers, aborted writes and
// compacted gaps even when no visible data survives in the batch.
func (t *tally) consume(raw *kmsg.FetchResponseTopicPartition, offset, end int64, decoder kgo.Decompressor) (int64, error) {
	if raw.LastStableOffset < end || raw.LogStartOffset > offset {
		return offset, errors.New("snapshot no longer readable or not stable yet")
	}
	opts := kgo.ProcessFetchPartitionOpts{Offset: offset, IsolationLevel: kgo.ReadCommitted(), Topic: t.name, Partition: raw.Partition}
	page, next := kgo.ProcessFetchPartition(opts, raw, decoder, nil)
	if page.Err != nil {
		return offset, errors.New("partition decode failed")
	}
	for _, r := range page.Records {
		if r.Offset >= end {
			break
		}
		if err := t.add(r); err != nil {
			return offset, err
		}
	}
	if next <= offset {
		if len(raw.RecordBatches) == 0 {
			return end, nil // stable, completely compacted tail
		}
		return offset, errors.New("fetch cursor stalled")
	}
	return min(next, end), nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
