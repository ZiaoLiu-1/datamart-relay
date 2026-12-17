// Command bridge captures one MSC Datamart CAP notification, verifies the
// referenced file, writes it to a local Kafka lab and proves offline readback.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	noticeTopic = "datamart.notice.v1"
	capTopic    = "datamart.cap.v1"
)

type proof struct {
	Source               string    `json:"source"`
	Binding              string    `json:"binding"`
	Published            time.Time `json:"published_at"`
	Received             time.Time `json:"received_at"`
	Redelivered          bool      `json:"redelivered"`
	NoticeOffset         int64     `json:"notice_offset"`
	NoticePartition      int32     `json:"notice_partition"`
	CAPOffset            int64     `json:"cap_offset"`
	CAPPartition         int32     `json:"cap_partition"`
	CAPBytes             int       `json:"cap_bytes"`
	CAPSHA256            string    `json:"cap_sha256"`
	SourceSizeVerified   bool      `json:"source_size_verified"`
	SourceDigestVerified bool      `json:"source_digest_verified"`
	ACKSent              time.Time `json:"ack_sent_at"`
	Readback             bool      `json:"readback_verified"`
	InfoBlocks           int       `json:"info_blocks"`
	References           int       `json:"references"`
}

type producer interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

func header(headers amqp.Table, name string) (string, error) {
	v, ok := headers[name]
	if !ok {
		return "", nil
	}
	switch value := v.(type) {
	case string:
		return value, nil
	case []byte:
		return string(value), nil
	default:
		return "", fmt.Errorf("invalid V02 %s header", name)
	}
}

func capture(ctx context.Context, p producer, d amqp.Delivery, download func(context.Context, source.Notice) ([]byte, error)) (proof, error) {
	sum, err := header(d.Headers, "sum")
	if err != nil {
		return proof{}, err
	}
	parts, err := header(d.Headers, "parts")
	if err != nil {
		return proof{}, err
	}
	n, err := source.ParseNotice(d.Body, sum, parts, time.Now())
	if err != nil {
		return proof{}, err
	}
	value, err := json.Marshal(n)
	if err != nil {
		return proof{}, err
	}
	notice, err := p.ProduceSync(ctx, &kgo.Record{Topic: noticeTopic, Key: []byte(n.URL), Value: value}).First()
	if err != nil {
		return proof{}, fmt.Errorf("notice write failed: %w", err)
	}
	raw, err := download(ctx, n)
	if err != nil {
		return proof{}, err
	}
	m, err := source.ParseCAP(raw)
	if err != nil {
		return proof{}, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	doc, err := p.ProduceSync(ctx, &kgo.Record{
		Topic: capTopic, Key: []byte(digest), Value: raw,
		Headers: []kgo.RecordHeader{
			{Key: "notice-offset", Value: []byte(fmt.Sprint(notice.Offset))},
			{Key: "notice-partition", Value: []byte(fmt.Sprint(notice.Partition))},
		},
	}).First()
	if err != nil {
		return proof{}, fmt.Errorf("raw CAP write failed: %w", err)
	}
	// A crash between the two logs and this ack may cause duplicate input.
	// Leave unacknowledged messages on the named queue whenever a step fails.
	if err := d.Ack(false); err != nil {
		return proof{}, fmt.Errorf("AMQP ack: %w", err)
	}
	return proof{
		Source: "Environment and Climate Change Canada", Binding: source.Binding,
		Published: n.PublishedAt, Received: n.ReceivedAt, Redelivered: d.Redelivered,
		NoticeOffset: notice.Offset, NoticePartition: notice.Partition,
		CAPOffset: doc.Offset, CAPPartition: doc.Partition, CAPBytes: len(raw), CAPSHA256: digest,
		SourceSizeVerified: n.Size > 0, SourceDigestVerified: n.Sum != "", ACKSent: time.Now().UTC(),
		InfoBlocks: len(m.Info), References: len(m.References),
	}, nil
}

// readAt uses a fresh client without an upstream connection or a consumer group.
// Refuse a later record if retention has already removed the requested offset.
func readAt(ctx context.Context, brokers []string, topic string, partition int32, offset int64) ([]byte, error) {
	positions := map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().At(offset)}}
	c, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(positions))
	if err != nil {
		return nil, err
	}
	defer c.Close()
	fetched := c.PollRecords(ctx, 1)
	if err := fetched.Err(); err != nil {
		return nil, err
	}
	records := fetched.Records()
	if len(records) != 1 || records[0].Topic != topic || records[0].Partition != partition || records[0].Offset != offset {
		return nil, errors.New("requested Kafka position unavailable")
	}
	return records[0].Value, nil
}

func run() error {
	seed := flag.String("brokers", "127.0.0.1:19092", "comma-separated local Kafka brokers")
	suffix := flag.String("queue", "", "unique queue suffix, reuse on restart")
	verify := flag.String("verify", "", "recheck a saved receipt in local Kafka, without contacting ECCC")
	swob := flag.Bool("swob", false, "observation notification only, no XML fetch")
	wait := flag.Duration("wait", 3*time.Minute, "maximum capture duration (up to 30 minutes)")
	flag.Parse()
	if *wait <= 0 || *wait > 30*time.Minute {
		return errors.New("wait must be within (0,30m]")
	}
	if *suffix == "" {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return err
		}
		*suffix = hex.EncodeToString(b[:])
	}
	brokers := strings.Split(*seed, ",")
	for _, addr := range brokers {
		if !strings.HasPrefix(addr, "127.0.0.1:") && !strings.HasPrefix(addr, "localhost:") {
			return errors.New("use a local Kafka broker")
		}
	}
	base, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(base, *wait)
	defer cancel()
	if *verify != "" {
		if *swob {
			return errors.New("-verify uses the binding saved in the receipt, omit -swob")
		}
		return recheck(ctx, brokers, *verify)
	}
	p, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(20*time.Second))
	if err != nil {
		return err
	}
	defer p.Close()
	a := kadm.NewClient(p)
	topics := []string{noticeTopic, capTopic}
	if *swob {
		topics = []string{observationTopic}
	}
	for _, topic := range topics {
		minISR := "2"
		if _, err := a.CreateTopic(ctx, 1, 3, map[string]*string{"min.insync.replicas": &minISR}, topic); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return err
		}
	}
	if *swob {
		return observation(ctx, p, brokers, *suffix)
	}
	fmt.Fprintf(os.Stderr, "Subscribing to %s for one CAP message. To resume before idle expiry use -queue %s\n", source.Binding, *suffix)
	var r proof
	err = source.Subscribe(ctx, *suffix, source.Binding, func(d amqp.Delivery) error {
		var err error
		r, err = capture(ctx, p, d, func(ctx context.Context, n source.Notice) ([]byte, error) { return n.Download(ctx) })
		return err
	})
	if err != nil {
		return err
	}
	raw, err := readAt(ctx, brokers, capTopic, r.CAPPartition, r.CAPOffset)
	if err != nil {
		return err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != r.CAPSHA256 {
		return errors.New("Kafka CAP readback differs")
	}
	if _, err := source.ParseCAP(raw); err != nil {
		return err
	}
	r.Readback = true
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	return out.Encode(r)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "bridge:", err)
		os.Exit(1)
	}
}
