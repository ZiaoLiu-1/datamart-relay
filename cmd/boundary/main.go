// Command boundary runs an offline, two-broker acknowledgement-window test.
// It uses synthetic CAP documents, never the public weather service.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	"datamart-relay/internal/replay"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type trial struct {
	Action      string   `json:"action"`
	Published   int      `json:"published_to_amqp"`
	Redelivered []int64  `json:"redelivered_at_kafka_offsets"`
	Acked       int      `json:"acked_on_amqp"`
	InQueue     int      `json:"remaining_on_queue"`
	Replayed    int      `json:"replayed_from_kafka"`
	Duplicate   int      `json:"duplicate_inputs"`
	Final       []string `json:"active_ids"`
}
type result struct {
	Recorded time.Time `json:"recorded_at"`
	Setup    string    `json:"setup"`
	Trials   []trial   `json:"trials"`
	Verified bool      `json:"verified"`
}

func run(ctx context.Context, inject bool) (trial, error) {
	t := trial{Action: "Kafka confirmation, then AMQP ack", Redelivered: []int64{}}
	if inject {
		t.Action = "After writing U to Kafka, close the AMQP channel once before sending its ack"
	}
	conn, err := amqp.DialConfig("amqp://127.0.0.1:15673/", amqp.Config{Dial: amqp.DefaultDial(5 * time.Second)})
	if err != nil {
		return t, err
	}
	defer conn.Close()
	pub, err := conn.Channel()
	if err != nil {
		return t, err
	}
	q, err := pub.QueueDeclare("", false, false, true, false, amqp.Table{"x-queue-type": "classic"})
	if err != nil {
		return t, err
	}
	if err = pub.Confirm(false); err != nil {
		return t, err
	}
	docs := replay.Fixture()
	for _, doc := range docs {
		confirmation, e := pub.PublishWithDeferredConfirmWithContext(ctx, "", q.Name, true, false, amqp.Publishing{ContentType: "application/xml", Body: doc})
		if e != nil {
			return t, e
		}
		if ok, e := confirmation.WaitContext(ctx); e != nil || !ok {
			return t, fmt.Errorf("unconfirmed queue write: %v", e)
		}
		t.Published++
	}
	seeds := kgo.SeedBrokers("127.0.0.1:19092", "127.0.0.1:19093", "127.0.0.1:19094")
	p, err := kgo.NewClient(seeds, kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return t, err
	}
	defer p.Close()
	a := kadm.NewClient(p)
	topic := fmt.Sprintf("relay.boundary.%d", time.Now().UnixNano())
	if _, err = a.CreateTopic(ctx, 1, 3, nil, topic); err != nil {
		return t, err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = a.DeleteTopic(c, topic)
	}()
	ch, err := conn.Channel()
	if err != nil {
		return t, err
	}
	var manifest [][]byte
	for i := 0; t.Acked < len(docs); i++ {
		d, ok, e := ch.Get(q.Name, false)
		if e != nil || !ok || !bytes.Equal(d.Body, docs[t.Acked]) {
			return t, fmt.Errorf("unexpected delivery %d: %v", i, e)
		}
		rec, e := p.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("fixture"), Value: d.Body}).First()
		if e != nil {
			return t, e
		}
		if rec.Offset != int64(i) {
			return t, errors.New("unexpected Kafka position")
		}
		manifest = append(manifest, d.Body)
		if d.Redelivered {
			t.Redelivered = append(t.Redelivered, rec.Offset)
		}
		if inject && i == 2 {
			// RabbitMQ returns this delivery to our exclusive queue. The connection
			// stays open, so the queue's lifetime and idle expiry are not variables.
			if err = ch.Close(); err != nil {
				return t, err
			}
			if ch, err = conn.Channel(); err != nil {
				return t, err
			}
			continue
		}
		if e = d.Ack(false); e != nil {
			return t, e
		}
		t.Acked++
	}
	if err = ch.Close(); err != nil {
		return t, err
	}
	// Ask a new AMQP reader for the acknowledged data.
	fresh, err := conn.Channel()
	if err != nil {
		return t, err
	}
	check, err := fresh.QueueInspect(q.Name)
	if err != nil {
		return t, err
	}
	t.InQueue = check.Messages
	if _, ok, err := fresh.Get(q.Name, false); err != nil || ok || t.InQueue != 0 {
		return t, errors.New("queue was not empty")
	}
	ends, err := a.ListEndOffsets(ctx, topic)
	if err != nil {
		return t, err
	}
	if end := ends[topic][0]; end.Err != nil || end.Offset != int64(len(manifest)) {
		return t, errors.New("unexpected Kafka end offset")
	}
	c, err := kgo.NewClient(seeds, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return t, err
	}
	defer c.Close()
	at := time.Date(2026, 12, 16, 12, 10, 0, 0, time.UTC)
	s := replay.NewState()
	for t.Replayed < len(manifest) {
		f := c.PollRecords(ctx, len(manifest)-t.Replayed)
		if err := f.Err(); err != nil {
			return t, err
		}
		for _, rec := range f.Records() {
			if rec.Offset != int64(t.Replayed) || !bytes.Equal(rec.Value, manifest[t.Replayed]) {
				return t, errors.New("Kafka content mismatch")
			}
			_, outcome, err := s.Apply(rec.Value, at)
			if err != nil {
				return t, err
			}
			if outcome == "duplicate" {
				t.Duplicate++
			}
			t.Replayed++
		}
	}
	for _, id := range s.Active(at) {
		t.Final = append(t.Final, id.Identifier)
	}
	var want []int64
	if inject {
		want = []int64{3}
	}
	if !slices.Equal(t.Redelivered, want) || t.Duplicate != 1+len(want) || !slices.Equal(t.Final, []string{"B", "G"}) {
		return t, errors.New("unexpected redelivery or final state")
	}
	return t, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	r := result{Recorded: time.Now().UTC(), Setup: "Local RabbitMQ classic queue and Apache Kafka. Nine synthetic CAP deliveries, including one intentional duplicate."}
	for _, inject := range []bool{false, true} {
		t, err := run(ctx, inject)
		if err != nil {
			log.Fatal(err)
		}
		r.Trials = append(r.Trials, t)
	}
	r.Verified = true
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		log.Fatal(err)
	}
}
