package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const observationTopic = "datamart.swob-notice.v1"

// observation is a separate, one-record smoke test for quiet warning periods.
// It never dereferences the URL supplied by the upstream.
func observation(ctx context.Context, p *kgo.Client, brokers []string, suffix string) error {
	r := struct {
		Source    string    `json:"source"`
		Binding   string    `json:"binding"`
		Published time.Time `json:"published_at"`
		Received  time.Time `json:"received_at"`
		Offset    int64     `json:"notice_offset"`
		Partition int32     `json:"notice_partition"`
		Bytes     int       `json:"notice_bytes"`
		Digest    string    `json:"notice_sha256"`
		ACKSent   time.Time `json:"ack_sent_at"`
		Readback  bool      `json:"readback_verified"`
	}{Source: "Environment and Climate Change Canada", Binding: source.ObservationBinding}
	var raw []byte
	err := source.Subscribe(ctx, suffix, r.Binding, func(d amqp.Delivery) error {
		r.Received = time.Now().UTC()
		if len(d.Body) > 2048 {
			return errors.New("oversized SWOB notice")
		}
		fields := strings.Fields(string(d.Body))
		if len(fields) != 3 || !strings.Contains(fields[2], "/WXO-DD/observations/swob-ml/") {
			return errors.New("unexpected V02 observation")
		}
		pub, err := time.Parse("20060102150405", fields[0])
		if err != nil {
			return errors.New("unexpected V02 publication timestamp")
		}
		r.Published = pub
		raw = d.Body
		r.Bytes = len(raw)
		r.Digest = fmt.Sprintf("%x", sha256.Sum256(raw))
		rec, err := p.ProduceSync(ctx, &kgo.Record{Topic: observationTopic, Key: []byte(r.Digest), Value: raw}).First()
		if err != nil {
			return err
		}
		r.Offset = rec.Offset
		r.Partition = rec.Partition
		if err := d.Ack(false); err != nil {
			return err
		}
		r.ACKSent = time.Now().UTC()
		return nil
	})
	if err != nil {
		return err
	}
	got, err := readAt(ctx, brokers, observationTopic, r.Partition, r.Offset)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, raw) {
		return errors.New("Kafka SWOB notification readback differs")
	}
	r.Readback = true
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	return out.Encode(r)
}
