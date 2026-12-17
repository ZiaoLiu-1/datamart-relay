package intake

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const queueName = "q_anonymous.datamart-relay.live.ziaoliu"
const maxExpiry = 24 * time.Hour

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Only reduce the requested idle expiry after an explicit queue argument
// rejection. Never delete or replace a durable queue on an inequivalence error.
func nextExpiry(expiry time.Duration, err error) time.Duration {
	var rejected *amqp.Error
	if !errors.As(err, &rejected) || rejected.Code != 406 {
		return expiry
	}
	reason := strings.ToLower(rejected.Reason)
	if !strings.Contains(reason, "expires") || strings.Contains(reason, "inequivalent") {
		return expiry
	}
	for _, candidate := range []time.Duration{12 * time.Hour, 6 * time.Hour, time.Hour, 30 * time.Minute, 10 * time.Minute, 5 * time.Minute} {
		if candidate < expiry {
			return candidate
		}
	}
	return expiry
}

// Bridge uses exactly one connection. Independent producers and channel
// workers isolate an observation backlog from the alert consumer.
func Bridge(ctx context.Context) error {
	lock, err := singleton("bridge")
	if err != nil {
		return err
	}
	defer lock.Close()
	m := live.NewMeter("bridge")
	for _, k := range []string{"reconnects", "duplicates", "redelivered", "received", "forwarded", "rejected", "queue_expires_ms", "office_unknown", "drain_timeouts"} {
		m.Add(k, 0)
	}
	defer m.Flush()
	m.Set("connections", 0)
	m.Set("connected", false)
	mode := os.Getenv("RELAY_MIGRATION")
	if mode != "" && mode != "overlap" {
		return errors.New("unknown migration mode")
	}
	m.Set("migration_mode", mode)
	b := &relay{m: m, recent: newWindow(65536), save: live.Ack, exchange: "xpublic"}
	for _, q := range feeds(mode == "overlap" && m.Get("legacy_retired") == 0) {
		// Do not use RecordDeliveryTimeout: franz-go measures it from
		// pubTime, which may predate a restart by hours. Bound each write.
		p, err := live.New(kgo.MaxBufferedRecords(q.limit), kgo.ProducerLinger(10*time.Millisecond))
		if err != nil {
			return err
		}
		defer p.Close()
		q.producer = p
		b.queues = append(b.queues, q)
	}
	b.init()
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err = b.subscribe(ctx)
		if ctx.Err() != nil {
			break
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		// Keep upstream details, queue identifiers and client errors private.
		log.Printf("bridge disconnected (%s), retrying in %s", failureKind(err), backoff)
		if wait(ctx, backoff) != nil {
			break
		}
		m.Add("reconnects", 1)
		backoff = min(time.Minute, 2*backoff)
	}
	return ctx.Err()
}

// Never log URIs, headers or raw authentication/transport error strings.
func failureKind(err error) string {
	var rejected *amqp.Error
	if errors.As(err, &rejected) {
		return fmt.Sprintf("AMQP code %d", rejected.Code)
	}
	switch {
	case errors.Is(err, errProduce):
		return "Kafka notification write"
	case errors.Is(err, errReceipt):
		return "acknowledgement receipt"
	case errors.Is(err, errClosed):
		return "AMQP delivery channel closed"
	default:
		return fmt.Sprintf("%T", err)
	}
}

func (b *relay) subscribe(ctx context.Context) error {
	const identity = "anonymous"
	conn, err := amqp.DialConfig("amqps://dd.weather.gc.ca:5671/", amqp.Config{
		SASL: []amqp.Authentication{&amqp.PlainAuth{Username: identity, Password: identity}},
		Dial: amqp.DefaultDial(10 * time.Second), Heartbeat: 15 * time.Second,
		Properties: amqp.Table{"product": "DatamartRelay", "information": "https://ziaoliu.io/pages/datamart-relay/"},
	})
	if err != nil {
		return err
	}
	b.m.Set("connections", 1)
	defer func() {
		_ = conn.CloseDeadline(time.Now().Add(3 * time.Second))
		b.m.Set("connections", 0)
		b.m.Set("connected", false)
	}()
	return b.serve(ctx, conn)
}
