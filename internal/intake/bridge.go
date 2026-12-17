package intake

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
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

// Bridge uses exactly one connection and one exclusive consumer for both
// notification types. A disconnect closes the old socket before the next dial.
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
	// franz-go v1.22.4 measures RecordDeliveryTimeout from Record.Timestamp.
	// Backlog has old pubTime by design. Bound each write's context instead.
	p, err := live.New(kgo.MaxBufferedRecords(inFlight), kgo.ProducerLinger(10*time.Millisecond))
	if err != nil {
		return err
	}
	defer p.Close()
	recent := newWindow(65536)
	expiry := maxExpiry
	// Repeat the accepted declaration on restart, including a prior fallback.
	if prior := time.Duration(m.Get("queue_expires_ms")) * time.Millisecond; prior >= 5*time.Minute && prior <= maxExpiry {
		expiry = prior
	}
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err = subscribe(ctx, p, m, recent, &expiry)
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

func subscribe(ctx context.Context, p asyncProducer, m meter, recent *window, expiry *time.Duration) error {
	const identity = "anonymous"
	conn, err := amqp.DialConfig("amqps://dd.weather.gc.ca:5671/", amqp.Config{
		SASL: []amqp.Authentication{&amqp.PlainAuth{Username: identity, Password: identity}},
		Dial: amqp.DefaultDial(10 * time.Second), Heartbeat: 15 * time.Second,
		Properties: amqp.Table{"product": "DatamartRelay", "information": "https://ziaoliu.io/pages/datamart-relay/"},
	})
	if err != nil {
		return err
	}
	m.Set("connections", 1)
	defer func() {
		_ = conn.CloseDeadline(time.Now().Add(3 * time.Second))
		m.Set("connections", 0)
		m.Set("connected", false)
	}()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	_, err = ch.QueueDeclare(queueName, true, false, false, false, amqp.Table{"x-expires": int32(expiry.Milliseconds())})
	if err != nil {
		*expiry = nextExpiry(*expiry, err)
		return err
	}
	m.Set("queue_expires_ms", expiry.Milliseconds())
	for _, binding := range []string{source.Binding, source.ObservationBinding} {
		if err := ch.QueueBind(queueName, binding, "xpublic", false, nil); err != nil {
			return err
		}
	}
	if err := ch.Qos(inFlight, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, queueName, "datamart-relay", false, true, false, false, nil)
	if err != nil {
		return err
	}
	m.Set("connected", true)
	m.Set("produce_error", nil)
	log.Printf("bridge subscribed to CAP and SWOB, one AMQPS connection, accepted x-expires=%dms", expiry.Milliseconds())
	return forward(ctx, deliveries, p, live.Ack, recent, m)
}
