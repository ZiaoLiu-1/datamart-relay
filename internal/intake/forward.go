package intake

import (
	"context"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const inFlight = 128

var (
	errClosed  = errors.New("AMQP delivery channel closed")
	errProduce = errors.New("Kafka refused a notification")
	errReceipt = errors.New("cannot record Kafka acknowledgement")
)

type asyncProducer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}
type meter interface {
	Add(string, int64)
	Set(string, any)
	Get(string) float64
}
type result struct {
	delivery amqp.Delivery
	record   *kgo.Record
	at       time.Time
	err      error
}

// forward owns the AMQP channel's acknowledgements. Kafka can confirm records
// from different partitions in any order. Each callback therefore carries its
// own delivery tag, and Ack(false) never confirms an earlier pending record.
// Losing this connection after a successful write permits a redelivery.
func forward(ctx context.Context, deliveries <-chan amqp.Delivery, producer asyncProducer, save func(*kgo.Record, time.Time) error, recent *window, m meter) error {
	// Every outstanding write has its own slot, even if we return on error.
	// Callbacks neither block a later Kafka write nor ack an old AMQP channel.
	var diagnostics rejectionLog
	done := make(chan result, inFlight)
	pending := 0
	for {
		input := deliveries
		if pending == inFlight {
			input = nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-input:
			if !ok {
				return errClosed
			}
			now := time.Now().UTC()
			m.Add("received", 1)
			if d.Redelivered {
				m.Add("redelivered", 1)
			}
			r, duplicate, err := noticeRecord(d, now, recent)
			if err != nil {
				// Do not let a malformed announcement poison every restart.
				m.Add("rejected", 1)
				diagnostics.record(m, now, d, err)
				if err := d.Reject(false); err != nil {
					return err
				}
				continue
			}
			if duplicate {
				m.Add("duplicates", 1)
			}
			pending++
			producer.Produce(ctx, r, func(record *kgo.Record, err error) {
				done <- result{d, record, time.Now().UTC(), err}
			})
		case c := <-done:
			pending--
			if c.err != nil {
				return errProduce
			}
			if err := save(c.record, c.at); err != nil {
				return errReceipt
			}
			m.Add("forwarded", 1)
			m.Set("last_at", c.at)
			if err := c.delivery.Ack(false); err != nil {
				return err
			}
		}
	}
}
