package intake

import (
	"context"
	"errors"
	"fmt"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kerr"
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
func (q feed) forward(ctx context.Context, deliveries <-chan amqp.Delivery, producer asyncProducer, save func(*kgo.Record, time.Time) error, recent *window, m meter) error {
	// Every outstanding write has its own slot, even if we return on error.
	// Callbacks neither block a later Kafka write nor ack an old AMQP channel.
	var diagnostics rejectionLog
	done := make(chan result, q.limit)
	pending := 0
	// A stop stops intake immediately, but in-flight Kafka writes still
	// have a chance to complete inside Compose's 30-second grace period.
	pubCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	var stopping error
	var deadline <-chan time.Time
	shutdown := ctx.Done()
	drain := func(reason error) {
		if stopping != nil && errors.Is(stopping, errClosed) {
			// An orderly delivery-stream close must not mask an outstanding
			// write or ACK failure during retirement.
			stopping = reason
		}
		if stopping == nil {
			stopping = reason
			shutdown, deliveries = nil, nil
			deadline = time.After(10 * time.Second)
		}
	}
	for {
		if ctx.Err() != nil {
			drain(ctx.Err())
		}
		if stopping != nil && pending == 0 {
			return stopping
		}
		input := deliveries
		if pending == q.limit {
			input = nil
		}
		select {
		case <-shutdown:
			drain(ctx.Err())
		case <-deadline:
			m.Add("drain_timeouts", 1)
			return stopping
		case d, ok := <-input:
			if !ok || ctx.Err() != nil {
				drain(errors.Join(ctx.Err(), errClosed))
				continue
			}
			now := time.Now().UTC()
			m.Add("received", 1)
			if d.Redelivered {
				m.Add("redelivered", 1)
			}
			r, duplicate, err := noticeRecord(d, now, recent)
			if err != nil {
				diagnostics.record(m, now, d, err)
				r = quarantineRecord(d, now, err, 0)
				if r == nil {
					m.Add("oversized", 1)
					if err := d.Reject(false); err != nil {
						drain(err)
					}
					continue
				}
			}
			if duplicate {
				m.Add("duplicates", 1)
			}
			if r.Topic == live.Alerts && string(r.Key) == unknownOffice {
				m.Add("office_unknown", 1)
			}
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: "source_queue", Value: []byte(q.role)})
			pending++
			m.Set("in_flight", pending)
			write, cancel := context.WithTimeout(pubCtx, 45*time.Second)
			producer.Produce(write, r, func(record *kgo.Record, err error) {
				cancel()
				done <- result{d, record, time.Now().UTC(), err}
			})
		case c := <-done:
			pending--
			m.Set("in_flight", pending)
			if c.err != nil {
				var broker *kerr.Error
				if errors.As(c.err, &broker) {
					m.Set("produce_error", fmt.Sprintf("Kafka %d %s", broker.Code, broker.Message))
				} else {
					m.Set("produce_error", fmt.Sprintf("%T", c.err))
				}
				drain(errProduce)
				continue
			}
			if c.record.Topic == live.Quarantine {
				// Quarantine has no public event or latency receipt.
				m.Add("quarantined", 1)
			} else {
				recent.remember(noticeID(c.record))
				if err := save(c.record, c.at); err != nil {
					drain(errReceipt)
					continue
				}
				m.Add("forwarded", 1)
				m.Set("last_at", c.at)
			}
			if err := c.delivery.Ack(false); err != nil {
				drain(err)
			}
		}
	}
}
