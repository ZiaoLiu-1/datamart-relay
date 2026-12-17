package intake

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

type feed struct {
	role, name, binding string
	prefetch, limit     int
	producer            asyncProducer
	extra               amqp.Table
}

func feeds(overlap bool) []feed {
	var qs []feed
	if overlap {
		qs = append(qs, feed{role: "legacy", name: queueName, prefetch: 128, limit: 128})
	}
	return append(qs,
		feed{role: "alerts", name: "q_anonymous.datamart-relay.alerts.ziaoliu", binding: source.Binding, prefetch: 16, limit: 16},
		feed{role: "obs", name: "q_anonymous.datamart-relay.obs.ziaoliu", binding: source.ObservationBinding, prefetch: 128, limit: inFlight},
	)
}

type relay struct {
	m         meter
	recent    *window
	save      func(*kgo.Record, time.Time) error
	exchange  string
	queues    []feed
	mu        sync.Mutex
	connected map[string]bool
}

var counterNames = []string{"received", "forwarded", "redelivered", "duplicates", "quarantined", "oversized", "drain_timeouts", "office_unknown"}

func (b *relay) init() {
	for _, k := range counterNames {
		b.m.Add(k, 0)
	}
	b.connected = make(map[string]bool)
	for _, q := range b.queues {
		prefix := q.role + "_"
		for _, k := range counterNames {
			b.m.Add(prefix+k, 0)
		}
		b.m.Set(prefix+"queue_name", q.name)
		b.m.Set(prefix+"prefetch", q.prefetch)
		b.m.Set(prefix+"in_flight_limit", q.limit)
		b.m.Set(prefix+"connected", false)
		b.m.Set(prefix+"in_flight", 0)
		if q.role == "legacy" {
			b.m.Set(prefix+"queue_expires_ms", b.m.Get("queue_expires_ms"))
			b.m.Set("overlap_started_at", time.Now().UTC())
			b.m.Add("overlap_alerts_forwarded", 0)
			b.m.Add("overlap_obs_forwarded", 0)
		}
	}
}

func (b *relay) online(role string, connected bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.connected[role] = connected
	b.m.Set(role+"_connected", connected)
	b.m.Set("connected", b.connected["alerts"] && b.connected["obs"])
}

// Keep the previous aggregate counters while providing independent queue
// counters. A single shared meter serializes updates to the persisted view.
type queueMeter struct {
	meter
	role    string
	overlap bool
}

func (m queueMeter) Add(k string, n int64) {
	m.meter.Add(m.role+"_"+k, n)
	m.meter.Add(k, n)
	if k == "forwarded" && m.overlap && m.role != "legacy" && m.Get("legacy_retired") == 0 {
		m.meter.Add("overlap_"+m.role+"_forwarded", n)
	}
}

func (m queueMeter) Set(k string, value any) {
	m.meter.Set(m.role+"_"+k, value)
	if k == "last_at" || k == "produce_error" {
		m.meter.Set(k, value)
	}
}

// During a migration, start consuming the previously bound queue first.
// Retrying a failed channel does not disconnect the other workers.
func (b *relay) serve(ctx context.Context, conn *amqp.Connection) error {
	ctx, cancel := context.WithCancel(ctx)
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	for _, q := range b.queues {
		if q.role == "legacy" && b.m.Get("legacy_retired") == 1 {
			continue
		}
		started := make(chan struct{})
		workers.Go(func() {
			var once sync.Once
			ready := func() { once.Do(func() { close(started) }) }
			backoff := time.Second
			for ctx.Err() == nil && !conn.IsClosed() {
				start := time.Now()
				err := b.channel(ctx, conn, q, ready)
				ready()
				if err == nil || ctx.Err() != nil || conn.IsClosed() {
					return
				}
				log.Printf("%s channel interrupted (%s)", q.role, failureKind(err))
				b.m.Add(q.role+"_reconnects", 1)
				if time.Since(start) > time.Minute {
					backoff = time.Second
				}
				if wait(ctx, backoff) != nil {
					return
				}
				backoff = min(time.Minute, backoff*2)
			}
		})
		if q.role == "legacy" {
			select {
			case <-started:
			case <-ctx.Done():
				return ctx.Err()
			case <-closed:
				return errClosed
			}
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-closed:
		return errClosed
	}
}

func (b *relay) channel(ctx context.Context, conn *amqp.Connection, q feed, ready func()) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	m := queueMeter{b.m, q.role, len(b.queues) == 3}
	var state amqp.Queue
	if q.role == "legacy" {
		// Passive only. A restart cannot recreate the retired queue even
		// if the process died after deletion and before the next flush.
		state, err = ch.QueueInspect(q.name)
		var failure *amqp.Error
		if errors.As(err, &failure) && failure.Code == 404 {
			b.m.Set("legacy_absent_at", time.Now().UTC())
			b.m.Set("legacy_retired", 1)
			return nil
		}
	} else {
		expiry := time.Duration(m.Get(q.role+"_requested_expires_ms")) * time.Millisecond
		if expiry == 0 {
			expiry = time.Duration(m.Get(q.role+"_queue_expires_ms")) * time.Millisecond
		}
		if expiry < 5*time.Minute || expiry > maxExpiry {
			expiry = maxExpiry
		}
		args := amqp.Table{"x-expires": int32(expiry.Milliseconds())}
		for k, v := range q.extra {
			args[k] = v
		}
		state, err = ch.QueueDeclare(q.name, true, false, false, false, args)
		if err != nil {
			m.Set("requested_expires_ms", nextExpiry(expiry, err).Milliseconds())
			return err
		}
		m.Set("requested_expires_ms", expiry.Milliseconds())
		m.Set("queue_expires_ms", expiry.Milliseconds())
		err = ch.QueueBind(q.name, q.binding, b.exchange, false, nil)
	}
	if err != nil {
		return err
	}
	m.Set("backlog_at_declare", state.Messages)
	m.Set("declared_at", time.Now().UTC())
	if err := ch.Qos(q.prefetch, 0, false); err != nil {
		return err
	}
	consumer := "datamart-relay-" + q.role
	ds, err := ch.Consume(q.name, consumer, false, true, false, false, nil)
	if err != nil {
		return err
	}
	m.Set("in_flight", 0)
	b.online(q.role, true)
	defer b.online(q.role, false)
	ready()
	m.Set("produce_error", nil)
	log.Printf("%s subscribed backlog=%d prefetch=%d in_flight_limit=%d", q.role, state.Messages, q.prefetch, q.limit)
	forward := func(ctx context.Context) error {
		return q.forward(ctx, ds, q.producer, b.save, b.recent, m)
	}
	if q.role == "legacy" {
		return b.migrate(ctx, ch, q.name, consumer, forward)
	}
	return forward(ctx)
}
