package intake

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Opt in with both loopback endpoints. Tests own a unique exchange, queues
// and Kafka topics. No credentials or upstream URLs are embedded or logged.
type queueLab struct {
	conn   *amqp.Connection
	t      *testing.T
	ctx    context.Context
	addr   string
	ch     *amqp.Channel
	admin  *kadm.Client
	topics map[string]string
	b      *relay
	m      *labMeter
	pause  chan struct{}
}

type labMeter struct {
	mu   sync.Mutex
	vals counters
}

func (m *labMeter) Add(k string, n int64) { m.mu.Lock(); defer m.mu.Unlock(); m.vals.Add(k, n) }
func (m *labMeter) Set(k string, v any)   { m.mu.Lock(); defer m.mu.Unlock(); m.vals.Set(k, v) }
func (m *labMeter) value(k string) any    { m.mu.Lock(); defer m.mu.Unlock(); return m.vals[k] }
func (m *labMeter) Get(k string) float64 {
	switch n := m.value(k).(type) {
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case float64:
		return n
	}
	return 0
}

func newQueueLab(t *testing.T, overlap bool) *queueLab {
	t.Helper()
	addr := os.Getenv("RELAY_TEST_AMQP")
	brokers := os.Getenv("RELAY_TEST_BROKERS")
	if addr == "" || brokers == "" || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Skip("loopback RabbitMQ and Kafka only")
	}
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "amqp" || u.Hostname() != "127.0.0.1" {
		t.Fatal("loopback AMQP required")
	}
	for _, broker := range strings.Split(brokers, ",") {
		if !strings.HasPrefix(broker, "127.0.0.1:") {
			t.Fatal("loopback Kafka required")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	t.Cleanup(cancel)
	conn, err := amqp.Dial(addr)
	if err != nil {
		t.Fatal("cannot dial loopback RabbitMQ")
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.Confirm(false); err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("intake-%d", time.Now().UnixNano())
	if err = ch.ExchangeDeclare(prefix, "topic", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ch.ExchangeDelete(prefix, false, false) })
	admin, err := live.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	m := &labMeter{vals: counters{}}
	b := &relay{m: m, exchange: prefix, queues: feeds(overlap), recent: newWindow(1024), save: func(*kgo.Record, time.Time) error { return nil }}
	l := &queueLab{conn: conn, t: t, ctx: ctx, addr: addr, ch: ch, b: b, m: m, admin: kadm.NewClient(admin), topics: map[string]string{}, pause: make(chan struct{})}
	if overlap {
		close(l.pause)
	}
	for _, name := range []string{live.Obs, live.Alerts, live.Quarantine} {
		topic := prefix + "-" + name
		if _, err = l.admin.CreateTopic(ctx, 1, 3, nil, topic); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			d, c := context.WithTimeout(context.Background(), 5*time.Second)
			defer c()
			l.admin.DeleteTopic(d, topic)
		})
		l.topics[name] = topic
	}
	for i := range b.queues {
		q := &b.queues[i]
		q.name = prefix + "-" + q.role
		if q.role == "obs" && !overlap {
			q.limit, q.prefetch = 1, 1
			q.extra = amqp.Table{"x-max-length": int32(4)}
		}
		if q.role == "legacy" {
			if _, err := ch.QueueDeclare(q.name, true, false, false, false, amqp.Table{"x-expires": int32(maxExpiry.Milliseconds())}); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{source.Binding, source.ObservationBinding} {
				if err := ch.QueueBind(q.name, key, prefix, false, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		t.Cleanup(func() { ch.QueueDelete(q.name, false, false, false) })
		p, err := live.New(kgo.MaxBufferedRecords(q.limit), kgo.ProducerLinger(10*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		q.producer = produceFunc(func(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
			original := r.Topic
			r.Topic = l.topics[original]
			p.Produce(ctx, r, func(record *kgo.Record, err error) {
				// Deliberately hold a real Kafka completion on the observation
				// producer. The alert worker must remain independent.
				if q.role == "obs" {
					select {
					case <-l.pause:
					case <-ctx.Done():
						err = ctx.Err()
					}
				}
				record.Topic = original
				done(record, err)
			})
		})
	}
	b.init()
	return l
}

func (l *queueLab) until(what string, ok func() bool) {
	l.t.Helper()
	for !ok() {
		select {
		case <-l.ctx.Done():
			l.t.Fatalf("timeout waiting for %s", what)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (l *queueLab) start() func() {
	l.t.Helper()
	// This is the single connection owned by the bridge, separate from
	// the test publisher. A restart creates a fresh notification window.
	c, err := amqp.Dial(l.addr)
	if err != nil {
		l.t.Fatal("cannot dial loopback RabbitMQ")
	}
	ctx, cancel := context.WithCancel(l.ctx)
	stopped := make(chan error, 1)
	l.b.recent = newWindow(1024)
	go func() { stopped <- l.b.serve(ctx, c) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-stopped; !errors.Is(err, context.Canceled) {
			l.t.Errorf("bridge stopped: %v", err)
		}
		c.Close()
	})
	l.t.Cleanup(stop)
	l.until("both consumers", func() bool { return l.m.value("connected") == true })
	return stop
}

func (l *queueLab) publish(route string, body []byte) {
	l.t.Helper()
	sent, err := l.ch.PublishWithDeferredConfirmWithContext(l.ctx, l.b.exchange, route, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, Body: body,
		Headers: amqp.Table{"sum": "d,900150983cd24fb0d6963f7d28e17f72", "parts": "1,3,1,0,0"},
	})
	if err != nil {
		l.t.Fatal(err)
	}
	if ok, err := sent.WaitContext(l.ctx); err != nil || !ok {
		l.t.Fatal("RabbitMQ did not confirm test publication")
	}
}

func (l *queueLab) records(topic string, want int) []*kgo.Record {
	l.t.Helper()
	name := l.topics[topic]
	end, err := l.admin.ListEndOffsets(l.ctx, name)
	if err != nil {
		l.t.Fatal(err)
	}
	if n := end[name][0].Offset; n != int64(want) {
		l.t.Fatalf("Kafka %s end=%d, want %d", topic, n, want)
	}
	reader, err := live.New(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{name: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		l.t.Fatal(err)
	}
	defer reader.Close()
	var rows []*kgo.Record
	for len(rows) < want {
		f := reader.PollRecords(l.ctx, want)
		if err := f.Err(); err != nil {
			l.t.Fatal(err)
		}
		rows = append(rows, f.Records()...)
	}
	return rows
}

func labHeader(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestRabbitKafkaIsolatedBacklog(t *testing.T) {
	l := newQueueLab(t, false)
	defer func() {
		select {
		case <-l.pause:
		default:
			close(l.pause)
		}
	}()
	stopEmpty := l.start()
	stopEmpty()
	var alerts, obs []string
	for i := 0; i < 12; i++ {
		body := strings.Replace(swob, "AUTO", fmt.Sprintf("A%02d", i), 1)
		l.publish(swobRoute, []byte(body))
		obs = append(obs, body)
		if i%4 == 0 {
			b := strings.Replace(warning, "0000000001", fmt.Sprintf("%010d", i), 1)
			alerts = append(alerts, b)
			l.publish(warningRoute, []byte(b))
		}
	}
	for _, q := range l.b.queues {
		want := 3
		if q.role == "obs" {
			want = 4
		}
		state, err := l.ch.QueueInspect(q.name)
		if err != nil || state.Messages != want || state.Consumers != 0 {
			t.Fatalf("offline queue %s %+v %v", q.role, state, err)
		}
	}
	stop := l.start()
	l.until("three alerts with observation writes blocked", func() bool { return l.m.Get("alerts_forwarded") == 3 && l.m.Get("obs_in_flight") == 1 })
	if l.m.Get("obs_forwarded") != 0 || l.m.Get("alerts_backlog_at_declare") != 3 || l.m.Get("obs_backlog_at_declare") != 4 {
		t.Fatal("isolation failed")
	}
	for i, r := range l.records(live.Alerts, 3) {
		if string(r.Value) != alerts[i] || labHeader(r, "source_queue") != "alerts" {
			t.Fatal("missing alert")
		}
	}
	// A fresh alert-channel delivery must pass even when the observation
	// channel is already at its maximum outstanding credit.
	bad := bytes.Repeat([]byte{0xff}, 64<<10)
	l.publish(warningRoute, bad)
	l.until("quarantine with observations blocked", func() bool { return l.m.Get("alerts_quarantined") == 1 })
	close(l.pause)
	l.until("remaining observations", func() bool { return l.m.Get("obs_forwarded") == 4 })
	for i, r := range l.records(live.Obs, 4) {
		if string(r.Value) != obs[8+i] || labHeader(r, "source_queue") != "obs" {
			t.Fatal("observation overflow did not retain tail")
		}
	}
	l.publish(swobRoute, append(bad, 0))
	l.until("quarantine and oversize", func() bool { return l.m.Get("alerts_quarantined") == 1 && l.m.Get("obs_oversized") == 1 })
	stop()
	r := l.records(live.Quarantine, 1)[0]
	if !bytes.Equal(bad, r.Value) || labHeader(r, "reason") != "body-size" || labHeader(r, "source_queue") != "alerts" || labHeader(r, "routing_key") != warningRoute || labHeader(r, "attempts") != "0" {
		t.Fatal("quarantine damaged")
	}
	for _, q := range l.b.queues {
		state, err := l.ch.QueueInspect(q.name)
		if err != nil || state.Messages != 0 {
			t.Fatalf("pending deliveries %s %+v %v", q.role, state, err)
		}
	}
	t.Log("one bridge connection, offline alerts=3 obs=12, declared backlog alerts=3 obs=4, Kafka alerts=3 while obs in-flight=1 forwarded=0, then Kafka obs=4 newest, quarantine=1 (64 KiB intact), oversize=1, both queues empty")
}

func TestRabbitKafkaQueueMigration(t *testing.T) {
	l := newQueueLab(t, true)
	l.publish(swobRoute, []byte(swob))
	stop := l.start()
	l.publish(swobRoute, []byte(swob))
	l.until("old observation binding removed", func() bool { return l.m.value("legacy_obs_unbound_at") != nil && l.m.Get("legacy_forwarded") == 2 })
	if l.m.Get("legacy_retired") != 0 || l.m.Get("legacy_forwarded") != 2 {
		t.Fatal("legacy retired before real alert confirmation or backlog not drained")
	}
	l.publish(warningRoute, []byte(warning))
	l.until("legacy conditional deletion", func() bool { return l.m.Get("legacy_retired") == 1 })
	stop()
	if l.m.Get("legacy_backlog_at_declare") != 1 || l.m.Get("legacy_forwarded") != 3 || l.m.Get("legacy_in_flight") != 0 || l.m.value("legacy_drained_at") == nil || l.m.value("legacy_deleted_at") == nil {
		t.Fatal("legacy drain evidence missing")
	}
	restarted := l.start()
	restarted()
	c, err := l.conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.QueueInspect(l.b.queues[0].name)
	var e *amqp.Error
	if !errors.As(err, &e) || e.Code != 404 {
		t.Fatal("legacy queue recreated")
	}
	for topic, want := range map[string][]string{live.Alerts: {"alerts", "legacy"}, live.Obs: {"legacy", "legacy", "obs"}} {
		var got []string
		for _, r := range l.records(topic, len(want)) {
			got = append(got, labHeader(r, "source_queue"))
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("overlap sources %s %v", topic, got)
		}
	}
	t.Log("legacy backlog=1, observation binding removed before sparse alert arrived, overlap alerts=2 obs=2, legacy forwarded=3 in-flight=0, conditional delete confirmed absent on restart")
}

func TestRabbitKafkaRedeliveryAfterFailedWrite(t *testing.T) {
	l := newQueueLab(t, false)
	close(l.pause)
	// Inject one failed completion on each Kafka destination, then leave
	// delivery, reconnect, broker redelivery and the retry to real clients.
	for i := range l.b.queues {
		q := &l.b.queues[i]
		if q.role != "alerts" {
			continue
		}
		producer := q.producer
		failed := map[string]bool{}
		q.producer = produceFunc(func(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
			if !failed[r.Topic] {
				failed[r.Topic] = true
				done(r, errors.New("synthetic producer failure"))
				return
			}
			producer.Produce(ctx, r, done)
		})
	}
	stop := l.start()
	l.publish(warningRoute, []byte(warning))
	l.until("redelivery after normal failure", func() bool { return l.m.Get("alerts_forwarded") == 1 })
	l.publish(warningRoute, []byte(warning))
	l.until("second confirmed copy", func() bool { return l.m.Get("alerts_forwarded") == 2 })
	l.publish(warningRoute, []byte("malformed"))
	l.until("redelivery after quarantine failure", func() bool { return l.m.Get("alerts_quarantined") == 1 })
	stop()
	rows := l.records(live.Alerts, 2)
	if labHeader(rows[0], "redelivered") != "true" || labHeader(rows[0], "duplicate") != "false" || labHeader(rows[1], "redelivered") != "false" || labHeader(rows[1], "duplicate") != "true" {
		t.Fatal("duplicate and redelivery conflated")
	}
	q := l.records(live.Quarantine, 1)[0]
	if labHeader(q, "redelivered") != "true" || string(q.Value) != "malformed" || l.m.Get("alerts_redelivered") != 2 || l.m.Get("alerts_duplicates") != 1 || l.m.Get("obs_reconnects") != 0 {
		t.Fatal("unexpected quarantine, duplicate or reconnect counts")
	}
	t.Log("injected first producer failure on each destination; RabbitMQ redelivered 2, Kafka confirmed alerts=2, quarantine=1, duplicate flags false/true, observation channel reconnects=0")
}
