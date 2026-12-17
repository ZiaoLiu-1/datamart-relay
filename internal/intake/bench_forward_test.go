//go:build relaybench

package intake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The only instrumentation is in the test adapters. Run the real parser,
// bounded forward loop, queue meter, receipt writer and single-message ACK.
type benchProducer struct {
	client    *kgo.Client // nil exclusively for the no-Kafka control
	topic     string
	calls     int
	callbacks []time.Time
	intervals []time.Duration
}

func (p *benchProducer) Produce(ctx context.Context, r *kgo.Record, cb func(*kgo.Record, error)) {
	i := p.calls
	p.calls++
	if r.Topic != live.Obs {
		cb(r, errors.New("benchmark input was not an observation"))
		return
	}
	if p.client == nil {
		r.Offset = int64(i)
		cb(r, nil)
		return
	}
	r.Topic = p.topic
	started := time.Now()
	p.client.Produce(ctx, r, func(written *kgo.Record, err error) {
		at := time.Now()
		// Each callback owns a unique slot. forward waits for completion
		// before closing the run; compare callback times, not poll order.
		p.callbacks[i] = at
		p.intervals[i] = at.Sub(started)
		cb(written, err)
	})
}

type benchAck struct {
	amqp.Acknowledger
	delivered   []time.Time
	intervals   []time.Duration
	first, last time.Time
	count       int
}

func (a *benchAck) Ack(tag uint64, multiple bool) error {
	if multiple || tag == 0 || tag > uint64(len(a.intervals)) || a.intervals[tag-1] != 0 {
		return errors.New("invalid acknowledgement")
	}
	if err := a.Acknowledger.Ack(tag, false); err != nil {
		return err
	}
	at := time.Now()
	if a.count == 0 {
		a.first = at
	}
	a.last = at
	a.count++
	a.intervals[tag-1] = at.Sub(a.delivered[tag-1])
	return nil
}

func benchQuantiles(result map[string]any, kind string, ds []time.Duration) {
	slices.Sort(ds)
	for _, p := range []int{50, 95, 99} {
		result[fmt.Sprintf("%s_p%d_ms", kind, p)] = float64(ds[(len(ds)*p-1)/100]) / 1e6
	}
}

// Publisher confirms are pipelined and all checked before the first
// delivery. This connection is closed before measuring the consumer.
func benchFill(ctx context.Context, name string, input []benchMessage) error {
	conn, err := amqp.Dial("amqp://127.0.0.1:15673/")
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if _, err = ch.QueueDeclare(name, true, false, false, false, amqp.Table{"x-expires": int32(3600000)}); err != nil {
		return err
	}
	if err = ch.ExchangeDeclare(name, "topic", false, true, false, false, nil); err != nil {
		return err
	}
	if err = ch.QueueBind(name, "v02.post.*.WXO-DD.observations.swob-ml.#", name, false, nil); err != nil {
		return err
	}
	if err = ch.Confirm(false); err != nil {
		return err
	}
	headers := amqp.Table{"sum": "d,900150983cd24fb0d6963f7d28e17f72", "parts": "1,3,1,0,0"}
	confirm := func(d *amqp.DeferredConfirmation) error {
		ok, err := d.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("input publication not confirmed")
		}
		return nil
	}
	var pending [512]*amqp.DeferredConfirmation
	for i, msg := range input {
		slot := i % len(pending)
		if d := pending[slot]; d != nil {
			if err := confirm(d); err != nil {
				return err
			}
		}
		delivery := amqp.Publishing{Headers: headers, DeliveryMode: amqp.Persistent, Body: msg.body}
		route := "v02.post.20261217.WXO-DD.observations.swob-ml.20261217." + msg.key
		pending[slot], err = ch.PublishWithDeferredConfirmWithContext(ctx, name, route, true, false, delivery)
		if err != nil {
			return err
		}
	}
	for _, d := range pending {
		if d != nil {
			if err := confirm(d); err != nil {
				return err
			}
		}
	}
	state, err := ch.QueueInspect(name)
	if err != nil {
		return err
	}
	if state.Messages != len(input) || state.Consumers != 0 {
		return fmt.Errorf("prefill ready=%d consumers=%d", state.Messages, state.Consumers)
	}
	return nil
}

func benchPhase(ctx context.Context, run, kind string) error {
	dir := os.Getenv("BENCH_OUT")
	label := run
	if kind == "end" {
		label = ""
	}
	if err := os.WriteFile(filepath.Join(dir, "phase"), []byte(label), 0600); err != nil {
		return err
	}
	until := time.Now().Add(20 * time.Second)
	for time.Now().Before(until) {
		data, err := os.ReadFile(filepath.Join(dir, "resources.csv"))
		if err != nil {
			return err
		}
		ok := true
		for _, service := range []string{"k1", "k2", "k3", "queue"} {
			if !bytes.Contains(data, []byte(","+run+","+service+","+kind+",")) {
				ok = false
				break
			}
		}
		if ok {
			return nil
		}
		if err = wait(ctx, 40*time.Millisecond); err != nil {
			return err
		}
	}
	return errors.New("resource sampler did not acknowledge phase")
}

func benchDrain(ctx context.Context, client *kgo.Client, topic string, q feed, input []benchMessage, run string) (map[string]any, error) {
	n := len(input)
	if err := benchFill(ctx, topic, input); err != nil {
		return nil, err
	}
	p := &benchProducer{client: client, topic: topic, callbacks: make([]time.Time, n), intervals: make([]time.Duration, n)}
	a := &benchAck{delivered: make([]time.Time, n), intervals: make([]time.Duration, n)}
	data := make(chan amqp.Delivery)
	meter := queueMeter{meter: live.NewMeter("bridge"), role: "obs"}
	recent := newWindow(65536)
	if run != "" {
		if err := benchPhase(ctx, run, "start"); err != nil {
			return nil, err
		}
	}

	// Start from a full durable queue, including the AMQP connection,
	// channel and QoS handshake. The Kafka producer has been warmed up.
	start := time.Now()
	conn, err := amqp.Dial("amqp://127.0.0.1:15673/")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	defer ch.Close()
	a.Acknowledger = ch
	defer ch.QueueDelete(topic, false, false, false)
	if err = ch.Qos(q.prefetch, 0, false); err != nil {
		return nil, err
	}
	deliveries, err := ch.Consume(topic, "bench", false, true, false, false, nil)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		defer close(data)
		for i := 0; i < n; i++ {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-deliveries:
				at := time.Now()
				if !ok || d.DeliveryTag != uint64(i+1) || d.Redelivered {
					return
				}
				a.delivered[i] = at
				d.Acknowledger = a
				select {
				case <-ctx.Done():
					return
				case data <- d:
				}
			}
		}
	}()
	err = q.forward(ctx, data, p, live.Ack, recent, meter)
	if !errors.Is(err, errClosed) || p.calls != n || a.count != n {
		return nil, fmt.Errorf("produced=%d acked=%d expected=%d: %w", p.calls, a.count, n, err)
	}
	if err = ch.Cancel("bench", false); err != nil {
		return nil, err
	}
	// Synchronous RPC on this same channel follows every basic.ack frame.
	state, err := ch.QueueInspect(topic)
	fenced := time.Now()
	if err != nil {
		return nil, err
	}
	if state.Messages != 0 || state.Consumers != 0 {
		return nil, errors.New("AMQP queue did not drain")
	}
	if run != "" {
		if err := benchPhase(ctx, run, "end"); err != nil {
			return nil, err
		}
	}
	res := map[string]any{
		"rows": n, "body_bytes": len(input[0].body), "ack_count": a.count,
		"ready_before": n, "ready_after": state.Messages, "started_utc": start.UTC().Format(time.RFC3339Nano),
		"amqp_msg_s": float64(n-1) / a.last.Sub(a.first).Seconds(),
		"drain_s":    a.last.Sub(start).Seconds(), "fenced_s": fenced.Sub(start).Seconds(),
	}
	first, last := a.first, a.last
	if client != nil {
		first = slices.MinFunc(p.callbacks, time.Time.Compare)
		last = slices.MaxFunc(p.callbacks, time.Time.Compare)
		if first.IsZero() || last.After(a.last) {
			return nil, errors.New("inconsistent Kafka callback time")
		}
		benchQuantiles(res, "kafka", p.intervals)
	}
	benchQuantiles(res, "bridge", a.intervals)
	elapsed := last.Sub(first).Seconds()
	if elapsed <= 0 {
		return nil, errors.New("empty acknowledgement interval")
	}
	rate := float64(n-1) / elapsed
	res["elapsed_s"] = elapsed
	res["msg_s"] = rate
	res["MB_s"] = rate * float64(len(input[0].body)) / 1e6
	return res, nil
}

func TestLocalBridgeMatrix(t *testing.T) {
	dir := os.Getenv("BENCH_OUT")
	if dir == "" {
		t.Skip("run scripts/bench.sh")
	}
	if os.Getenv("RELAY_TEST_BROKERS") != "127.0.0.1:19092" || os.Getenv("KAFKA_BOOTSTRAP") != "" || os.Getenv("KAFKA_SECRET") != "" || os.Getenv("KAFKA_KEY") != "" {
		t.Fatal("loopback only")
	}
	// The launcher owns the temporary directory until this single-case
	// process exits, including the last background heartbeat.
	if files, err := os.ReadDir(os.Getenv("RELAY_DATA")); err != nil || len(files) != 0 {
		t.Fatal("expected a fresh receipt directory")
	}
	mode := os.Getenv("BENCH_MODE")
	limit, _ := strconv.Atoi(os.Getenv("BENCH_LIMIT"))
	linger, _ := strconv.Atoi(os.Getenv("BENCH_LINGER"))
	round, _ := strconv.Atoi(os.Getenv("BENCH_ROUND"))
	if (mode != "kafka" && mode != "noop") || (limit != 16 && limit != 128 && limit != 512) || (linger != 0 && linger != 10) || (mode == "noop" && linger != 0) || round < 1 || round > 3 {
		t.Fatal("invalid bench case")
	}
	run := fmt.Sprintf("r%d-%s-%d-%d", round, mode, limit, linger)
	name := fmt.Sprintf("relaybench-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	n := benchCount
	if os.Getenv("BENCH_SMOKE") == "1" {
		n = 8192
	}
	input := benchInput(n)
	digest := sha256.New()
	for _, r := range input {
		if len(r.body) != len(input[0].body) {
			t.Fatal("variable length")
		}
		digest.Write(r.body)
	}
	q := feeds(false)[1]
	q.prefetch, q.limit = limit, limit
	var client *kgo.Client
	if mode == "kafka" {
		for _, topic := range []string{name + "-warm", name} {
			cleanup, err := benchTopic(ctx, topic)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := cleanup(); err != nil {
					t.Error(err)
				}
			})
		}
		var err error
		client, err = live.New(kgo.Dialer(benchDial), kgo.MaxBufferedRecords(limit), kgo.ProducerLinger(time.Duration(linger)*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
	}
	if _, err := benchDrain(ctx, client, name+"-warm", q, input[:benchWarm], ""); err != nil {
		t.Fatal("warmup", err)
	}
	stats, err := benchDrain(ctx, client, name, q, input, run)
	if err != nil {
		t.Fatal("measurement", err)
	}
	if client != nil {
		matched, missing, duplicates, unexpected, err := benchCheck(ctx, name, input)
		if err != nil {
			t.Fatal(err)
		}
		stats["matched"], stats["missing"], stats["duplicates"], stats["unexpected"] = matched, missing, duplicates, unexpected
	}
	stats["run_id"], stats["mode"], stats["limit"], stats["linger_ms"], stats["round"] = run, mode, limit, linger, round
	stats["input_sha256"] = fmt.Sprintf("%x", digest.Sum(nil))
	b, err := json.Marshal(stats)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("BENCH_RESULT %s\n", b)
	if client != nil && (stats["matched"] != n || stats["missing"] != 0 || stats["duplicates"] != 0 || stats["unexpected"] != 0) {
		t.Fatal("Kafka verification failed")
	}
}
