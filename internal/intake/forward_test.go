package intake

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	swob         = "20261217014955.382 https://dd1.weather.gc.ca/ 20261217/WXO-DD/observations/swob-ml/20261217/TEST/2026-12-17-0149-TEST-AUTO-minute-swob.xml"
	swobRoute    = "v02.post.20261217.WXO-DD.observations.swob-ml.20261217.TEST"
	warning      = "20261217014955.382 https://dd2.weather.gc.ca/ 20261217/WXO-DD/alerts/cap/20261217/LAND/01/T_WWCN11_C_CWTO_202612170149_0000000001.cap"
	warningRoute = "v02.post.20261217.WXO-DD.alerts.cap.20261217.LAND.01"
)

type counters map[string]any

func (m counters) Add(k string, v int64) { m[k] = m.Get(k) + float64(v) }
func (m counters) Set(k string, v any)   { m[k] = v }
func (m counters) Get(k string) float64  { v, _ := m[k].(float64); return v }

func TestRoutesAndSourceTime(t *testing.T) {
	recv := time.Date(2026, 12, 17, 1, 50, 0, 0, time.UTC)
	w := newWindow(2)
	for _, tc := range []struct{ route, body, topic, key string }{
		{swobRoute, swob, live.Obs, "TEST"},
		{warningRoute, warning, live.Alerts, "CWTO"},
	} {
		d := amqp.Delivery{Body: []byte(tc.body), RoutingKey: tc.route, Headers: amqp.Table{"sum": []byte("d,900150983cd24fb0d6963f7d28e17f72"), "parts": "1,3,1,0,0"}}
		r, dup, err := noticeRecord(d, recv, w)
		if err != nil || dup || r.Topic != tc.topic || string(r.Key) != tc.key || string(r.Value) != tc.body || r.Timestamp.Format(time.RFC3339Nano) != "2026-12-17T01:49:55.382Z" {
			t.Fatalf("record %+v dup %v err %v", r, dup, err)
		}
		w.remember(noticeID(r))
		d.Redelivered = true
		r, dup, err = noticeRecord(d, recv, w)
		if err != nil || !dup {
			t.Fatalf("redelivery: %+v %v", r, err)
		}
		h := map[string]string{}
		for _, v := range r.Headers {
			h[v.Key] = string(v.Value)
		}
		if h["received_at"] != recv.Format(time.RFC3339Nano) || h["redelivered"] != "true" || h["duplicate"] != "true" || h["version"] != "v02" || h["sum"] == "" || h["relPath"] != strings.Fields(tc.body)[2] {
			t.Fatalf("headers %v", h)
		}
	}
}

func TestRejectOtherProducts(t *testing.T) {
	for _, tc := range []struct{ route, body string }{
		{swobRoute, warning}, {warningRoute, swob},
		{swobRoute, strings.Replace(swob, ".xml", ".grib2", 1)},
		{warningRoute, strings.Replace(warning, "dd2.weather.gc.ca", "example.invalid", 1)},
		{warningRoute, strings.Replace(warning, "alerts/cap", "radar/precip", 1)},
		{warningRoute, strings.Replace(warning, ".cap", ".grib", 1)},
		{warningRoute, strings.Replace(warning, "/LAND/", "/../", 1)},
	} {
		d := amqp.Delivery{Body: []byte(tc.body), RoutingKey: tc.route}
		if _, _, err := noticeRecord(d, time.Now(), newWindow(4)); err == nil {
			t.Fatalf("accepted %v", tc)
		}
	}
}

func TestWindowEviction(t *testing.T) {
	w := newWindow(2)
	a, b, c := [32]byte{1}, [32]byte{2}, [32]byte{3}
	for _, k := range [][32]byte{a, b, b, c} {
		w.remember(k)
	}
	if w.contains(a) || !w.contains(b) || !w.contains(c) || len(w.keys) != 2 {
		t.Fatal("window did not retain last two distinct identities")
	}
}

type fakeAMQP struct {
	steps  []string
	cancel context.CancelFunc
}

func (a *fakeAMQP) Ack(id uint64, multi bool) error {
	if multi {
		return errors.New("unsafe cumulative ACK")
	}
	a.steps = append(a.steps, fmt.Sprintf("ack%d", id))
	if id == 1 {
		a.cancel()
	}
	return nil
}
func (a *fakeAMQP) Reject(id uint64, requeue bool) error {
	a.steps = append(a.steps, fmt.Sprintf("reject%d:%v", id, requeue))
	return nil
}
func (a *fakeAMQP) Nack(uint64, bool, bool) error { return errors.New("unexpected nack") }

type produceFunc func(context.Context, *kgo.Record, func(*kgo.Record, error))

func (f produceFunc) Produce(ctx context.Context, r *kgo.Record, fn func(*kgo.Record, error)) {
	f(ctx, r, fn)
}

// Different partitions can complete in the opposite order to delivery.
func TestOutOfOrderAcks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a := &fakeAMQP{cancel: cancel}
	c := make(chan amqp.Delivery, 3)
	c <- amqp.Delivery{Body: make([]byte, maxQuarantineBody+1), Acknowledger: a, DeliveryTag: 3}
	for i := 1; i <= 2; i++ {
		c <- amqp.Delivery{Body: []byte(swob), RoutingKey: swobRoute, Acknowledger: a, DeliveryTag: uint64(i), Redelivered: i == 2}
	}
	m := counters{}
	var finishFirst func()
	p := produceFunc(func(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
		if finishFirst == nil {
			finishFirst = func() { r.Offset = 1; done(r, nil) }
			return
		}
		r.Offset = 2
		done(r, nil)
		finishFirst()
	})
	save := func(r *kgo.Record, at time.Time) error {
		if at.IsZero() {
			return errors.New("missing callback timestamp")
		}
		a.steps = append(a.steps, fmt.Sprintf("save%d", r.Offset))
		return nil
	}
	err := (feed{role: "obs", limit: inFlight}).forward(ctx, c, p, save, newWindow(2), m)
	expected := []string{"reject3:false", "save2", "ack2", "save1", "ack1"}
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(a.steps, expected) || m.Get("duplicates") != 0 || m.Get("redelivered") != 1 || m.Get("forwarded") != 2 || m.Get("oversized") != 1 {
		t.Fatalf("steps %v, err %v, counters %v", a.steps, err, m)
	}
}

func TestFailedWriteStaysUnacked(t *testing.T) {
	for _, cause := range []string{"producer", "receipt"} {
		t.Run(cause, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			a := &fakeAMQP{cancel: cancel}
			c := make(chan amqp.Delivery, 1)
			c <- amqp.Delivery{Body: []byte(swob), RoutingKey: swobRoute, Acknowledger: a, DeliveryTag: 1}
			p := produceFunc(func(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
				var err error
				if cause == "producer" {
					err = errors.New("injected producer failure")
				}
				done(r, err)
			})
			save := func(*kgo.Record, time.Time) error {
				if cause == "producer" {
					t.Fatal("recorded an unconfirmed write")
				}
				return errors.New("injected receipt failure")
			}
			err := (feed{role: "obs", limit: inFlight}).forward(ctx, c, p, save, newWindow(2), counters{})
			if err == nil || ctx.Err() != nil || len(a.steps) != 0 {
				t.Fatalf("steps %v err %v", a.steps, err)
			}
		})
	}
}

func TestExpiryRejection(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want time.Duration
	}{
		{errors.New("network failure"), maxExpiry},
		{&amqp.Error{Code: 406, Reason: "invalid x-expires"}, 12 * time.Hour},
		{&amqp.Error{Code: 406, Reason: "inequivalent arg 'x-expires'"}, maxExpiry},
	} {
		if v := nextExpiry(maxExpiry, tc.err); v != tc.want {
			t.Fatalf("expiry %v", v)
		}
	}
}

func TestReconnectLogsNoTransportData(t *testing.T) {
	private := "sensitive-placeholder"
	for _, err := range []error{errors.New(private), &amqp.Error{Code: 406, Reason: private}, fmt.Errorf("%s: %w", private, errProduce)} {
		if strings.Contains(failureKind(err), private) {
			t.Fatal("unsafe reconnect reason")
		}
	}
}

func TestNestedSWOBStationIsNoticeOnly(t *testing.T) {
	// Synthetic 8/6/12/7/8/7/8/5/42 path from the sanitized rejection shape.
	const body = "20261217014955.382 https://dd1.weather.gc.ca/ 20261217/WXO-DD/observations/swob-ml/partners/NETWORK/20261217/TEST1/2026-12-17-0149-TEST1-AUTO-minute-swob.xml"
	const route = "v02.post.20261217.WXO-DD.observations.swob-ml.partners.NETWORK.20261217.TEST1"
	if len(body) != 157 || noticeShape([]byte(body)) != "lengths=8/6/12/7/8/7/8/5/42 suffix=.xml" {
		t.Fatalf("fixture size=%d %s", len(body), noticeShape([]byte(body)))
	}
	for _, prefix := range []string{"partners/NETWORK", "NETWORK", "20261217/NETWORK", "partners/NET-7/region_1"} {
		d := amqp.Delivery{Body: []byte(strings.Replace(body, "partners/NETWORK", prefix, 1)), RoutingKey: strings.Replace(route, "partners.NETWORK", strings.ReplaceAll(prefix, "/", "."), 1)}
		r, _, err := noticeRecord(d, time.Now(), newWindow(2))
		if err != nil || r.Topic != live.Obs || string(r.Key) != "TEST1" || string(r.Value) != string(d.Body) {
			t.Fatalf("record=%+v err=%v", r, err)
		}
		if _, err := alertNotice(r); err == nil {
			t.Fatal("observation routed to fetcher")
		}
	}
	for _, invalid := range []string{"..", "partners//Network", "partners/%2e%2e", "a/b/c/d", "partners/x?y"} {
		d := amqp.Delivery{Body: []byte(strings.Replace(body, "partners/NETWORK", invalid, 1)), RoutingKey: route}
		if _, _, err := noticeRecord(d, time.Now(), newWindow(2)); err == nil {
			t.Fatalf("accepted invalid provider path %q", invalid)
		}
	}
}

func TestShutdownDrainsKafkaAndMarksUnknownOffice(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := counters{}
	a := &fakeAMQP{cancel: cancel}
	deliveries := make(chan amqp.Delivery, 3)
	for i := 1; i <= 3; i++ {
		deliveries <- amqp.Delivery{Body: []byte(strings.Replace(warning, "T_WWCN11", "OTHER", 1)), RoutingKey: warningRoute, Acknowledger: a, DeliveryTag: uint64(i)}
	}
	var finishFirst func()
	p := produceFunc(func(pub context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
		if string(r.Key) != unknownOffice {
			t.Fatal("group used as office")
		}
		if finishFirst == nil {
			finishFirst = func() { done(r, pub.Err()) }
			return
		}
		cancel()
		done(r, errors.New("failed Kafka write"))
		finishFirst()
	})
	save := func(*kgo.Record, time.Time) error {
		a.steps = append(a.steps, "save")
		return nil
	}
	err := (feed{role: "obs", limit: inFlight}).forward(ctx, deliveries, p, save, newWindow(2), m)
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(a.steps, []string{"save", "ack1"}) || len(deliveries) != 1 || m.Get("office_unknown") != 2 || m.Get("forwarded") != 1 {
		t.Fatalf("err=%v steps=%v counters=%v", err, a.steps, m)
	}
}

func TestDuplicateOnlyAfterKafkaConfirmation(t *testing.T) {
	w := newWindow(8)
	for idx, tc := range []struct{ fail, duplicate bool }{
		{true, false},  // producer failed
		{false, false}, // redelivery succeeds for the first time
		{false, true},  // an earlier copy is now confirmed
	} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		a := &fakeAMQP{cancel: cancel}
		c := make(chan amqp.Delivery, 1)
		c <- amqp.Delivery{Body: []byte(swob), RoutingKey: swobRoute, Acknowledger: a, DeliveryTag: 1, Redelivered: idx > 0}
		p := produceFunc(func(ctx context.Context, r *kgo.Record, fn func(*kgo.Record, error)) {
			if labHeader(r, "duplicate") != fmt.Sprint(tc.duplicate) || labHeader(r, "redelivered") != fmt.Sprint(idx > 0) {
				t.Fatalf("pass %d wrong flags", idx)
			}
			if tc.fail {
				fn(r, errors.New("Kafka failure"))
			} else {
				fn(r, nil)
			}
		})
		m := counters{}
		err := (feed{role: "obs", limit: 1}).forward(ctx, c, p, func(*kgo.Record, time.Time) error { return nil }, w, m)
		cancel()
		if tc.fail != errors.Is(err, errProduce) || (m.Get("duplicates") == 1) != tc.duplicate || tc.fail != (len(a.steps) == 0) {
			t.Fatalf("pass=%d err=%v counts=%v acks=%v", idx, err, m, a.steps)
		}
	}
}

func TestQuarantineRequiresKafkaConfirmation(t *testing.T) {
	for _, fail := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		a := &fakeAMQP{cancel: cancel}
		c := make(chan amqp.Delivery, 1)
		d := amqp.Delivery{Body: []byte("broken"), RoutingKey: warningRoute, Headers: amqp.Table{"sum": []byte("raw"), "parts": "1,9,1,0,0", "private": "ignore"}, Acknowledger: a, DeliveryTag: 1, Redelivered: true}
		c <- d
		p := produceFunc(func(ctx context.Context, r *kgo.Record, fn func(*kgo.Record, error)) {
			if len(a.steps) != 0 || r.Topic != live.Quarantine || string(r.Value) != "broken" {
				t.Fatal("early ACK or wrong quarantine value")
			}
			for k, v := range map[string]string{"sum": "raw", "parts": "1,9,1,0,0", "attempts": "0", "reason": "field-count", "routing_key": warningRoute, "redelivered": "true", "source_queue": "alerts", "private": ""} {
				if labHeader(r, k) != v {
					t.Fatalf("incorrect quarantine header %s", k)
				}
			}
			if _, err := time.Parse(time.RFC3339Nano, labHeader(r, "received_at")); err != nil {
				t.Fatal(err)
			}
			if fail {
				fn(r, errors.New("Kafka unavailable"))
			} else {
				fn(r, nil)
			}
		})
		m := counters{}
		err := (feed{role: "alerts", limit: 1}).forward(ctx, c, p, func(*kgo.Record, time.Time) error { t.Fatal("quarantine leaked to receipt stream"); return nil }, newWindow(8), m)
		cancel()
		if fail != errors.Is(err, errProduce) || fail != (len(a.steps) == 0) || fail != (m.Get("quarantined") == 0) || m.Get("forwarded") != 0 || m.Get("oversized") != 0 {
			t.Fatalf("fail=%t err=%v counters=%v steps=%v", fail, err, m, a.steps)
		}
	}
}

func TestQuarantinePreservesMalformedHeaders(t *testing.T) {
	d := amqp.Delivery{Headers: amqp.Table{"sum": strings.Repeat("x", 257), "parts": int64(42)}}
	r := quarantineRecord(d, time.Now(), errSumHeader, 0)
	if len(labHeader(r, "sum")) != 257 || labHeader(r, "invalid_header") != "parts" || r.Value == nil {
		t.Fatal("unsupported headers became indistinguishable from valid input")
	}
}
