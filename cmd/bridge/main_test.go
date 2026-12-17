package main

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const fixture = `<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
    <identifier>m</identifier><sender>stations@example.invalid</sender>
    <sent>2026-01-01T12:00:00Z</sent><status>Test</status>
    <scope>Public</scope><msgType>Alert</msgType><info><language>en-CA</language></info>
</alert>`

type testFlow struct {
	t     *testing.T
	steps []string
	fail  string
}

func (f *testFlow) step(name string) error {
	f.steps = append(f.steps, name)
	if name == f.fail {
		return errors.New("injected failure")
	}
	return nil
}
func (f *testFlow) Ack(tag uint64, multiple bool) error {
	if tag != 9 || multiple {
		f.t.Fatal("ack must select just this delivery")
	}
	return f.step("ack")
}
func (f *testFlow) Nack(uint64, bool, bool) error { f.t.Fatal("unexpected nack"); return nil }
func (f *testFlow) Reject(uint64, bool) error     { f.t.Fatal("unexpected reject"); return nil }
func (f *testFlow) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	if len(records) != 1 {
		f.t.Fatal("expected a single record")
	}
	rec := records[0]
	rec.Offset = 123
	if rec.Topic == capTopic {
		if string(rec.Value) != fixture {
			f.t.Fatal("source bytes must be unchanged")
		}
		if len(rec.Headers) != 2 || string(rec.Headers[0].Value) != "123" {
			f.t.Fatal("missing notice link")
		}
		rec.Offset = 456
	}
	return kgo.ProduceResults{{Record: rec, Err: f.step(rec.Topic)}}
}
func (f *testFlow) download(ctx context.Context, n source.Notice) ([]byte, error) {
	err := f.step("download")
	if f.fail == "malformed" {
		return []byte("invalid"), nil
	}
	return []byte(fixture), err
}

func TestAckOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		want []string
	}{
		{noticeTopic, []string{noticeTopic}},
		{"download", []string{noticeTopic, "download"}},
		{"malformed", []string{noticeTopic, "download"}},
		{capTopic, []string{noticeTopic, "download", capTopic}},
		{"ack", []string{noticeTopic, "download", capTopic, "ack"}},
		{"", []string{noticeTopic, "download", capTopic, "ack"}},
	} {
		t.Run("fail_"+tc.name, func(t *testing.T) {
			f := &testFlow{t: t, fail: tc.name}
			d := amqp.Delivery{
				DeliveryTag: 9, Acknowledger: f,
				Body: []byte("20260101120000.074 https://dd.weather.gc.ca /20260101/WXO-DD/alerts/cap/20260101/CWTO/12/T_WWCN11_C_CWTO_202601011200_0000000001.cap"),
			}
			r, err := capture(context.Background(), f, d, f.download)
			if (err == nil) != (tc.name == "") {
				t.Fatalf("unexpected result: %v", err)
			}
			if !reflect.DeepEqual(f.steps, tc.want) {
				t.Fatalf("steps %v, expected %v", f.steps, tc.want)
			}
			if err == nil && (r.CAPOffset != 456 || r.NoticeOffset != 123 || r.CAPBytes != len(fixture) || r.Readback) {
				t.Fatalf("bad receipt: %+v", r)
			}
		})
	}
}

func TestChecksumHeaders(t *testing.T) {
	for _, v := range []any{"d,abc", []byte("d,abc")} {
		sum, err := header(amqp.Table{"sum": v}, "sum")
		if err != nil || sum != "d,abc" {
			t.Fatalf("unexpected header %q %v", sum, err)
		}
	}
	if _, err := header(amqp.Table{"sum": 42}, "sum"); err == nil {
		t.Fatal("bad digest header ignored")
	}
}
