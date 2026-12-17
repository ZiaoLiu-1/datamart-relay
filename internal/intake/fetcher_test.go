package intake

import (
	"context"
	"crypto/sha512"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const testCAP = `<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2"><identifier>fixture</identifier><sender>station@example.invalid</sender><sent>2026-12-17T01:49:00Z</sent><msgType>Alert</msgType><status>Test</status><scope>Public</scope><info><language>en-CA</language></info></alert>`

func warningRecord(t *testing.T) *kgo.Record {
	t.Helper()
	d := amqp.Delivery{RoutingKey: warningRoute, Body: []byte(warning), Headers: amqp.Table{"sum": fmt.Sprintf("s,%x", sha512.Sum512([]byte(testCAP))), "parts": fmt.Sprintf("1,%d,1,0,0", len(testCAP))}}
	r, _, err := noticeRecord(d, time.Now(), newWindow(1))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type sink struct {
	output    []*kgo.Record
	committed []*kgo.Record
	writeErr  error
}

func (p *sink) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	p.output = append(p.output, rs...)
	return kgo.ProduceResults{{Record: rs[0], Err: p.writeErr}}
}
func (p *sink) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	p.committed = append(p.committed, rs...)
	return nil
}

func fakeDownloader(t *testing.T) (*downloader, *[]time.Time) {
	t.Helper()
	var starts []time.Time
	now := time.Date(2026, 12, 17, 1, 50, 0, 0, time.UTC)
	d := newDownloader(counters{})
	d.now = func() time.Time { return now }
	d.next = now.Add(cooldown)
	d.pause = func(ctx context.Context, delay time.Duration) error {
		now = now.Add(max(0, delay))
		return ctx.Err()
	}
	d.get = func(ctx context.Context, n source.Notice) ([]byte, error) {
		starts = append(starts, now)
		now = now.Add(130 * time.Millisecond)
		return []byte(testCAP), nil
	}
	return d, &starts
}

func TestSerialGateAndDedup(t *testing.T) {
	ctx := context.Background()
	d, starts := fakeDownloader(t)
	initial := d.now()
	p := &sink{}
	r := warningRecord(t)
	for i := 0; i < 2; i++ {
		if err := d.handle(ctx, p, r); err != nil {
			t.Fatal(err)
		}
	}
	other := warningRecord(t)
	other.Value = []byte(strings.Replace(warning, "0000000001", "0000000002", 1))
	if err := d.handle(ctx, p, other); err != nil {
		t.Fatal(err)
	}
	if len(*starts) != 2 || (*starts)[0].Sub(initial) < cooldown || (*starts)[1].Sub((*starts)[0]) < cooldown ||
		d.m.Get("min_interval_ms") < 2100 || d.m.Get("downloads") != 2 || d.m.Get("verified") != 2 || d.m.Get("duplicates") != 1 ||
		len(p.output) != 2 || len(p.committed) != 3 {
		t.Fatalf("starts=%v, counters=%v", starts, d.m)
	}
	out := p.output[0]
	if out.Topic != live.CAP || string(out.Key) != "fixture" || string(out.Value) != testCAP {
		t.Fatal("CAP payload changed")
	}
	var doc source.CAP
	for _, h := range out.Headers {
		if h.Key == "metadata" {
			if err := json.Unmarshal(h.Value, &doc); err != nil {
				t.Fatal(err)
			}
		}
	}
	if doc.ID.Identifier != "fixture" || len(doc.Info) != 1 {
		t.Fatalf("metadata: %+v", doc)
	}
}

func TestNeverFetchOutsideVerifiedCAP(t *testing.T) {
	d, starts := fakeDownloader(t)
	p := &sink{}
	cases := []func(*kgo.Record){
		func(r *kgo.Record) { r.Topic = live.Obs },
		func(r *kgo.Record) { r.Value = []byte(swob) },
		func(r *kgo.Record) { r.Headers = nil },
		func(r *kgo.Record) { r.Value = []byte(strings.Replace(warning, ".cap", ".grib2", 1)) },
		func(r *kgo.Record) { r.Value = []byte(strings.Split(warning, "/T_")[0] + "/") },
		func(r *kgo.Record) {
			r.Value = []byte(strings.Replace(warning, "dd2.weather.gc.ca", "dd2.weather.gc.ca.invalid", 1))
		},
		func(r *kgo.Record) {
			for i := range r.Headers {
				if r.Headers[i].Key == "sum" {
					r.Headers[i].Value = nil
				}
			}
		},
		func(r *kgo.Record) {
			for i := range r.Headers {
				if r.Headers[i].Key == "parts" {
					r.Headers[i].Value = nil
				}
			}
		},
	}
	for _, alter := range cases {
		r := warningRecord(t)
		alter(r)
		if err := d.handle(context.Background(), p, r); err != nil {
			t.Fatal(err)
		}
	}
	if len(*starts) != 0 || len(p.output) != 0 || d.m.Get("failed") != float64(len(cases)) || len(p.committed) != len(cases) {
		t.Fatalf("unexpected request or failure count: %+v %+v", starts, d.m)
	}
}

func TestRetrySpacingAndWriteFailure(t *testing.T) {
	d, starts := fakeDownloader(t)
	p := &sink{writeErr: errors.New("write failed")}
	get := d.get
	d.get = func(ctx context.Context, n source.Notice) ([]byte, error) {
		raw, err := get(ctx, n)
		if len(*starts) < 3 {
			return nil, errors.New("transient failure")
		}
		return raw, err
	}
	r := warningRecord(t)
	if err := d.handle(context.Background(), p, r); err == nil {
		t.Fatal("lost producer error")
	}
	if len(*starts) != 3 || d.m.Get("min_interval_ms") < 2100 || len(p.committed) != 0 || d.m.Get("verified") != 0 {
		t.Fatalf("starts=%v counters=%v", starts, d.m)
	}
	p.writeErr = nil
	if err := d.handle(context.Background(), p, r); err != nil {
		t.Fatal(err)
	}
	if len(*starts) != 4 || len(p.committed) != 1 || d.m.Get("verified") != 1 {
		t.Fatal("retry of failed write should fetch and publish again")
	}
}

func TestOneProcessPerRole(t *testing.T) {
	t.Setenv("RELAY_DATA", t.TempDir())
	for _, role := range []string{"bridge", "fetcher"} {
		lock, err := singleton(role)
		if err != nil {
			t.Fatal(err)
		}
		if f, err := singleton(role); err == nil {
			f.Close()
			t.Fatal("second instance permitted")
		}
		lock.Close()
		lock, err = singleton(role)
		if err != nil {
			t.Fatal(err)
		}
		lock.Close()
	}
}

func TestTemporaryFailurePreservesOffsetUntilRetry(t *testing.T) {
	for _, failure := range []error{source.ErrTransientDownload, context.DeadlineExceeded} {
		d, starts := fakeDownloader(t)
		p := &sink{}
		r := warningRecord(t)
		get := d.get
		d.get = func(ctx context.Context, n source.Notice) ([]byte, error) {
			get(ctx, n)
			return nil, failure
		}
		if err := d.handle(context.Background(), p, r); !errors.Is(err, source.ErrTransientDownload) || len(p.committed) != 0 || len(*starts) != 3 || d.m.Get("deferred") != 1 {
			t.Fatalf("err=%v commits=%d attempts=%d", err, len(p.committed), len(*starts))
		}
		d.get = get
		if err := d.handle(context.Background(), p, r); err != nil || len(p.output) != 1 || len(p.committed) != 1 || d.m.Get("min_interval_ms") < 2100 {
			t.Fatal("redelivery failed")
		}
	}
}

func TestGoneFileDoesNotBlockPartition(t *testing.T) {
	d, _ := fakeDownloader(t)
	p := &sink{}
	d.get = func(context.Context, source.Notice) ([]byte, error) { return nil, errors.New("CAP HTTP status 410") }
	if err := d.handle(context.Background(), p, warningRecord(t)); err != nil || len(p.output) != 0 || len(p.committed) != 1 || d.m.Get("downloads") != 3 || d.m.Get("failed") != 1 {
		t.Fatal("permanent failure not bounded")
	}
}

func TestRequeuedAlertPreservesOriginWithoutLiveTiming(t *testing.T) {
	d, _ := fakeDownloader(t)
	p := &sink{}
	r := warningRecord(t)
	provenance := map[string]string{
		"routing_key": warningRoute, "source_queue": "alerts", "reason": "cap-path",
		"attempts": "2", "requeued_from": live.Quarantine + "-0:17",
	}
	for k, v := range provenance {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: "private-extra", Value: []byte("ignored")})
	if err := d.handle(context.Background(), p, r); err != nil {
		t.Fatal(err)
	}
	if len(p.output) != 1 || d.m.Get("requeued_verified") != 1 || d.m.Get("verified") != 1 || d.m.(counters)["fetch_ms"] != nil {
		t.Fatalf("unexpected counters %v", d.m)
	}
	for k, v := range provenance {
		if got := labHeader(p.output[0], k); got != v {
			t.Fatalf("header %s lost", k)
		}
	}
	if labHeader(p.output[0], "private-extra") != "" {
		t.Fatal("unexpected header copied")
	}
}
