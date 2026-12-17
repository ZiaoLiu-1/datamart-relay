package intake

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A synthetic publication timestamp is two minutes old; the call itself is new.
// This A/B regression checks the cause of the first failed live outage drill.
func TestKafkaPublicationAge(t *testing.T) {
	if os.Getenv("RELAY_TEST_BROKERS") == "" || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Skip("loopback lab only")
	}
	ctx, stop := context.WithTimeout(t.Context(), 45*time.Second)
	defer stop()
	topic := fmt.Sprintf("relay-age-%d", time.Now().UnixNano())
	fixed, err := live.New(kgo.MaxBufferedRecords(inFlight), kgo.ProducerLinger(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer fixed.Close()
	a := kadm.NewClient(fixed)
	if _, err = a.CreateTopic(ctx, 1, 3, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer a.DeleteTopic(ctx, topic)
	old, err := live.New(kgo.RecordDeliveryTimeout(45 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	published := time.Now().Add(-2 * time.Minute).UTC().Truncate(time.Millisecond)
	record := func() *kgo.Record {
		return &kgo.Record{Topic: topic, Key: []byte("test"), Value: []byte("synthetic"), Timestamp: published}
	}
	err = old.ProduceSync(ctx, record()).FirstErr()
	if !errors.Is(err, kgo.ErrRecordTimeout) {
		t.Fatalf("expected expiration of old policy, got %v", err)
	}
	out := fixed.ProduceSync(ctx, record())
	r, err := out.First()
	if err != nil || r.Offset != 0 || !r.Timestamp.Equal(published) {
		t.Fatalf("historical publication lost: %v", err)
	}
	t.Log("two-minute-old timestamp: legacy policy timed out; dispatch deadline wrote original publication at offset 0")
}
