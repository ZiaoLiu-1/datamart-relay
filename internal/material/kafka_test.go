package material

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type memoryMeter struct {
	mu     sync.Mutex
	fields map[string]any
}

func (m *memoryMeter) Set(k string, v any) { m.mu.Lock(); defer m.mu.Unlock(); m.fields[k] = v }
func (m *memoryMeter) Add(k string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, _ := m.fields[k].(int64)
	m.fields[k] = v + n
}
func (m *memoryMeter) get(k string) any { m.mu.Lock(); defer m.mu.Unlock(); return m.fields[k] }

// Only local, isolated topics. A cloud bootstrap setting disables the test.
func TestKafkaMaterializer(t *testing.T) {
	if os.Getenv("RELAY_TEST_BROKERS") == "" || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Skip("requires local RELAY_TEST_BROKERS without KAFKA_BOOTSTRAP")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	var nonce [10]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	prefix := "relay-material-test-" + hex.EncodeToString(nonce[:])
	top := topology{prefix + "-cap", prefix + "-active", prefix + "-group", prefix + "-txn"}
	c, err := live.New()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	compact := "compact"
	if _, err = admin.CreateTopic(ctx, 3, 3, nil, top.input); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(ctx, top.input)
	if _, err = admin.CreateTopic(ctx, 3, 3, map[string]*string{"cleanup.policy": &compact}, top.output); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(ctx, top.output)
	defer admin.DeleteGroup(ctx, top.group)
	// A partition ending exclusively in an aborted row and a control record
	// must restore as empty, with no visible message needed to unblock it.
	ghost, err := live.New(kgo.TransactionalID(prefix + "-aborted"))
	if err != nil {
		t.Fatal(err)
	}
	defer ghost.Close()
	if err = ghost.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err = ghost.ProduceSync(ctx, &kgo.Record{Topic: top.output, Key: []byte("ghost"), Value: []byte("invalid if visible")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err = ghost.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		s, err := restore(ctx, c, top.output, true)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(s.active)
		return string(b)
	}
	if snapshot() != "{}" {
		t.Fatal("aborted row escaped")
	}
	send := func(records ...*kgo.Record) {
		t.Helper()
		for _, r := range records {
			r.Topic = top.input
		}
		if err := c.ProduceSync(ctx, records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	far := time.Now().UTC().Add(time.Hour)
	var meter *memoryMeter
	var stop context.CancelFunc
	var done chan error
	start := func(mode string) {
		var child context.Context
		child, stop = context.WithCancel(ctx)
		meter = &memoryMeter{fields: map[string]any{}}
		done = make(chan error, 1)
		go func() { done <- run(child, top, mode, meter) }()
	}
	shutdown := func() {
		t.Helper()
		if stop == nil {
			return
		}
		stop()
		stop = nil
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("shutdown: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Error("writer did not exit")
		}
	}
	defer shutdown()
	wait := func(k string, want any) {
		t.Helper()
		timeout := time.After(30 * time.Second)
		for meter.get(k) != want {
			select {
			case err := <-done:
				stop()
				stop = nil
				t.Fatalf("writer quit waiting for %s: %v", k, err)
			case <-timeout:
				t.Fatalf("wanted %s=%v, got %v", k, want, meter.get(k))
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	start("transactional")
	wait("restored", 0)
	send(message("A", "Alert", far), message("G", "Alert", far))
	wait("processed", int64(2))
	send(message("D", "Cancel", far, "A", "E"))
	wait("processed", int64(3))
	wait("active", 1)
	shutdown()
	before := snapshot()
	start("transactional")
	wait("restored", 1)
	send(message("E", "Alert", far), message("G", "Alert", far))
	wait("processed", int64(2)) // no output writes, but offsets must advance
	if after := snapshot(); before != after {
		t.Fatalf("restart changed active state: %s -> %s", before, after)
	}
	checkGroup := func() error {
		end, err := admin.ListEndOffsets(ctx, top.input)
		if err != nil {
			return err
		}
		group, err := admin.FetchOffsetsForTopics(kadm.RequireStable(ctx), top.group, top.input)
		if err != nil {
			return err
		}
		for p, v := range end[top.input] {
			if v.Offset > 0 && group[top.input][p].At != v.Offset {
				return fmt.Errorf("partition %d group=%d end=%d", p, group[top.input][p].At, v.Offset)
			}
		}
		return nil
	}
	for i := 0; i < 80; i++ {
		if err = checkGroup(); err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	send(message("F", "Alert", time.Now().UTC().Add(3*time.Second)))
	wait("active", 2)
	wait("active", 1) // expiry without another input message
	shutdown()
	if after := snapshot(); after != before {
		t.Fatal("expired alert still present")
	}
	start("upsert")
	wait("restored", 1)
	send(message("H", "Update", far, "G"))
	wait("processed", int64(1))
	shutdown()
	got, err := restore(ctx, c, top.output, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.active) != 1 || got.active["H"].Identifier != "H" {
		t.Fatal("upsert failed")
	}
}
