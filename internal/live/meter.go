package live

import (
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func Dir() string {
	if dir := os.Getenv("RELAY_DATA"); dir != "" {
		return dir
	}
	return filepath.Join(os.TempDir(), "datamart-relay-lab")
}
func Read(name string) map[string]any {
	b, _ := os.ReadFile(filepath.Join(Dir(), name+".json"))
	v := map[string]any{}
	_ = json.Unmarshal(b, &v)
	return v
}
func Write(name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file := filepath.Join(Dir(), name+".json")
	if err = os.WriteFile(file+".tmp", data, 0600); err != nil {
		return err
	}
	return os.Rename(file+".tmp", file)
}

type Meter struct {
	mu     sync.Mutex
	role   string
	fields map[string]any
}

var meters sync.Map

func NewMeter(role string) *Meter {
	_ = os.MkdirAll(Dir(), 0700)
	m := &Meter{role: role, fields: Read(role)}
	if old, exists := meters.LoadOrStore(role, m); exists {
		return old.(*Meter)
	}
	m.Set("started", time.Now().UTC())
	m.Set("starts", m.Get("starts")+1)
	if role == "materializer" {
		m.Set("commit_ms", nil)
		m.Add("writes", 0)
		m.Add("processed", 0)
	}
	if role == "fetcher" {
		m.Set("fetch_ms", nil)
	}
	go func() {
		for range time.Tick(time.Second) {
			m.Flush()
		}
	}()
	return m
}
func (m *Meter) Flush() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fields["heartbeat"] = time.Now().UTC()
	if Write(m.role, m.fields) != nil {
		fmt.Fprintln(os.Stderr, "status persistence error")
	}
}
func (m *Meter) Set(k string, v any) { m.mu.Lock(); defer m.mu.Unlock(); m.fields[k] = v }
func number(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int64:
		return float64(n)
	case int:
		return float64(n)
	}
	return 0
}
func (m *Meter) Add(k string, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fields[k] = number(m.fields[k]) + float64(n)
}
func (m *Meter) Get(k string) float64 { m.mu.Lock(); defer m.mu.Unlock(); return number(m.fields[k]) }

// ACK time cannot be put in the already committed Kafka message. A local,
// append-only receipt joins on topic/partition/offset. Never invent a missing time.
var receipt struct {
	sync.Mutex
	hour string
	file *os.File
}

func Ack(r *kgo.Record, at time.Time) error {
	receipt.Lock()
	defer receipt.Unlock()
	hour := at.UTC().Format("2006010215")
	if receipt.file == nil || receipt.hour != hour {
		if receipt.file != nil {
			_ = receipt.file.Close()
		}
		f, err := os.OpenFile(filepath.Join(Dir(), "acks-"+hour), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			receipt.file = nil
			return err
		}
		receipt.file = f
		receipt.hour = hour
	}
	_, err := fmt.Fprintf(receipt.file, "%s-%d:%d %d\n", r.Topic, r.Partition, r.Offset, at.UnixNano())
	return err
}

// Keep the lifetime counters for daily rollups. A process restart during
// the same release must not move the deployment baseline.
func (m *Meter) BeginDeployment(commit string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fields["deployment_commit"] != commit {
		m.fields["deployment_commit"] = commit
		m.fields["deployment_started_at"] = time.Now().UTC()
		for _, key := range []string{"reconnects", "redelivered", "duplicates", "quarantined", "oversized", "requeued"} {
			m.fields["base_"+key] = number(m.fields[key])
		}
	}
	m.fields["commit"] = commit
}
