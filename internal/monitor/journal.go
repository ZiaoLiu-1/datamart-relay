// Package monitor serves a read-only view of the Kafka log. The local journal
// records the actual merge order of independent partitions for SSE cursors.
package monitor

import (
	"bufio"
	"datamart-relay/internal/live"
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type event struct {
	RequeuedFrom string     `json:"requeued_from,omitempty"`
	SourceQueue  string     `json:"source_queue,omitempty"`
	ID           string     `json:"id"`
	Kind         string     `json:"kind"`
	Key          string     `json:"key"`
	Topic        string     `json:"topic"`
	Partition    int32      `json:"partition"`
	Offset       int64      `json:"offset"`
	Published    time.Time  `json:"published_at"`
	Received     time.Time  `json:"received_at"`
	Ack          *time.Time `json:"acked_at"`
	Read         time.Time  `json:"api_at"`
	Duplicate    bool       `json:"duplicate"`
	Redelivered  bool       `json:"redelivered"`
}

func decode(r *kgo.Record, at time.Time) event {
	e := event{ID: fmt.Sprintf("%s-%d:%d", r.Topic, r.Partition, r.Offset), Kind: "obs", Key: string(r.Key), Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Read: at.UTC(), Published: r.Timestamp.UTC()}
	if r.Topic == live.Alerts {
		e.Kind = "alerts"
	}
	for _, h := range r.Headers {
		switch h.Key {
		case "requeued_from":
			e.RequeuedFrom = string(h.Value)
		case "source_queue":
			e.SourceQueue = string(h.Value)
		case "received_at":
			e.Received, _ = time.Parse(time.RFC3339Nano, string(h.Value))
		case "pubTime":
			if t, err := time.Parse(time.RFC3339Nano, string(h.Value)); err == nil {
				e.Published = t
			}
		case "duplicate":
			e.Duplicate = string(h.Value) == "true"
		case "redelivered":
			e.Redelivered = string(h.Value) == "true"
		}
	}
	return e
}

const capacity = 65536
const hourFmt = "2006010215"

type journal struct {
	mu      sync.Mutex
	count   int64
	ring    []event
	cursor  map[string]int64
	next    map[string]map[int32]int64
	notify  chan struct{}
	samples []sample
	out     *os.File
	hourly  string
}

func newJournal() *journal {
	return &journal{ring: make([]event, capacity), cursor: make(map[string]int64), next: map[string]map[int32]int64{live.Obs: {}, live.Alerts: {}}, notify: make(chan struct{})}
}
func (j *journal) load() error {
	files, _ := filepath.Glob(filepath.Join(live.Dir(), "events-*"))
	for _, p := range files {
		if strings.TrimPrefix(filepath.Base(p), "events-") < time.Now().UTC().Add(-25*time.Hour).Format(hourFmt) {
			continue
		}
		f, err := os.OpenFile(p, os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		s := bufio.NewReader(f)
		var n int64
		for {
			line, err := s.ReadBytes('\n')
			if err != nil {
				if len(line) > 0 {
					if e := f.Truncate(n); e != nil {
						f.Close()
						return e
					}
				}
				break
			}
			var e event
			if err := json.Unmarshal(line, &e); err != nil {
				f.Close()
				return err
			}
			j.add(e)
			n += int64(len(line))
		}
		f.Close()
	}
	return nil
}
func (j *journal) add(e event) {
	var gap int64
	if n, ok := j.next[e.Topic][e.Partition]; ok {
		if e.Offset < n {
			return
		}
		gap = e.Offset - n
	}
	j.next[e.Topic][e.Partition] = e.Offset + 1
	slot := j.count % capacity
	delete(j.cursor, j.ring[slot].ID)
	j.ring[slot] = e
	j.cursor[e.ID] = j.count
	j.count++
	j.samples = append(j.samples, measure(e, gap))
}
func (j *journal) append(batch []event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range batch {
		hour := e.Read.UTC().Format(hourFmt)
		if j.hourly != hour {
			if j.out != nil {
				_ = j.out.Close()
			}
			f, err := os.OpenFile(filepath.Join(live.Dir(), "events-"+hour), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			j.out = f
			j.hourly = hour
		}
		if err := json.NewEncoder(j.out).Encode(e); err != nil {
			return err
		}
		j.add(e)
	}
	close(j.notify)
	j.notify = make(chan struct{})
	return nil
}
func (j *journal) recent() []event {
	j.mu.Lock()
	defer j.mu.Unlock()
	v := make([]event, 0, 20)
	for i := j.count - 1; i >= max(0, j.count-20); i-- {
		v = append(v, j.ring[i%capacity])
	}
	return v
}
func (j *journal) position(topic string, p int32) int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.next[topic][p]
}
