package monitor

import (
	"bufio"
	"context"
	"datamart-relay/internal/live"
	"datamart-relay/internal/material"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Scan each receipt file incrementally. One callback may race our fetch.
// A missing receipt after the short join window stays null in all statistics.
type receipts struct {
	pos  map[string]int64
	byID map[string]time.Time
}

func (a *receipts) tail(hour string, j *journal) {
	path := filepath.Join(live.Dir(), "acks-"+hour)
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	if _, err = f.Seek(a.pos[hour], 0); err != nil {
		return
	}
	b := bufio.NewReader(f)
	for {
		line, err := b.ReadString('\n')
		if err != nil {
			return
		}
		a.pos[hour] += int64(len(line))
		id, nano, _ := strings.Cut(strings.TrimSpace(line), " ")
		n, err := strconv.ParseInt(nano, 10, 64)
		if err != nil {
			continue
		}
		stem, off, _ := strings.Cut(id, ":")
		p := strings.LastIndex(stem, "-")
		if p < 0 {
			continue
		}
		part, _ := strconv.Atoi(stem[p+1:])
		o, _ := strconv.ParseInt(off, 10, 64)
		if o >= j.position(stem[:p], int32(part)) {
			a.byID[id] = time.Unix(0, n).UTC()
		}
	}
}
func (a *receipts) join(batch []event, j *journal) {
	for i := 0; i < 5; i++ {
		at := time.Now().UTC()
		a.tail(at.Format(hourFmt), j)
		if at.Minute() < 1 {
			a.tail(at.Add(-time.Hour).Format(hourFmt), j)
		}
		missing := false
		for k, e := range batch {
			if e.Ack != nil || e.RequeuedFrom != "" {
				continue
			}
			if t, ok := a.byID[e.ID]; ok {
				batch[k].Ack = &t
				delete(a.byID, e.ID)
			} else {
				missing = true
			}
		}
		if !missing {
			break
		}
		if i < 4 {
			time.Sleep(25 * time.Millisecond)
		}
	}
}

var partitions = map[string]int32{live.Alerts: 3, live.Obs: 6, live.CAP: 3, live.Active: 3, live.Quarantine: 1}

func (s *server) read(ctx context.Context) error {
	j := s.j
	a := receipts{pos: map[string]int64{}, byID: map[string]time.Time{}}
	for h := 25; h >= 0; h-- {
		a.tail(time.Now().UTC().Add(-time.Duration(h)*time.Hour).Format(hourFmt), j)
	}
	assign := map[string]map[int32]kgo.Offset{}
	for _, topic := range []string{live.Alerts, live.Obs, live.Active} {
		assign[topic] = map[int32]kgo.Offset{}
		for p := int32(0); p < partitions[topic]; p++ {
			offset := kgo.NewOffset().AtStart()
			if n := j.position(topic, p); n > 0 {
				offset = kgo.NewOffset().At(n)
			}
			if topic == live.Active {
				offset = kgo.NewOffset().At(s.activeStart[p])
			}
			assign[topic][p] = offset
		}
	}
	c, err := live.New(kgo.ConsumePartitions(assign), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		return err
	}
	defer c.Close()
	for ctx.Err() == nil {
		f := c.PollRecords(ctx, 500)
		at := time.Now().UTC()
		if f.Err() != nil {
			return errors.New("notification reader failed")
		}
		batch := []event{}
		s.mu.Lock()
		for _, r := range f.Records() {
			if r.Topic == live.Active {
				if id, v, ok := material.DecodeActive(r); ok {
					if v == nil {
						delete(s.active, id)
					} else {
						s.active[id] = *v
					}
				}
			} else {
				batch = append(batch, decode(r, at))
			}
		}
		s.mu.Unlock()
		if len(batch) == 0 {
			continue
		}
		a.join(batch, j)
		if err := j.append(batch); err != nil {
			return err
		}
		s.meter.Add("read", int64(len(batch)))
		s.meter.Set("last_at", at)
		for _, e := range batch {
			s.meter.Add(e.Kind, 1)
			s.meter.Set("last_"+e.Kind, at)
			if e.RequeuedFrom != "" {
				s.meter.Add("requeued", 1)
			} else if e.Ack == nil {
				s.meter.Add("missing_acks", 1)
			}
		}
	}
	return ctx.Err()
}
