package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	replayLimit   = 200
	replaySpacing = time.Second / 20
	replayTimeout = 20 * time.Second
)

func replayFrom(raw string, now time.Time) (time.Time, error) {
	q, err := url.ParseQuery(raw)
	if err != nil || len(q) != 1 || len(q["from"]) != 1 {
		return time.Time{}, errors.New("provide exactly one from timestamp")
	}
	from, err := time.Parse(time.RFC3339Nano, q.Get("from"))
	if err != nil || from.After(now) || from.Before(now.Add(-24*time.Hour)) {
		return time.Time{}, errors.New("from must be an ISO timestamp within the past 24 hours")
	}
	return from, nil
}

type replayPartition struct {
	topic  string
	number int32
}
type replaySpan struct{ next, end int64 }
type replayPlan map[replayPartition]replaySpan

// Freeze the exclusive end BEFORE looking up the starting timestamp. A
// partition can receive new records between those calls. Never tail them.
func planReplay(first, end kadm.ListedOffsets) (replayPlan, error) {
	if err := first.Error(); err != nil {
		return nil, err
	}
	if err := end.Error(); err != nil {
		return nil, err
	}
	plan := make(replayPlan)
	for _, topic := range []string{live.Alerts, live.Obs} {
		if len(end[topic]) == 0 {
			return nil, errors.New("missing topic in Kafka reply")
		}
		for p, hi := range end[topic] {
			lo, ok := first.Lookup(topic, p)
			if !ok || p < 0 || lo.Offset < 0 || hi.Offset < 0 {
				return nil, errors.New("invalid replay offsets")
			}
			if lo.Offset < hi.Offset {
				plan[replayPartition{topic, p}] = replaySpan{lo.Offset, hi.Offset}
			}
		}
	}
	return plan, nil
}

// Kafka orders offsets per partition. Source timestamps may move backwards
// after redelivery, so check the actual publication time after seeking.
func (p replayPlan) take(r *kgo.Record, from, until, readAt time.Time) (event, bool) {
	k := replayPartition{r.Topic, r.Partition}
	span, ok := p[k]
	if !ok || r.Offset < span.next {
		return event{}, false
	}
	if r.Offset >= span.end-1 {
		delete(p, k)
	} else {
		span.next = r.Offset + 1
		p[k] = span
	}
	if r.Offset >= span.end || r.Attrs.IsControl() {
		return event{}, false
	}
	e := decode(r, readAt)
	return e, !e.Published.Before(from) && !e.Published.After(until)
}

// Restrict send's per-write deadline to the lifetime of this HTTP replay.
type replayWriter struct {
	http.ResponseWriter
	end time.Time
}

func (w replayWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w replayWriter) SetWriteDeadline(t time.Time) error {
	if t.After(w.end) {
		t = w.end
	}
	return http.NewResponseController(w.ResponseWriter).SetWriteDeadline(t)
}

func (s *server) replay(w http.ResponseWriter, r *http.Request) {
	until := time.Now().UTC()
	from, err := replayFrom(r.URL.RawQuery, until)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), replayTimeout)
	defer cancel()
	a := kadm.NewClient(s.client)
	end, err := a.ListCommittedOffsets(ctx, live.Alerts, live.Obs)
	if err != nil {
		http.Error(w, "Kafka replay unavailable", http.StatusServiceUnavailable)
		return
	}
	first, err := a.ListOffsetsAfterMilli(ctx, from.UnixMilli(), live.Alerts, live.Obs)
	if err != nil {
		http.Error(w, "Kafka replay unavailable", http.StatusServiceUnavailable)
		return
	}
	plan, err := planReplay(first, end)
	if err != nil {
		http.Error(w, "Kafka replay unavailable", http.StatusServiceUnavailable)
		return
	}

	// Read only the planned notification partitions. No group, commits,
	// journal writes or CAP downloads. An empty plan needs no fetches.
	var fetch replayFetch
	if len(plan) > 0 {
		topics, err := a.ListTopics(ctx, live.Alerts, live.Obs)
		if err != nil {
			http.Error(w, "Kafka replay unavailable", http.StatusServiceUnavailable)
			return
		}
		fetch = kafkaReplayFetch(s.client, topics)
	}
	deadline, _ := ctx.Deadline()
	s.j.streamReplay(ctx, replayWriter{w, deadline}, plan, from, until, fetch, replaySpacing)
}

// Receipts live outside Kafka because a write can't contain its own ack.
// A replay never mutates the journal, latency distribution or live cursor.
func (j *journal) replayReceipt(e event) *time.Time {
	j.mu.Lock()
	defer j.mu.Unlock()
	i, ok := j.cursor[e.ID]
	if !ok {
		return nil
	}
	original := j.ring[i%capacity]
	if original.Key != e.Key || !original.Published.Equal(e.Published) {
		return nil
	}
	return original.Ack
}

func (j *journal) streamReplay(ctx context.Context, w http.ResponseWriter, plan replayPlan, from, until time.Time, fetch replayFetch, spacing time.Duration) {
	startSSE(w)
	if send(w, ": replay\n\n") != nil {
		return
	}
	count := 0
	var allowed time.Time
	err := plan.merge(ctx, from, until, fetch, func(e event) error {
		e.Ack = j.replayReceipt(e)
		if wait := time.Until(allowed); wait > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := send(w, frame(e)); err != nil {
			return err
		}
		count++
		// A slow fetch cannot accumulate a burst of unused rate tokens.
		allowed = time.Now().Add(spacing)
		return nil
	})
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		_ = send(w, "event: error\ndata: {}\n\n")
		return
	}
	_ = send(w, fmt.Sprintf("event: end\ndata: {\"count\":%d,\"limit\":%d}\n\n", count, replayLimit))
}
