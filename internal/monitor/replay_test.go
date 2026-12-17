package monitor

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReplayFrom(t *testing.T) {
	now := time.Date(2026, 12, 17, 1, 2, 3, 0, time.UTC)
	query := func(d time.Duration) string { return "from=" + url.QueryEscape(now.Add(d).Format(time.RFC3339Nano)) }
	for _, q := range []string{query(-24 * time.Hour), query(0), "from=2026-12-16T20%3A30%3A00%2B01%3A00"} {
		if _, err := replayFrom(q, now); err != nil {
			t.Errorf("rejected valid timestamp %q: %v", q, err)
		}
	}
	for _, q := range []string{"", "from=nope", "from=123", "from=2026-12-17", query(time.Second), query(-24*time.Hour - time.Nanosecond),
		query(0) + "&from=1", query(0) + "&topic=alerts.cap", query(0) + "&bad=%xx"} {
		if _, err := replayFrom(q, now); err == nil {
			t.Errorf("accepted %q", q)
		}
	}
	// Bad inputs must be rejected before the first Kafka request.
	w := httptest.NewRecorder()
	new(server).replay(w, httptest.NewRequest("GET", "/api/replay?from=not-a-time", nil))
	if w.Code != 400 {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestReplayFixedOffsetsAndLateRecords(t *testing.T) {
	starts := kadm.ListedOffsets{live.Alerts: {0: {Offset: 1}}, live.Obs: {0: {Offset: 7}, 1: {Offset: 9}}, live.CAP: {0: {Offset: 2}}}
	ends := kadm.ListedOffsets{live.Alerts: {0: {Offset: 4}}, live.Obs: {0: {Offset: 9}, 1: {Offset: 8}}, live.CAP: {0: {Offset: 7}}}
	p, err := planReplay(starts, ends)
	if err != nil {
		t.Fatal(err)
	}
	if len(p) != 2 || p[replayPartition{live.Obs, 0}] != (replaySpan{7, 9}) || p[replayPartition{live.Alerts, 0}] != (replaySpan{1, 4}) {
		t.Fatal("incorrect replay assignment")
	}
	now := time.Now().UTC()
	take := func(topic string, offset int64, d time.Duration, want bool) {
		t.Helper()
		_, ok := p.take(&kgo.Record{Topic: topic, Offset: offset, Timestamp: now.Add(d)}, now.Add(-time.Hour), now, now)
		if ok != want {
			t.Errorf("%s offset %d published %s: got %t", topic, offset, d, ok)
		}
	}
	take(live.CAP, 2, 0, false) // the XML topic is never eligible
	take(live.Alerts, 1, -time.Hour, true)
	take(live.Alerts, 1, 0, false)
	take(live.Obs, 7, -2*time.Hour, false)
	take(live.Obs, 8, time.Second, false)
	take(live.Alerts, 3, 0, true) // sparse offsets
	take(live.Alerts, 4, 0, false)
	if len(p) != 0 {
		t.Fatal("reader would tail the log")
	}
	delete(starts[live.Alerts], 0)
	if _, err = planReplay(starts, ends); err == nil {
		t.Fatal("accepted missing partition")
	}
}

func TestReplayStreamBoundedAndMetadataOnly(t *testing.T) {
	now := time.Now().UTC()
	w := httptest.NewRecorder()
	p := replayPlan{{live.Obs, 0}: {0, 300}}
	calls := 0
	fetch := func(_ context.Context, _ replayPartition, span replaySpan) (replayPage, error) {
		if span.next != int64(calls*replayBuffer) || strings.Count(w.Body.String(), "\nid: ") != calls*replayBuffer {
			t.Fatal("read ahead of a paused partition or lost part of an oversized batch")
		}
		calls++
		var batch []*kgo.Record
		for i := range 300 {
			batch = append(batch, &kgo.Record{Topic: live.Obs, Timestamp: now, Offset: int64(i), Value: []byte("private raw bytes")})
		}
		return replayPage{batch, 300}, nil
	}
	new(journal).streamReplay(t.Context(), replayWriter{w, now.Add(replayTimeout)}, p, now.Add(-time.Hour), now, fetch, 0)
	body := w.Body.String()
	if strings.Contains(body, "private") || calls != (replayLimit+replayBuffer-1)/replayBuffer || strings.Count(body, "\nid: ") != 200 || !strings.HasSuffix(body, "event: end\ndata: {\"count\":200,\"limit\":200}\n\n") {
		t.Fatalf("invalid bounded replay, fetches=%d, frames=%d", calls, strings.Count(body, "\nid: "))
	}
	for i := range 200 {
		expected := fmt.Sprintf("id: %s-0:%d\n", live.Obs, i)
		_, remaining, found := strings.Cut(body, expected)
		if !found {
			t.Fatalf("missing or out of order: %d", i)
		}
		body = remaining
	}
}

func TestReplayCompletionAndPacing(t *testing.T) {
	now := time.Now().UTC()
	w := httptest.NewRecorder()
	new(journal).streamReplay(t.Context(), w, replayPlan{}, now, now, nil, 0)
	if !strings.Contains(w.Body.String(), `"count":0`) {
		t.Fatal("no completion for an empty range")
	}
	w = httptest.NewRecorder()
	fail := func(context.Context, replayPartition, replaySpan) (replayPage, error) {
		return replayPage{}, errors.New("sensitive upstream error")
	}
	new(journal).streamReplay(t.Context(), w, replayPlan{{live.Alerts, 0}: {1, 3}}, now, now, fail, 0)
	if !strings.Contains(w.Body.String(), "event: error") || strings.Contains(w.Body.String(), "sensitive") {
		t.Fatal("incorrect upstream error handling")
	}

	w = httptest.NewRecorder()
	fetch := func(context.Context, replayPartition, replaySpan) (replayPage, error) {
		return replayPage{[]*kgo.Record{{Topic: live.Alerts, Timestamp: now}, {Topic: live.Alerts, Offset: 1, Timestamp: now}}, 2}, nil
	}
	start := time.Now()
	new(journal).streamReplay(t.Context(), w, replayPlan{{live.Alerts, 0}: {0, 2}}, now, now, fetch, replaySpacing)
	if time.Since(start) < 50*time.Millisecond || !strings.Contains(w.Body.String(), `"count":2`) {
		t.Fatal("unpaced messages")
	}
}

func TestReplayJoinsReceiptsWithoutChangingLiveState(t *testing.T) {
	ack := time.Now().UTC()
	row := event{ID: "dd.notify.obs-1:7", Key: "station", Published: ack.Add(-time.Minute), Ack: &ack}
	j := &journal{count: 1, cursor: map[string]int64{row.ID: 0}, ring: []event{row}}
	if got := j.replayReceipt(row); got == nil || !got.Equal(ack) {
		t.Fatal("missing available receipt")
	}
	row.Published = ack
	if j.replayReceipt(row) != nil {
		t.Fatal("reused a receipt for different data")
	}
	if j.replayReceipt(event{}) != nil || j.count != 1 || len(j.cursor) != 1 || len(j.samples) != 0 {
		t.Fatal("journal changed")
	}
}
