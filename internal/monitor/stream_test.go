package monitor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/live"
)

// The independent partitions deliberately reuse offsets. Advancing every
// partition to the cursor's numeric offset must fail this fixture.
func interleaved(start time.Time, n int) []event {
	rows := make([]event, n)
	for i := range rows {
		topic := live.Obs
		part := int32(i % 3)
		offset := int64(i/3 + 7)
		if part == 0 {
			topic = live.Alerts
		}
		if part == 2 {
			offset += 1200
		}
		at := start.Add(time.Duration(i) * time.Second)
		rows[i] = event{Topic: topic, Partition: part, Offset: offset,
			ID:        fmt.Sprintf("%s-%d:%d", topic, part, offset),
			Published: at.Add(-2 * time.Second), Received: at.Add(-time.Second), Read: at}
	}
	return rows
}

// Trigger cancellation or a ring rollover after a precise number of flushes.
type suffixRecorder struct {
	*httptest.ResponseRecorder
	remaining int
	trigger   func()
}

func (w *suffixRecorder) Flush() {
	w.ResponseRecorder.Flush()
	w.remaining--
	if w.remaining == 0 {
		w.trigger()
	}
}

func checkSuffix(t *testing.T, j *journal, cursor string, want []event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "GET", "/api/stream", nil)
	if cursor != "" {
		req.Header.Set("Last-Event-ID", cursor)
	}
	w := &suffixRecorder{httptest.NewRecorder(), len(want) + 1, cancel}
	j.stream(w, req)
	if w.Header().Get("Content-Type") != "text/event-stream" || w.Header().Get("X-Accel-Buffering") != "no" || w.remaining != 0 {
		t.Fatalf("incomplete suffix for %q (%d pending)", cursor, w.remaining)
	}
	blocks := strings.Split(strings.TrimSuffix(w.Body.String(), "\n\n"), "\n\n")
	if len(blocks) != len(want)+1 || blocks[0] != ": connected" {
		t.Fatalf("cursor %s, received %d blocks, expected %d", cursor, len(blocks), len(want)+1)
	}
	for i, e := range want {
		id, raw, ok := strings.Cut(blocks[i+1], "\ndata: ")
		var got event
		if !ok || id != "id: "+e.ID || json.Unmarshal([]byte(raw), &got) != nil || got.ID != e.ID || got.Offset != e.Offset || got.Partition != e.Partition || got.Topic != e.Topic || !got.Read.Equal(e.Read) {
			t.Fatalf("cursor %s event %d, expected %s, got %s", cursor, i, e.ID, id)
		}
	}
}

func TestStreamEveryMergedCursor(t *testing.T) {
	rows := interleaved(time.Now().UTC().Add(-time.Minute), 18)
	j := newJournal()
	for _, r := range rows {
		j.add(r)
		j.add(r)
	} // repeated journal insertion, same Kafka ID
	if j.count != int64(len(rows)) {
		t.Fatal("duplicate events reached the ring")
	}
	checkSuffix(t, j, "", nil) // first connection tails new events
	for i, r := range rows {
		checkSuffix(t, j, r.ID, rows[i+1:])
	}
}

func TestStreamMinuteGapAcrossDiskReload(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("RELAY_DATA", dir)
	// Simulate 60 seconds of publications during a disconnect, including
	// the hourly file rotation. No assumption about wall-clock throughput.
	start := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour - 30*time.Second)
	rows := interleaved(start, 61)
	if rows[60].Read.Sub(rows[0].Read) != time.Minute {
		t.Fatal("wrong simulated interval")
	}
	j := newJournal()
	if err := j.append(rows[:1]); err != nil {
		t.Fatal(err)
	}
	cursor := rows[0].ID
	if err := j.append(rows[1:]); err != nil {
		t.Fatal(err)
	}
	if err := j.append(rows[58:]); err != nil {
		t.Fatal(err)
	}
	if err := j.out.Close(); err != nil {
		t.Fatal(err)
	}
	checkSuffix(t, j, cursor, rows[1:])
	files, err := filepath.Glob(filepath.Join(dir, "events-*"))
	if err != nil || len(files) != 2 {
		t.Fatalf("hourly files: %v, %v", files, err)
	}
	// A process stopped midway through its final line. Only that fragment
	// may be discarded, and subsequent events must still load on restart.
	last := files[1]
	b, err := os.ReadFile(last)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(last, append(b, []byte(`{"id":"partial`)...), 0600); err != nil {
		t.Fatal(err)
	}
	fresh := newJournal()
	if err = fresh.load(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(last); err != nil || info.Size() != int64(len(b)) {
		t.Fatal("partial tail not repaired")
	}
	if fresh.count != 61 || len(fresh.samples) != 61 {
		t.Fatalf("loaded %d events, %d samples", fresh.count, len(fresh.samples))
	}
	for _, sample := range fresh.samples {
		if sample.gap != 0 {
			t.Fatal("false gap across independent partitions")
		}
	}
	for _, r := range rows[58:] {
		if fresh.position(r.Topic, r.Partition) != r.Offset+1 {
			t.Fatalf("wrong restored position for %s", r.ID)
		}
	}
	checkSuffix(t, fresh, cursor, rows[1:])
	next := interleaved(start, 62)[61]
	if err := fresh.append([]event{next}); err != nil {
		t.Fatal(err)
	}
	if err := fresh.out.Close(); err != nil {
		t.Fatal(err)
	}
	reloaded := newJournal()
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	checkSuffix(t, reloaded, rows[60].ID, []event{next})
}

func TestStreamEvictionRequiresExplicitReset(t *testing.T) {
	j := newJournal()
	for i := 0; i <= capacity; i++ {
		j.add(event{ID: fmt.Sprintf("%s-0:%d", live.Obs, i), Topic: live.Obs, Offset: int64(i)})
	}
	if len(j.cursor) != capacity {
		t.Fatalf("cursor table length %d", len(j.cursor))
	}
	if _, ok := j.cursor[live.Obs+"-0:1"]; !ok {
		t.Fatal("first retained ID missing")
	}
	for _, cursor := range []string{live.Obs + "-0:0", "malformed", live.Obs + "-0:99999999"} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		r := httptest.NewRequestWithContext(ctx, "GET", "/api/stream", nil)
		r.Header.Set("Last-Event-ID", cursor)
		w := httptest.NewRecorder()
		j.stream(w, r)
		cancel()
		if w.Body.String() != "event: reset\ndata: {}\n\n" {
			t.Fatalf("stale cursor %q silently advanced", cursor)
		}
	}

	// A valid cursor may fall behind between the initial flush and the first
	// catch-up frame. The ring now lacks one unread event.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "GET", "/api/stream", nil)
	req.Header.Set("Last-Event-ID", live.Obs+"-0:1")
	w := &suffixRecorder{httptest.NewRecorder(), 1, func() {
		for i := capacity + 1; i <= capacity+2; i++ {
			j.add(event{ID: fmt.Sprintf("%s-0:%d", live.Obs, i), Topic: live.Obs, Offset: int64(i)})
		}
	}}
	j.stream(w, req)
	if w.Body.String() != ": connected\n\nevent: reset\ndata: {}\n\n" {
		t.Fatal("slow reader silently lost data after the initial flush")
	}
}

// Real httptest loopback transport exercises HTTP flushing, tail wake-ups,
// cancellation and the connection limit while one client stays connected.
func TestStreamTailAndConnectionLimit(t *testing.T) {
	t.Setenv("RELAY_DATA", t.TempDir())
	j := newJournal()
	defer func() {
		if j.out != nil {
			_ = j.out.Close()
		}
	}()
	rows := interleaved(time.Now().UTC().Add(-time.Minute), 62)
	if err := j.append(rows[:61]); err != nil {
		t.Fatal(err)
	}
	s := &server{j: j, slots: make(chan struct{}, 1), replays: make(chan struct{}, 1)}
	ts := httptest.NewServer(s.routes())
	defer ts.Close()
	client := ts.Client()
	client.Timeout = 8 * time.Second
	req, err := http.NewRequestWithContext(t.Context(), "GET", ts.URL+"/api/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Last-Event-ID", rows[0].ID)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal("stream did not open")
	}
	busy, err := client.Do(req.Clone(t.Context()))
	if err != nil {
		t.Fatal(err)
	}
	_ = busy.Body.Close()
	if busy.StatusCode != 429 || busy.Header.Get("Retry-After") == "" {
		t.Fatalf("excess listener status %d", busy.StatusCode)
	}
	read := bufio.NewReader(resp.Body)
	line := func() string {
		t.Helper()
		v, err := read.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSuffix(v, "\n")
	}
	if line() != ": connected" || line() != "" {
		t.Fatal("missing stream prelude")
	}
	for _, row := range rows[1:] {
		if row.ID == rows[61].ID {
			if err := j.append(rows[60:]); err != nil {
				t.Fatal(err)
			} // repeat last, then one new live event
		}
		var e event
		if line() != "id: "+row.ID || json.Unmarshal([]byte(strings.TrimPrefix(line(), "data: ")), &e) != nil || e.ID != row.ID || line() != "" {
			t.Fatalf("wrong merge at %s", row.ID)
		}
	}
	_ = resp.Body.Close()
	deadline := time.Now().Add(3 * time.Second)
	for len(s.slots) != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(s.slots) != 0 {
		t.Fatal("disconnected client held the slot")
	}
}
