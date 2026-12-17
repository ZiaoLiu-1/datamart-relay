package monitor

import (
	"datamart-relay/internal/live"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSignedLatencyAndMissingReceipt(t *testing.T) {
	now := time.Now().UTC()
	ack := now.Add(-time.Second)
	e := event{Kind: "alerts", Published: now.Add(-4 * time.Second), Received: now.Add(-2 * time.Second), Ack: &ack, Read: ack.Add(-time.Millisecond)}
	s := measure(e, 0)
	e.Ack = nil
	missing := measure(e, 1)
	parts := summarize([]sample{s, missing})["alerts"].(object)
	if parts["source_bridge"].(object)["n"] != 2 || parts["bridge_kafka"].(object)["n"] != 1 || parts["kafka_api"].(object)["p50"] != float64(-1) {
		t.Fatal(parts)
	}
	if _, err := json.Marshal(parts); err != nil {
		t.Fatal(err)
	}
}
func TestWindowsAndDailyRollover(t *testing.T) {
	t.Setenv("RELAY_DATA", t.TempDir())
	day := time.Now().UTC().Truncate(24 * time.Hour)
	s := server{j: newJournal()}
	s.j.samples = []sample{{at: day.Add(-4 * time.Hour).UnixMilli(), alert: true, gap: 2}, {at: day.Add(-time.Second).UnixMilli(), duplicate: true}}
	if err := live.Write("daily-"+day.AddDate(0, 0, -1).Format(time.DateOnly), object{"reconnects": 1}); err != nil {
		t.Fatal(err)
	}
	s.statistics(day.Add(time.Second))
	if len(s.days) != 2 || num(s.days[1], "obs") != 1 || num(s.days[1], "alerts") != 1 || num(s.days[1], "duplicates") != 1 || num(s.days[1], "gaps") != 2 || num(s.days[1], "reconnects") != 1 {
		t.Fatal(s.days)
	}
	for k, n := range map[string]int{"1h": 0, "24h": 1} {
		if got := s.latency[k].(object)["alerts"].(object)["source_bridge"].(object)["n"]; got != n {
			t.Fatal(k, got)
		}
	}
}
func TestPublicMetadataAndReadOnlyRoutes(t *testing.T) {
	now := time.Now().UTC()
	expired := now.Add(-time.Minute)
	s := server{active: map[string]live.Alert{"A": {Identifier: "A", Sent: now}, "X": {Identifier: "X", Expires: &expired}}}
	h := s.routes()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/alerts/active", nil))
	var rows []object
	if err := json.Unmarshal(w.Body.Bytes(), &rows); err != nil || len(rows) != 1 || len(rows[0]) != 7 || rows[0]["identifier"] != "A" {
		t.Fatal(w.Body)
	}
	for _, k := range []string{"sender", "msgType", "url", "sent", "expires", "references"} {
		if _, ok := rows[0][k]; !ok {
			t.Fatal(k)
		}
	}
	for _, name := range []string{"status", "daily", "alerts/active", "stream", "replay", "latency"} {
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/%s", name), nil))
		if w.Code != 405 {
			t.Fatal(name, w.Code)
		}
	}
}
