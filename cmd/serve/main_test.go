package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"datamart-relay/internal/replay"
)

func TestResumeAndSnapshot(t *testing.T) {
	raw, err := os.ReadFile("../../site/run.json")
	if err != nil {
		t.Fatal(err)
	}
	a, err := load(raw)
	if err != nil {
		t.Fatal(err)
	}
	h := a.routes()
	run := func(method, path, id string, want int) string {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, nil)
		if id != "" {
			req.Header.Set("Last-Event-ID", id)
		}
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("status %d (expected %d): %s", w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	const snap = "/v1/alerts/active"
	const stream = "/v1/alerts/stream"
	if !strings.Contains(run("GET", snap, "", 200), `"active":["B","G"]`) {
		t.Fatal("wrong final state")
	}
	if !strings.Contains(run("GET", snap+"?offset=2", "", 200), `"active":["B","U"]`) {
		t.Fatal("wrong snapshot")
	}
	run("GET", snap+"?offset=9", "", 400)
	run("GET", snap+"?offset=%zz", "", 400)
	run("GET", snap+"?offset=2&offset=3", "", 400)
	run("GET", snap+"?region=ON", "", 400)
	run("POST", stream, "", http.StatusMethodNotAllowed)
	out := run("GET", stream, "", 200)
	if strings.Count(out, "event: delivery\n") != 9 {
		t.Fatal("missing deliveries")
	}
	for i := 0; i < 8; i++ {
		suffix := run("GET", stream, a.cursor(i), 200)
		if !strings.HasPrefix(suffix, "id: "+a.cursor(i+1)+"\n") || !strings.HasSuffix(out, suffix) {
			t.Fatalf("duplicate or skipped delivery after %d", i)
		}
	}
	run("GET", stream, a.cursor(8), 204)
	run("GET", stream, "another-run:0:1", 410)
	run("GET", stream, a.cursor(9), 410)
	run("GET", stream, "hello", 400)
	var d replay.Report
	if err = json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	d.Events[2].Active = []string{"A"}
	corrupted, _ := json.Marshal(d)
	if _, err = load(corrupted); err == nil {
		t.Fatal("accepted altered snapshot")
	}
}
