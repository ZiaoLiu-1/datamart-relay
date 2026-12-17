// Command serve exposes a recorded Kafka run over a local read-only HTTP API.
// This is a bounded archive. It does not offer current weather information.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"datamart-relay/internal/replay"
)

type archive struct {
	run  string
	data replay.Report
}

func load(raw []byte) (*archive, error) {
	var d replay.Report
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	docs := replay.Fixture()
	if !d.Verified || d.Schema != 1 || d.Input != "synthetic" || d.Partitions != 1 || len(d.Events) != len(docs) || d.Deliveries != len(docs) || d.AsOf.IsZero() {
		return nil, errors.New("expected a complete, verified single-partition replay")
	}
	state := replay.NewState()
	for i, e := range d.Events {
		doc := docs[i]
		m, out, err := state.Apply(doc, d.AsOf)
		if err != nil {
			return nil, err
		}
		var active, refs []string
		for _, id := range state.Active(d.AsOf) {
			active = append(active, id.Identifier)
		}
		for _, id := range m.References {
			refs = append(refs, id.Identifier)
		}
		if e.Offset != int64(i) || e.Partition != 0 || e.Seq != i+1 || e.ID != m.ID.Identifier ||
			e.SHA256 != fmt.Sprintf("%x", sha256.Sum256(doc)) || e.Type != m.MsgType ||
			!slices.Equal(e.References, refs) || !slices.Equal(active, e.Active) || out != e.Outcome {
			return nil, fmt.Errorf("event %d differs from the replay input", i)
		}
	}
	// Bind offsets to the exact run so an old browser cannot silently resume
	// from the same numeric offset in a different recording.
	hash := sha256.Sum256(raw)
	return &archive{fmt.Sprintf("%x", hash[:12]), d}, nil
}

func (a *archive) cursor(offset int) string { return fmt.Sprintf("%s:0:%d", a.run, offset) }

func (a *archive) active(w http.ResponseWriter, r *http.Request) {
	i := len(a.data.Events) - 1
	q, parseErr := url.ParseQuery(r.URL.RawQuery)
	if parseErr != nil {
		http.Error(w, "malformed query", http.StatusBadRequest)
		return
	}
	if len(q) > 0 {
		n, err := strconv.Atoi(q.Get("offset"))
		if len(q) != 1 || len(q["offset"]) != 1 || err != nil || n < 0 || n > i {
			http.Error(w, "use one valid offset from this recording", http.StatusBadRequest)
			return
		}
		i = n
	}
	e := a.data.Events[i]
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{"mode": "recorded-synthetic", "as_of": a.data.AsOf, "cursor": a.cursor(i), "active": e.Active})
}

func (a *archive) stream(w http.ResponseWriter, r *http.Request) {
	start := 0
	if id := r.Header.Get("Last-Event-ID"); id != "" {
		fields := strings.Split(id, ":")
		if len(fields) != 3 {
			http.Error(w, "invalid cursor", 400)
			return
		}
		offset, err := strconv.Atoi(fields[2])
		if err != nil || offset < 0 {
			http.Error(w, "invalid offset", 400)
			return
		}
		if a.cursor(offset) != id || offset >= len(a.data.Events) {
			http.Error(w, "cursor outside this recording; reload /v1/alerts/active", http.StatusGone)
			return
		}
		start = offset + 1
	}
	if start == len(a.data.Events) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	for i := start; i < len(a.data.Events); i++ {
		e := a.data.Events[i]
		b, err := json.Marshal(e)
		if err != nil {
			return
		}
		if _, err = fmt.Fprintf(w, "id: %s\nevent: delivery\ndata: %s\n\n", a.cursor(i), b); err != nil {
			return
		}
		if rc.Flush() != nil {
			return
		}
	}
	// A native EventSource will receive 204 on its next automatic reconnect.
	fmt.Fprint(w, "event: end\ndata: {}\n\n")
}

func (a *archive) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/alerts/active", a.active)
	mux.HandleFunc("GET /v1/alerts/stream", a.stream)
	return mux
}

func main() {
	path := flag.String("run", "site/run.json", "recorded replay JSON")
	port := flag.Int("port", 8787, "local API port")
	flag.Parse()
	b, err := os.ReadFile(*path)
	if err != nil {
		log.Fatal(err)
	}
	a, err := load(b)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: fmt.Sprintf("127.0.0.1:%d", *port), Handler: a.routes(), ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second}
	log.Printf("Recorded test data only. http://%s/v1/alerts/active", server.Addr)
	log.Fatal(server.ListenAndServe())
}
