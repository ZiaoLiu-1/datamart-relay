package monitor

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

func startSSE(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
}
func send(w http.ResponseWriter, packet string) error {
	c := http.NewResponseController(w)
	_ = c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := fmt.Fprint(w, packet); err != nil {
		return err
	}
	err := c.Flush()
	_ = c.SetWriteDeadline(time.Time{})
	return err
}
func frame(e event) string {
	b, _ := json.Marshal(e)
	return fmt.Sprintf("id: %s\ndata: %s\n\n", e.ID, b)
}

// Last-Event-ID names one point in the API's actual merged order. Restarting
// each partition at the same numeric offset would skip or duplicate events.
// Catch-up and tailing share one cursor. A slow client gets an explicit reset
// after ring eviction, never a silent jump to the newest record.
func (j *journal) stream(w http.ResponseWriter, r *http.Request) {
	startSSE(w)
	j.mu.Lock()
	next := j.count
	if id := r.Header.Get("Last-Event-ID"); id != "" {
		i, ok := j.cursor[id]
		if !ok {
			j.mu.Unlock()
			_ = send(w, "event: reset\ndata: {}\n\n")
			return
		}
		next = i + 1
	}
	j.mu.Unlock()
	if send(w, ": connected\n\n") != nil {
		return
	}
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		j.mu.Lock()
		if j.count-next > capacity {
			j.mu.Unlock()
			_ = send(w, "event: reset\ndata: {}\n\n")
			return
		}
		if next < j.count {
			e := j.ring[next%capacity]
			next++
			j.mu.Unlock()
			if send(w, frame(e)) != nil {
				return
			}
			continue
		}
		wake := j.notify
		j.mu.Unlock()
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
			if send(w, ": heartbeat\n\n") != nil {
				return
			}
		case <-wake:
		}
	}
}
