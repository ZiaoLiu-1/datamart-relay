package monitor

import (
	"context"
	"datamart-relay/internal/live"
	"datamart-relay/internal/material"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"net/http"
	"sort"
	"sync"
	"time"
)

type server struct {
	lastDay                 time.Time
	activeStart             map[int32]int64
	mu                      sync.RWMutex
	client                  *kgo.Client
	meter                   *live.Meter
	j                       *journal
	slots, replays          chan struct{}
	active                  map[string]live.Alert
	version, latency, rates object
	topics                  map[string]object
	days                    []object
	started, updated        time.Time
}

func (s *server) alerts() []live.Alert {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []live.Alert{}
	for _, a := range s.active {
		if a.Expires == nil || time.Now().Before(*a.Expires) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Identifier < out[j].Identifier })
	return out
}
func limited(slots chan struct{}, fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(405)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			fn(w, r)
		default:
			w.Header().Set("Retry-After", "30")
			http.Error(w, "busy", 429)
		}
	}
}
func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	jsonRoute := func(path string, fn func() any) {
		mux.HandleFunc("GET /api/"+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			_ = json.NewEncoder(w).Encode(fn())
		})
	}
	jsonRoute("status", func() any { return s.status() })
	jsonRoute("latency", func() any { s.mu.RLock(); defer s.mu.RUnlock(); return s.latency })
	jsonRoute("daily", func() any { s.mu.RLock(); defer s.mu.RUnlock(); return s.days })
	jsonRoute("alerts/active", func() any { return s.alerts() })
	mux.HandleFunc("GET /api/stream", limited(s.slots, s.j.stream))
	mux.HandleFunc("GET /api/replay", limited(s.replays, s.replay))
	return mux
}
func Run(ctx context.Context, commit string) error {
	c, err := live.New()
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &server{j: newJournal(), client: c, started: time.Now().UTC(), version: version(commit), active: map[string]live.Alert{}, meter: live.NewMeter("api"), slots: make(chan struct{}, 64), replays: make(chan struct{}, 2)}
	if err = s.j.load(); err != nil {
		return err
	}
	init, finish := context.WithTimeout(ctx, 120*time.Second)
	s.active, s.activeStart, err = material.Snapshot(init, c)
	finish()
	if err != nil {
		return err
	}
	s.statistics(time.Now().UTC())
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case at := <-ticker.C:
				s.statistics(at.UTC())
			}
		}
	}()
	go s.collect(ctx)
	srv := http.Server{Addr: ":8080", Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192}
	done := make(chan error, 2)
	go func() { done <- s.read(ctx) }()
	go func() { done <- srv.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err = <-done:
	}
	_ = srv.Close()
	return err
}
