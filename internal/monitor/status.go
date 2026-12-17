package monitor

import (
	"context"
	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kadm"
	"os"
	"runtime"
	"runtime/debug"
	"time"
)

func version(commit string) object {
	v := object{"commit": commit, "go": runtime.Version(), "cluster": os.Getenv("KAFKA_CLUSTER"), "region": os.Getenv("KAFKA_REGION")}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/twmb/franz-go" {
				v["franz_go"] = dep.Version
			}
		}
	}
	return v
}
func (s *server) offsets(ctx context.Context) (map[string]object, error) {
	a := kadm.NewClient(s.client)
	end, err := a.ListEndOffsets(ctx, live.Alerts, live.Obs, live.CAP, live.Active, live.Quarantine)
	if err != nil {
		return nil, err
	}
	if err = end.Error(); err != nil {
		return nil, err
	}
	ts := map[string]object{}
	for topic, n := range partitions {
		group := map[string]string{live.Alerts: live.FetchGroup, live.CAP: live.MaterialGroup}[topic]
		var g kadm.OffsetResponses
		if group != "" {
			g, err = a.FetchOffsetsForTopics(ctx, group, topic)
			if err != nil {
				return nil, err
			}
		}
		ends := make([]int64, n)
		lag := []int64{}
		for p := int32(0); p < n; p++ {
			ends[p] = end[topic][p].Offset
			if topic == live.Quarantine {
				group = "manual requeue"
				continue
			}
			if topic == live.Active {
				continue
			} // compacted stream contains skipped transaction markers
			at := s.j.position(topic, p)
			if group != "" {
				at = max(0, g[topic][p].At)
			}
			lag = append(lag, max(0, ends[p]-at))
		}
		if group == "" {
			group = "direct reader"
		}
		ts[topic] = object{"end": ends, "group": group, "lag": lag}
	}
	return ts, nil
}

type snapshot struct {
	at     time.Time
	counts map[string]int64
}

func (s *server) collect(ctx context.Context) {
	var history []snapshot
	for ctx.Err() == nil {
		now := time.Now().UTC()
		b, f, m, a := live.Read("bridge"), live.Read("fetcher"), live.Read("materializer"), live.Read("api")
		counts := map[string]int64{"received": num(b, "received"), "forwarded": num(b, "forwarded"), "verified": num(f, "verified"), "processed": num(m, "processed"), "read": num(a, "read"), "obs": num(a, "obs"), "alerts": num(a, "alerts"), "writes": num(m, "writes")}
		history = append(history, snapshot{now, counts})
		for len(history) > 1 && now.Sub(history[1].at) >= time.Minute {
			history = history[1:]
		}
		rate := object{}
		for k, n := range counts {
			rate[k] = float64(n-history[0].counts[k]) / max(1.0, now.Sub(history[0].at).Seconds())
		}
		q, cancel := context.WithTimeout(ctx, 9*time.Second)
		topics, err := s.offsets(q)
		cancel()
		s.mu.Lock()
		s.rates = rate
		if err == nil {
			for topic, meta := range topics {
				switch topic {
				case live.Obs:
					meta["last_at"] = a["last_obs"]
					meta["rate"] = rate["obs"]
				case live.Alerts:
					meta["last_at"] = a["last_alerts"]
					meta["rate"] = rate["alerts"]
				case live.CAP:
					meta["last_at"] = f["last_at"]
					meta["rate"] = rate["verified"]
				case live.Active:
					meta["last_at"] = m["last_at"]
					meta["rate"] = rate["writes"]
				}
			}
			s.topics = topics
			s.updated = now
		} else {
			s.meter.Add("offset_errors", 1)
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}
func (s *server) status() object {
	now := time.Now().UTC()
	m := map[string]object{}
	for _, role := range []string{"bridge", "fetcher", "materializer", "api"} {
		o := live.Read(role)
		hb, _ := o["heartbeat"].(string)
		t, _ := time.Parse(time.RFC3339Nano, hb)
		ok := now.Sub(t) < 6*time.Second
		o["online"] = ok
		if role == "bridge" && o["connected"] == true {
			o["produce_error"] = nil
		}
		if role == "bridge" && !ok {
			o["connections"] = 0
			o["connected"] = false
		}
		m[role] = o
	}
	m["api"]["clients"] = len(s.slots)
	bridgeStatus(m["bridge"], m["api"])
	s.mu.RLock()
	defer s.mu.RUnlock()
	return object{"now": now, "started": s.started, "version": s.version, "clock": object{"synchronized": synced(), "checked_at": now, "method": "Linux adjtimex"}, "bridge": m["bridge"], "fetcher": m["fetcher"], "materializer": m["materializer"], "api": m["api"], "rates": s.rates, "topics": s.topics, "offsets_at": s.updated, "recent": s.j.recent(), "queue_expiry_basis": "Broker-accepted x-expires (ms), server policy not observable", "kafka_ok": now.Sub(s.updated) < 30*time.Second}
}

func bridgeStatus(b, api object) {
	queues := map[string]object{}
	for _, role := range []string{"alerts", "obs"} {
		q := object{}
		for _, key := range []string{"queue_name", "queue_expires_ms", "received", "forwarded", "last_at", "prefetch", "in_flight_limit", "in_flight", "connected", "quarantined", "oversized", "duplicates", "redelivered", "declared_at", "backlog_at_declare"} {
			q[key] = b[role+"_"+key]
		}
		if b["connections"] == 0 || b["online"] != true {
			q["connected"] = false
		}
		queues[role] = q
	}
	b["queues"] = queues
	counts := object{"started_at": b["deployment_started_at"]}
	for _, field := range []string{"reconnects", "redelivered", "duplicates", "quarantined", "oversized"} {
		counts[field] = num(b, field) - num(b, "base_"+field)
	}
	counts["requeued"] = num(api, "requeued") - num(api, "base_requeued")
	b["deployment"] = counts
	api["requeued"] = num(api, "requeued")
}
