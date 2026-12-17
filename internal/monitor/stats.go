package monitor

import (
	"datamart-relay/internal/live"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type object = map[string]any
type sample struct {
	at               int64
	ms               [3]float64
	gap              int64
	alert, duplicate bool
}

func measure(e event, gap int64) sample {
	s := sample{at: e.Read.UnixMilli(), gap: gap, duplicate: e.Duplicate, alert: e.Kind == "alerts"}
	if e.RequeuedFrom != "" {
		s.ms = [3]float64{math.NaN(), math.NaN(), math.NaN()}
		return s
	}
	s.ms = [3]float64{float64(e.Received.Sub(e.Published)) / 1e6, math.NaN(), math.NaN()}
	if e.Ack != nil {
		s.ms[1] = float64(e.Ack.Sub(e.Received)) / 1e6
		// The consumer may receive a record before the producer's response
		// reaches the other socket. Preserve this signed observation.
		s.ms[2] = float64(e.Read.Sub(*e.Ack)) / 1e6
	}
	return s
}
func percentiles(data []float64) object {
	n := len(data)
	if n == 0 {
		return object{"n": 0}
	}
	sort.Float64s(data)
	q := func(p int) float64 { return math.Round(data[(p*n-1)/100]*1000) / 1000 }
	return object{"n": n, "p50": q(50), "p95": q(95), "p99": q(99)}
}
func summarize(rows []sample) object {
	res := object{}
	for _, kind := range []string{"obs", "alerts"} {
		fields := object{}
		for i, key := range []string{"source_bridge", "bridge_kafka", "kafka_api"} {
			v := make([]float64, 0)
			for _, r := range rows {
				if r.alert == (kind == "alerts") && !math.IsNaN(r.ms[i]) {
					v = append(v, r.ms[i])
				}
			}
			fields[key] = percentiles(v)
		}
		res[kind] = fields
	}
	return res
}
func since(rows []sample, t time.Time) []sample {
	n := sort.Search(len(rows), func(i int) bool { return rows[i].at >= t.UnixMilli() })
	return rows[n:]
}
func daily(rows []sample, day time.Time, reconnects int64) object {
	var alerts, dups, gaps int64
	for _, s := range rows {
		if s.alert {
			alerts++
		}
		if s.duplicate {
			dups++
		}
		gaps += s.gap
	}
	return object{"date": day.Format(time.DateOnly), "alerts": alerts, "obs": int64(len(rows)) - alerts, "duplicates": dups, "gaps": gaps, "reconnects": reconnects, "latency": summarize(rows)}
}
func dailyFiles() []object {
	files, _ := filepath.Glob(filepath.Join(live.Dir(), "daily-*.json"))
	out := []object{}
	for i := len(files) - 1; i >= max(0, len(files)-90); i-- {
		b, err := os.ReadFile(files[i])
		var m object
		if err == nil && json.Unmarshal(b, &m) == nil {
			out = append(out, m)
		}
	}
	return out
}
func num(m object, k string) int64 { v, _ := m[k].(float64); return int64(v) }
func (s *server) statistics(now time.Time) {
	j := s.j
	j.mu.Lock()
	j.samples = since(j.samples, now.Add(-25*time.Hour))
	// Samples never change after append. Limit the view so concurrent writes
	// past the end cannot be observed by the quantile calculation.
	rows := j.samples[:len(j.samples):len(j.samples)]
	j.mu.Unlock()
	latency := object{"1h": summarize(since(rows, now.Add(-time.Hour))), "24h": summarize(since(rows, now.Add(-24*time.Hour)))}
	day := now.UTC().Truncate(24 * time.Hour)
	// Finalize yesterday including its final seconds, even after a short outage.
	if now.Sub(day) < time.Hour && s.lastDay != day {
		yesterday := day.Add(-24 * time.Hour)
		name := "daily-" + yesterday.Format(time.DateOnly)
		if old := live.Read(name); len(old) > 0 {
			full := since(rows, yesterday)
			prev := daily(full[:len(full)-len(since(full, day))], yesterday, num(old, "reconnects"))
			prev["reconnect_base"] = old["reconnect_base"]
			if live.Write(name, prev) == nil {
				s.lastDay = day
			}
		}
	}
	key := "daily-" + day.Format(time.DateOnly)
	prev := live.Read(key)
	total := num(live.Read("bridge"), "reconnects")
	base := num(prev, "reconnect_base")
	if len(prev) == 0 {
		base = total
	}
	report := daily(since(rows, day), day, max(0, total-base))
	report["reconnect_base"] = base
	if err := live.Write(key, report); err != nil {
		s.meter.Add("disk_errors", 1)
	}
	s.mu.Lock()
	s.latency = latency
	s.days = dailyFiles()
	s.mu.Unlock()
	// Keep long-term daily summaries. Short-lived receipts are private.
	for _, pattern := range []string{"acks-", "events-"} {
		files, _ := filepath.Glob(filepath.Join(live.Dir(), pattern+"*"))
		for _, f := range files {
			t, err := time.Parse(hourFmt, filepath.Base(f)[len(pattern):])
			if err == nil && now.Sub(t) > 27*time.Hour {
				_ = os.Remove(f)
			}
		}
	}
}
