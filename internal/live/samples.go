package live

import (
	"slices"
	"time"
)

// Durations describes the latest completed operations, not a time-weighted
// SLA. A zero sample count is distinct from a measured zero milliseconds.
type Durations struct{ ms []float64 }

func (d *Durations) Add(elapsed time.Duration) map[string]any {
	d.ms = append(d.ms, float64(elapsed.Microseconds())/1000)
	if len(d.ms) > 256 {
		d.ms = d.ms[len(d.ms)-256:]
	}
	sorted := slices.Clone(d.ms)
	slices.Sort(sorted)
	n := len(sorted)
	q := func(p int) float64 { return sorted[(n*p-1)/100] }
	return map[string]any{"n": n, "p50": q(50), "p95": q(95), "p99": q(99)}
}
