package live

import (
	"testing"
	"time"
)

func TestDurationWindow(t *testing.T) {
	var d Durations
	for i := 0; i < 300; i++ {
		d.Add(time.Duration(i) * time.Millisecond)
	}
	v := d.Add(300 * time.Millisecond)
	if v["n"] != 256 || v["p50"] != float64(172) || v["p95"] != float64(288) || v["p99"] != float64(298) {
		t.Fatal(v)
	}
}
