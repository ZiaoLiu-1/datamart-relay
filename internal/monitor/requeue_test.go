package monitor

import (
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRequeuedEventOutsideLivePercentiles(t *testing.T) {
	at := time.Now()
	r := &kgo.Record{Topic: live.Obs, Timestamp: at.Add(-24 * time.Hour), Headers: []kgo.RecordHeader{{Key: "requeued_from", Value: []byte("dd.notify.quarantine-0:6")}, {Key: "source_queue", Value: []byte("obs")}}}
	e := decode(r, at)
	e.Ack = &at
	if e.RequeuedFrom == "" || e.SourceQueue != "obs" {
		t.Fatal("missing provenance")
	}
	slow := measure(e, 0)
	e.RequeuedFrom = ""
	e.Published = at.Add(-time.Second)
	e.Received = at
	got := summarize([]sample{slow, measure(e, 0)})["obs"].(object)
	for key, v := range got {
		if v.(object)["n"] != 1 {
			t.Fatal(key, v)
		}
	}
	if got["source_bridge"].(object)["p99"] != 1000.0 {
		t.Fatal(got)
	}
}
func TestQueueStatus(t *testing.T) {
	b := object{"online": true, "alerts_received": float64(3), "obs_received": float64(999), "base_reconnects": float64(10), "reconnects": float64(12)}
	bridgeStatus(b, object{"requeued": float64(4)})
	d := b["deployment"].(object)
	queues := b["queues"].(map[string]object)
	if d["reconnects"] != int64(2) || d["requeued"] != int64(4) || len(queues) != 2 || num(queues["alerts"], "received") != 3 || num(queues["obs"], "received") != 999 {
		t.Fatal(b)
	}
}
