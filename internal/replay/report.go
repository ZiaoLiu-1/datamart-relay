package replay

import (
	"fmt"
	"slices"
	"time"
)

// Event separates CAP's virtual clock from actual elapsed times. ProducedMS
// is observed after ProduceSync returns, ConsumedMS after the affected group
// applies the record. Offset is assigned by the broker, not by the fixture.
type Event struct {
	Seq           int        `json:"seq"`
	ID            string     `json:"id"`
	Type          string     `json:"type"`
	References    []string   `json:"references"`
	Sent          time.Time  `json:"sent"`
	Expires       *time.Time `json:"expires"`
	Partition     int32      `json:"partition"`
	Offset        int64      `json:"offset"`
	Active        []string   `json:"active"`
	LegacyActive  []string   `json:"legacy_active"`
	RebuiltActive []string   `json:"rebuilt_active"`
	Offline       bool       `json:"offline"`
	Outcome       string     `json:"outcome"`
	ProducedMS    float64    `json:"produced_ms"`
	ConsumedMS    float64    `json:"consumed_ms"`
	BaselineMS    float64    `json:"baseline_ms"`
	SHA256        string     `json:"sha256"`
}

type Recovery struct {
	CommittedOffset int64   `json:"committed_offset"`
	ResumedOffset   int64   `json:"resumed_offset"`
	TargetOffset    int64   `json:"target_offset"`
	Backlog         int64   `json:"backlog"`
	CatchUpMS       float64 `json:"catch_up_ms"`
	OfflineMS       float64 `json:"offline_ms"`
	StoppedMS       float64 `json:"stopped_ms"`
	RestartedMS     float64 `json:"restarted_ms"`
	CaughtUpMS      float64 `json:"caught_up_ms"`
	CheckpointSHA   string  `json:"checkpoint_sha256"`
}

type TransactionProof struct {
	BeforeAbort      int64    `json:"before_abort_offset"`
	AfterAbort       int64    `json:"after_abort_offset"`
	Reprocessed      int64    `json:"reprocessed_offset"`
	FinalOffset      int64    `json:"final_offset"`
	AbortedOffset    int64    `json:"aborted_output_offset"`
	CommittedReads   []int64  `json:"read_committed_offsets"`
	UncommittedReads []int64  `json:"read_uncommitted_offsets"`
	Restored         []string `json:"restored_active"`
}

type Report struct {
	Schema            int                `json:"schema"`
	RecordedAt        time.Time          `json:"recorded_at"`
	AsOf              time.Time          `json:"as_of"`
	Input             string             `json:"input"`
	Engine            string             `json:"engine"`
	Brokers           int                `json:"brokers"`
	Partitions        int                `json:"partitions"`
	ReplicationFactor int                `json:"replication_factor"`
	Go                string             `json:"go"`
	Platform          string             `json:"platform"`
	FranzGo           string             `json:"franz_go"`
	Verified          bool               `json:"verified"`
	Deliveries        int                `json:"deliveries"`
	Unique            int                `json:"unique_messages"`
	Duplicates        int                `json:"duplicates"`
	Missing           int                `json:"missing"`
	Mismatches        int                `json:"mismatches"`
	Expected          []string           `json:"expected"`
	Baseline          []string           `json:"baseline"`
	Resumed           []string           `json:"resumed"`
	Legacy            []string           `json:"legacy"`
	Rebuilt           []string           `json:"rebuilt"`
	LegacyExtras      []string           `json:"legacy_extras"`
	Recovery          Recovery           `json:"recovery"`
	Events            []Event            `json:"events"`
	ReadOffsets       map[string][]int64 `json:"read_offsets"`
	GapMS             float64            `json:"configured_gap_ms"`
	UnstableRetries   int                `json:"unstable_offset_retries"`
	EndOffsets        map[string]int64   `json:"end_offsets"`
	Transactions      *TransactionProof  `json:"transactions,omitempty"`
}

// Refuse to emit a successful run if any reader skipped, substituted or
// reordered a record, or if the known-bad implementation passed the oracle.
func (r *Report) verify() error {
	r.Verified = false
	docs := Fixture()
	if len(r.Events) != len(docs) || len(docs) != len(oracle) {
		return fmt.Errorf("incomplete run: got %d events", len(r.Events))
	}
	r.Deliveries = len(r.Events)
	r.Expected = slices.Clone(oracle[len(oracle)-1])
	rec := r.Recovery
	if rec.CommittedOffset != 3 || rec.ResumedOffset != rec.CommittedOffset || rec.TargetOffset != 8 || rec.Backlog != 5 {
		return fmt.Errorf("unexpected restart boundary: %+v", rec)
	}
	r.Missing, r.Mismatches = 0, 0
	for i, e := range r.Events {
		if !slices.Contains(r.ReadOffsets["resumed"], e.Offset) {
			r.Missing++
		}
		if !slices.Equal(e.Active, oracle[i]) || !slices.Equal(e.RebuiltActive, oracle[i]) {
			r.Mismatches++
		}
		if e.Seq != i+1 || e.Partition != 0 || e.Offset != int64(i) || e.SHA256 != digest(docs[i]) || e.Offline != (i >= 3 && i < 8) {
			return fmt.Errorf("trace mismatch at delivery %d", i+1)
		}
		if e.ProducedMS > e.ConsumedMS || e.ProducedMS > e.BaselineMS ||
			(e.Offline && (e.ProducedMS < rec.StoppedMS || e.ProducedMS > rec.RestartedMS || e.ConsumedMS < rec.RestartedMS)) {
			return fmt.Errorf("non-causal trace at delivery %d", i+1)
		}
	}
	for _, name := range []string{"baseline", "resumed", "legacy", "rebuilt"} {
		if len(r.ReadOffsets[name]) != r.Deliveries {
			return fmt.Errorf("%s incomplete read manifest", name)
		}
		for i, actual := range r.ReadOffsets[name] {
			if actual != r.Events[i].Offset {
				return fmt.Errorf("%s unexpected offset %d at delivery %d", name, actual, i+1)
			}
		}
		if r.EndOffsets[name] != int64(r.Deliveries) {
			return fmt.Errorf("%s did not reach fixed end", name)
		}
	}
	if r.Missing != 0 || r.Mismatches != 0 || r.Unique != 8 || r.Duplicates != 1 || !slices.Equal(r.Baseline, r.Expected) || !slices.Equal(r.Resumed, r.Expected) || !slices.Equal(r.Rebuilt, r.Expected) {
		return fmt.Errorf("failed positive control, expected %v, got %v, %v, %v", r.Expected, r.Baseline, r.Resumed, r.Rebuilt)
	}
	r.LegacyExtras = nil
	for _, id := range r.Legacy {
		if !slices.Contains(r.Expected, id) {
			r.LegacyExtras = append(r.LegacyExtras, id)
		}
	}
	if !slices.Equal(r.Legacy, []string{"B", "E", "G", "U"}) {
		return fmt.Errorf("negative control failed: got %v, want two stale messages E and U in addition to B and G", r.Legacy)
	}
	r.Verified = true
	return nil
}
