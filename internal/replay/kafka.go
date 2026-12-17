package replay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Brokers      []string
	Replicas     int16
	Gap          time.Duration
	Transactions bool
}

type experiment struct {
	cfg      Config
	producer *kgo.Client
	admin    *kadm.Client
	topic    string
	started  time.Time
	report   Report
}

func (x *experiment) elapsed() float64 { return float64(time.Since(x.started).Microseconds()) / 1000 }

// Run is fail-closed: return no report on a partial response. Every run
// exclusively owns randomly named topics and groups. No offset resets.
func Run(ctx context.Context, c Config) (*Report, error) {
	if len(c.Brokers) == 0 || c.Replicas < 1 || c.Gap < 0 {
		return nil, fmt.Errorf("invalid replay config")
	}
	p, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return nil, err
	}
	defer p.Close()
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	x := &experiment{cfg: c, producer: p, admin: kadm.NewClient(p), topic: "relay-lab-" + hex.EncodeToString(nonce[:])}
	if _, err = x.admin.CreateTopic(ctx, 1, c.Replicas, nil, x.topic); err != nil {
		return nil, fmt.Errorf("create isolated log: %w", err)
	}
	defer x.cleanup(x.topic)
	x.report = Report{
		Schema: 1, AsOf: asOf, Input: "synthetic", Engine: "Apache Kafka",
		Go: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH,
		EndOffsets: make(map[string]int64), ReadOffsets: make(map[string][]int64),
		GapMS: float64(c.Gap) / float64(time.Millisecond),
	}
	if b, ok := debug.ReadBuildInfo(); ok {
		for _, d := range b.Deps {
			if d.Path == "github.com/twmb/franz-go" {
				x.report.FranzGo = d.Version
			}
		}
	}
	if err = x.runReaders(ctx); err != nil {
		return nil, fmt.Errorf("consumer trial: %w", err)
	}
	if c.Transactions {
		if err = x.transactionTrial(ctx); err != nil {
			return nil, fmt.Errorf("transaction trial: %w", err)
		}
	}
	md, err := x.admin.Metadata(ctx, x.topic)
	if err != nil {
		return nil, err
	}
	t := md.Topics[x.topic]
	x.report.Brokers = len(md.Brokers)
	x.report.Partitions = len(t.Partitions)
	x.report.ReplicationFactor = len(t.Partitions[0].Replicas)
	if x.report.Partitions != 1 || x.report.ReplicationFactor != int(c.Replicas) {
		return nil, fmt.Errorf("unexpected log metadata")
	}
	if err = x.report.verify(); err != nil {
		return nil, err
	}
	return &x.report, nil
}

func (x *experiment) cleanup(topic string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Never list or delete other users' groups. If the lab is interrupted,
	// Kafka's offset retention policy is a fallback for orphaned commits.
	if topic == x.topic {
		for _, suffix := range []string{"baseline", "resumed", "legacy", "rebuilt", "tx"} {
			_, _ = x.admin.DeleteGroup(ctx, x.topic+"-"+suffix)
		}
	}
	_, _ = x.admin.DeleteTopic(ctx, topic)
}

func (x *experiment) groupOpts(suffix string) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(x.cfg.Brokers...), kgo.ConsumerGroup(x.topic + "-" + suffix),
		kgo.ConsumeTopics(x.topic), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(100 * time.Millisecond),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	}
}

func (x *experiment) committed(ctx context.Context, suffix string, want int64) (int64, error) {
	// EndTxn may return before the group's transaction marker arrives.
	// For an initial commit, the group scan can omit a pending partition
	// altogether (-1). Both cases are bounded by a short local deadline.
	var os kadm.OffsetResponses
	for attempt := 0; ; attempt++ {
		var err error
		os, err = x.admin.FetchOffsetsForTopics(kadm.RequireStable(ctx), x.topic+"-"+suffix, x.topic)
		v, ok := os.Lookup(x.topic, 0)
		pending := suffix == "tx" && ok && v.At == -1 && attempt < 80
		if err == nil && !pending {
			break
		}
		if err != nil && (!errors.Is(err, kerr.UnstableOffsetCommit) || attempt >= 80) {
			return 0, err
		}
		x.report.UnstableRetries++
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	v, ok := os.Lookup(x.topic, 0)
	if !ok || v.Err != nil || v.At != want {
		return 0, fmt.Errorf("group %s: expected next offset %d, got %d (found=%t, error=%v)", suffix, want, v.At, ok, v.Err)
	}
	return v.At, nil
}

func (x *experiment) end(ctx context.Context) (int64, error) {
	os, err := x.admin.ListEndOffsets(ctx, x.topic)
	if err != nil {
		return 0, err
	}
	v, ok := os.Lookup(x.topic, 0)
	if !ok || v.Err != nil {
		return 0, fmt.Errorf("missing high watermark: %v", v.Err)
	}
	return v.Offset, nil
}

type poller interface {
	PollRecords(context.Context, int) kgo.Fetches
}

func nextRecord(ctx context.Context, c poller) (*kgo.Record, error) {
	for {
		f := c.PollRecords(ctx, 1)
		if err := f.Err(); err != nil {
			return nil, err
		}
		if records := f.Records(); len(records) > 0 {
			return records[0], nil
		}
	}
}

func (x *experiment) publish(ctx context.Context, raw []byte, i int) error {
	if i > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(x.cfg.Gap):
		}
	}
	r, err := x.producer.ProduceSync(ctx, &kgo.Record{Topic: x.topic, Key: []byte(sender), Value: raw}).First()
	if err != nil {
		return err
	}
	if r.Offset != int64(i) || r.Partition != 0 {
		return fmt.Errorf("unexpected append at %d:%d", r.Partition, r.Offset)
	}
	x.report.Events = append(x.report.Events, Event{
		Seq: i + 1, Partition: r.Partition, Offset: r.Offset, Offline: i >= 3 && i < 8,
		ProducedMS: x.elapsed(), SHA256: digest(raw),
	})
	return nil
}

// Every group reads the payload from Kafka. Only verification compares with
// the producer's manifest. Missing, repeated or changed offsets fail the run.
func (x *experiment) process(ctx context.Context, c *kgo.Client, s *State, role string, i int) error {
	r, err := nextRecord(ctx, c)
	if err != nil {
		return err
	}
	e := &x.report.Events[i]
	x.report.ReadOffsets[role] = append(x.report.ReadOffsets[role], r.Offset)
	if r.Topic != x.topic || r.Partition != e.Partition || r.Offset != e.Offset || digest(r.Value) != e.SHA256 {
		return fmt.Errorf("%s diverged at delivery %d: received %d:%d", role, i+1, r.Partition, r.Offset)
	}
	m, outcome, err := s.Apply(r.Value, asOf)
	if err != nil {
		return err
	}
	active := labels(s.Active(asOf))
	if role != "legacy" && !slices.Equal(active, oracle[i]) {
		return fmt.Errorf("delivery %d group %s state %v expected %v", i+1, role, active, oracle[i])
	}
	switch role {
	case "baseline":
		e.BaselineMS = x.elapsed()
	case "resumed":
		e.ConsumedMS = x.elapsed()
		e.Active = active
		e.ID = m.ID.Identifier
		e.Sent = m.ID.Sent
		e.Type = m.MsgType
		e.References = labels(m.References)
		e.Expires = latestExpiry(m.Info)
		e.Outcome = outcome
		if outcome == "duplicate" {
			x.report.Duplicates++
		}
		if i == 3 {
			x.report.Recovery.ResumedOffset = r.Offset
		}
	case "legacy":
		e.LegacyActive = active
	case "rebuilt":
		e.RebuiltActive = active
	}
	return c.CommitRecords(ctx, r)
}

func (x *experiment) runReaders(ctx context.Context) error {
	base, err := kgo.NewClient(x.groupOpts("baseline")...)
	if err != nil {
		return err
	}
	defer base.Close()
	reader, err := kgo.NewClient(x.groupOpts("resumed")...)
	if err != nil {
		return err
	}
	defer func() {
		if reader != nil {
			reader.Close()
		}
	}()
	bs, rs := NewState(), NewState()
	docs := Fixture()
	x.started = time.Now()
	x.report.RecordedAt = x.started.UTC()
	rec := &x.report.Recovery
	var saved []byte
	for i, raw := range docs {
		if i == 3 {
			// Controlled clean shutdown. The separate transactional trial
			// below covers the gap between output writes and offset commit.
			saved, err = rs.snapshot(x.report.Events[2].Offset + 1)
			if err != nil {
				return err
			}
			rec.CheckpointSHA = digest(saved)
			reader.Close()
			reader, rs = nil, nil
			rec.StoppedMS = x.elapsed()
			rec.CommittedOffset, err = x.committed(ctx, "resumed", 3)
			if err != nil {
				return err
			}
		}
		if i == 8 {
			rec.TargetOffset, err = x.end(ctx)
			if err != nil {
				return err
			}
			rec.Backlog = rec.TargetOffset - rec.CommittedOffset
			if rec.Backlog != 5 {
				return fmt.Errorf("unexpected backlog %d", rec.Backlog)
			}
			rec.RestartedMS = x.elapsed()
			rec.OfflineMS = math.Round((rec.RestartedMS-rec.StoppedMS)*1000) / 1000
			rs, err = restore(saved, rec.CommittedOffset)
			if err != nil {
				return err
			}
			reader, err = kgo.NewClient(x.groupOpts("resumed")...)
			if err != nil {
				return err
			}
			for j := int(rec.CommittedOffset); j < int(rec.TargetOffset); j++ {
				if err = x.process(ctx, reader, rs, "resumed", j); err != nil {
					return err
				}
			}
			rec.CaughtUpMS = x.elapsed()
			rec.CatchUpMS = math.Round((rec.CaughtUpMS-rec.RestartedMS)*1000) / 1000
			if _, err = x.committed(ctx, "resumed", rec.TargetOffset); err != nil {
				return err
			}
		}
		if err = x.publish(ctx, raw, i); err != nil {
			return err
		}
		if err = x.process(ctx, base, bs, "baseline", i); err != nil {
			return err
		}
		if reader != nil {
			if err = x.process(ctx, reader, rs, "resumed", i); err != nil {
				return err
			}
		}
	}
	x.report.Baseline = labels(bs.Active(asOf))
	x.report.Resumed = labels(rs.Active(asOf))
	x.report.Unique = len(rs.seen)
	end, err := x.end(ctx)
	if err != nil {
		return err
	}
	if end != int64(len(docs)) {
		return fmt.Errorf("unexpected log end %d", end)
	}
	x.report.Legacy, err = x.reread(ctx, "legacy", int(end))
	if err != nil {
		return err
	}
	if _, err = x.committed(ctx, "legacy", end); err != nil {
		return err
	}
	x.report.Rebuilt, err = x.reread(ctx, "rebuilt", int(end))
	if err != nil {
		return err
	}
	for _, role := range []string{"baseline", "resumed", "legacy", "rebuilt"} {
		x.report.EndOffsets[role], err = x.committed(ctx, role, end)
		if err != nil {
			return err
		}
	}
	return nil
}

func (x *experiment) reread(ctx context.Context, role string, end int) ([]string, error) {
	c, err := kgo.NewClient(x.groupOpts(role)...)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	s := NewState()
	s.ignoreCancel = role == "legacy"
	for i := 0; i < end; i++ {
		if err = x.process(ctx, c, s, role, i); err != nil {
			return nil, err
		}
	}
	return labels(s.Active(asOf)), nil
}
