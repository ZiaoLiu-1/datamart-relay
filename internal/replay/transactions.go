package replay

import (
	"context"
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Kafka-local boundary only. Each transaction atomically publishes the full
// small checkpoint and advances the input group. The second transaction
// intentionally aborts after the broker acknowledges its output. We discard
// that entire session, restore the prior committed checkpoint, and try again.
func (x *experiment) transactionTrial(ctx context.Context) error {
	out := x.topic + "-checkpoints"
	policy := "compact"
	if _, err := x.admin.CreateTopic(ctx, 1, x.cfg.Replicas, map[string]*string{"cleanup.policy": &policy}, out); err != nil {
		return err
	}
	defer x.cleanup(out)
	t := &TransactionProof{}
	session := func() (*kgo.GroupTransactSession, error) {
		return kgo.NewGroupTransactSession(append(x.groupOpts("tx"), kgo.TransactionalID(x.topic+"-writer"))...)
	}
	tx, err := session()
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil {
			tx.Close()
		}
	}()
	state := NewState()
	prefix, err := x.writeCheckpoint(ctx, tx, state, out, 0, 5, kgo.TryCommit)
	if err != nil {
		return fmt.Errorf("commit prefix: %w", err)
	}
	if t.BeforeAbort, err = x.committed(ctx, "tx", 5); err != nil {
		return err
	}
	aborted, err := x.writeCheckpoint(ctx, tx, state, out, 5, 6, kgo.TryAbort)
	if err != nil {
		return fmt.Errorf("inject abort: %w", err)
	}
	t.AbortedOffset = aborted.Offset
	tx.Close()
	tx, state = nil, nil
	if t.AfterAbort, err = x.committed(ctx, "tx", t.BeforeAbort); err != nil {
		return err
	}
	_, checkpoint, err := x.readCheckpoints(ctx, out, kgo.ReadCommitted(), prefix.Offset)
	if err != nil {
		return fmt.Errorf("read prefix: %w", err)
	}
	if digest(checkpoint) != digest(prefix.Value) {
		return fmt.Errorf("prefix checkpoint digest changed")
	}
	state, err = restore(checkpoint, t.AfterAbort)
	if err != nil {
		return err
	}
	tx, err = session()
	if err != nil {
		return err
	}
	final, err := x.writeCheckpoint(ctx, tx, state, out, int(t.AfterAbort), len(x.report.Events), kgo.TryCommit)
	if err != nil {
		return fmt.Errorf("resume from checkpoint: %w", err)
	}
	// writeCheckpoint verifies each actual offset against the input manifest.
	t.Reprocessed = x.report.Events[t.AfterAbort].Offset
	if t.FinalOffset, err = x.committed(ctx, "tx", int64(len(x.report.Events))); err != nil {
		return err
	}
	t.CommittedReads, checkpoint, err = x.readCheckpoints(ctx, out, kgo.ReadCommitted(), final.Offset)
	if err != nil {
		return err
	}
	t.UncommittedReads, _, err = x.readCheckpoints(ctx, out, kgo.ReadUncommitted(), final.Offset)
	if err != nil {
		return err
	}
	if !slices.Equal(t.CommittedReads, []int64{prefix.Offset, final.Offset}) ||
		!slices.Equal(t.UncommittedReads, []int64{prefix.Offset, aborted.Offset, final.Offset}) {
		return fmt.Errorf("isolation mismatch: committed %v, uncommitted %v", t.CommittedReads, t.UncommittedReads)
	}
	restored, err := restore(checkpoint, t.FinalOffset)
	if err != nil {
		return err
	}
	t.Restored = labels(restored.Active(asOf))
	if !slices.Equal(t.Restored, oracle[len(oracle)-1]) {
		return fmt.Errorf("final checkpoint mismatch: %v", t.Restored)
	}
	x.report.Transactions = t
	return nil
}

func (x *experiment) writeCheckpoint(ctx context.Context, tx *kgo.GroupTransactSession, s *State, out string, from, to int, commit kgo.TransactionEndTry) (*kgo.Record, error) {
	for i := from; i < to; i++ {
		r, err := nextRecord(ctx, tx)
		if err != nil {
			return nil, err
		}
		e := x.report.Events[i]
		if r.Topic != x.topic || r.Partition != e.Partition || r.Offset != e.Offset || digest(r.Value) != e.SHA256 {
			return nil, fmt.Errorf("unexpected input for checkpoint %d at offset %d", i, r.Offset)
		}
		if _, _, err = s.Apply(r.Value, asOf); err != nil {
			return nil, err
		}
		if !slices.Equal(labels(s.Active(asOf)), oracle[i]) {
			return nil, fmt.Errorf("unexpected transactional view at %d", i)
		}
	}
	b, err := s.snapshot(x.report.Events[to-1].Offset + 1)
	if err != nil {
		return nil, err
	}
	if err = tx.Begin(); err != nil {
		return nil, err
	}
	r, err := tx.ProduceSync(ctx, &kgo.Record{Topic: out, Key: []byte("checkpoint"), Value: b}).First()
	if err != nil {
		_, _ = tx.End(ctx, kgo.TryAbort)
		return nil, err
	}
	done, err := tx.End(ctx, commit)
	if err != nil {
		return nil, err
	}
	if done != bool(commit) {
		return nil, fmt.Errorf("transaction committed=%t, expected %t", done, commit)
	}
	return r, nil
}

// Stop on the last known producer offset rather than on an idle timeout.
// Control records can leave gaps between visible data offsets.
func (x *experiment) readCheckpoints(ctx context.Context, topic string, level kgo.IsolationLevel, last int64) ([]int64, []byte, error) {
	c, err := kgo.NewClient(kgo.SeedBrokers(x.cfg.Brokers...), kgo.FetchIsolationLevel(level),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return nil, nil, err
	}
	defer c.Close()
	var offsets []int64
	for {
		r, err := nextRecord(ctx, c)
		if err != nil {
			return nil, nil, err
		}
		if r.Offset > last || string(r.Key) != "checkpoint" {
			return nil, nil, fmt.Errorf("unexpected checkpoint offset %d", r.Offset)
		}
		offsets = append(offsets, r.Offset)
		if r.Offset == last {
			return offsets, r.Value, nil
		}
	}
}
