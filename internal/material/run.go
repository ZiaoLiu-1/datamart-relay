package material

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kgo"
)

type topology struct{ input, output, group, txnID string }
type counters interface {
	Set(string, any)
	Add(string, int64)
}
type writer struct {
	topology
	meter counters
	state *state
}

// Run uses one fixed transactional ID to fence a previous process. The
// explicit upsert mode must be selected by the operator, never silently on
// an unrelated network, authorization or producer-fencing error.
func Run(ctx context.Context) error {
	return run(ctx, topology{live.CAP, live.Active, live.MaterialGroup, live.TxnID}, os.Getenv("MATERIALIZER_MODE"), live.NewMeter("materializer"))
}

func run(ctx context.Context, t topology, mode string, m counters) error {
	w := writer{topology: t, meter: m}
	opts := []kgo.Opt{
		kgo.ConsumeTopics(t.input), kgo.ConsumerGroup(t.group), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	}
	switch mode {
	case "", "transactional":
		tx, err := kgo.NewGroupTransactSession(live.Options(append(opts, kgo.TransactionalID(t.txnID))...)...)
		if err != nil {
			return err
		}
		defer tx.Close()
		m.Set("mode", "transactional")
		// Initialize the new epoch before scanning alerts.active, so the
		// previous writer cannot later commit a batch behind this snapshot.
		init, cancel := context.WithTimeout(ctx, 45*time.Second)
		_, _, err = tx.Client().ProducerID(init)
		cancel()
		if err != nil {
			return fmt.Errorf("initialize transactional writer: %w", err)
		}
		if err = w.start(ctx, tx.Client()); err != nil {
			return err
		}
		return w.transactionLoop(ctx, tx)
	case "upsert":
		c, err := live.New(opts...)
		if err != nil {
			return err
		}
		defer c.Close()
		m.Set("mode", "upsert")
		if err = w.start(ctx, c); err != nil {
			return err
		}
		return w.upsertLoop(ctx, c)
	default:
		return errors.New("MATERIALIZER_MODE must be transactional or upsert")
	}
}

func (w *writer) start(ctx context.Context, c *kgo.Client) error {
	init, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	s, err := restore(init, c, w.output, true)
	if err != nil {
		return fmt.Errorf("restore active state: %w", err)
	}
	w.state = s
	data, _ := json.Marshal(s.active)
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	w.meter.Set("restore_source", w.output)
	w.meter.Set("restored", len(s.active))
	w.meter.Set("active", len(s.active))
	w.meter.Set("restore_sha256", hash)
	log.Printf("materializer restored from %s rows=%d sha256=%s", w.output, len(s.active), hash)
	return nil
}

func (w *writer) batch(ctx context.Context, poll func(context.Context, int) kgo.Fetches) ([]*kgo.Record, []*kgo.Record, error) {
	tick, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	f := poll(tick, 32)
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if err := f.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return nil, nil, err
	}
	now := time.Now().UTC()
	inputs := f.Records()
	outputs := w.state.expire(now)
	for _, r := range inputs {
		writes, err := w.state.apply(r, now)
		if err != nil {
			return nil, nil, err
		}
		outputs = append(outputs, writes...)
	}
	for _, out := range outputs {
		out.Topic = w.output
	}
	return inputs, outputs, nil
}

func (w *writer) recordCommit(inputs, outputs []*kgo.Record) {
	w.meter.Add("processed", int64(len(inputs)))
	w.meter.Add("writes", int64(len(outputs)))
	w.meter.Set("active", len(w.state.active))
	w.meter.Set("last_at", time.Now().UTC())
}

// In fallback mode a crash between the two operations can repeat a write.
// Stable keys and idempotent removal make that repeat safe for this view.
func (w *writer) upsertLoop(ctx context.Context, c *kgo.Client) error {
	for ctx.Err() == nil {
		in, out, err := w.batch(ctx, c.PollRecords)
		if err != nil {
			return err
		}
		if len(in) == 0 && len(out) == 0 {
			continue
		}
		if len(out) > 0 {
			if err = c.ProduceSync(ctx, out...).FirstErr(); err != nil {
				return err
			}
		}
		if len(in) > 0 {
			if err = c.CommitRecords(ctx, in...); err != nil {
				return err
			}
		}
		w.recordCommit(in, out)
	}
	return ctx.Err()
}
