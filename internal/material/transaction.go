package material

import (
	"context"
	"datamart-relay/internal/live"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// One reader owns all CAP partitions. A rebalance or uncertain commit is a
// hard boundary. Exit, discard the speculative state and restore on restart.
func (w *writer) transactionLoop(ctx context.Context, tx *kgo.GroupTransactSession) error {
	var committedBatches live.Durations
	for ctx.Err() == nil {
		inputs, outputs, err := w.batch(ctx, tx.PollRecords)
		if err != nil {
			return err
		}
		if len(outputs) == 0 {
			// A duplicate, retired target or test alert has no output to
			// commit atomically. Advance just the input group's next offsets.
			if len(inputs) > 0 {
				if err = tx.Client().CommitRecords(ctx, inputs...); err != nil {
					return fmt.Errorf("commit unchanged inputs: %w", err)
				}
				w.recordCommit(inputs, nil)
			}
			continue
		}

		// End(TryCommit) includes the offsets of exactly the polled inputs.
		// Idle expiry ticks can also produce tombstones without fresh input.
		begin := time.Now()
		if err = tx.Begin(); err != nil {
			return err
		}
		if err = tx.ProduceSync(ctx, outputs...).FirstErr(); err != nil {
			stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = tx.End(stop, kgo.TryAbort)
			cancel()
			return fmt.Errorf("produce active changes: %w", err)
		}
		committed, err := tx.End(ctx, kgo.TryCommit)
		if err != nil {
			return fmt.Errorf("commit active changes: %w", err)
		}
		if !committed {
			return errors.New("materializer transaction aborted; reload state")
		}
		// A mixed batch has one commit duration. Exclude the whole sample.
		if !containsRequeue(inputs) {
			w.meter.Set("commit_ms", committedBatches.Add(time.Since(begin)))
		}
		w.recordCommit(inputs, outputs)
	}
	return ctx.Err()
}

func containsRequeue(inputs []*kgo.Record) bool {
	for _, r := range inputs {
		for _, h := range r.Headers {
			if h.Key == "requeued_from" {
				return true
			}
		}
	}
	return false
}
