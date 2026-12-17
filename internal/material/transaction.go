package material

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// One reader owns all CAP partitions. A rebalance or uncertain commit is a
// hard boundary. Exit, discard the speculative state and restore on restart.
func (w *writer) transactionLoop(ctx context.Context, tx *kgo.GroupTransactSession) error {
	for ctx.Err() == nil {
		inputs, outputs, err := w.batch(ctx, tx.PollRecords)
		if err != nil {
			return err
		}
		if len(inputs) == 0 && len(outputs) == 0 {
			continue
		}

		// End(TryCommit) includes the offsets of exactly the polled inputs.
		// Idle expiry ticks can also produce tombstones without fresh input.
		if err = tx.Begin(); err != nil {
			return err
		}
		if len(outputs) > 0 {
			if err = tx.ProduceSync(ctx, outputs...).FirstErr(); err != nil {
				stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, _ = tx.End(stop, kgo.TryAbort)
				cancel()
				return fmt.Errorf("produce active changes: %w", err)
			}
		}
		committed, err := tx.End(ctx, kgo.TryCommit)
		if err != nil {
			return fmt.Errorf("commit active changes: %w", err)
		}
		if !committed {
			return errors.New("materializer transaction aborted; reload state")
		}
		w.recordCommit(inputs, outputs)
	}
	return ctx.Err()
}
