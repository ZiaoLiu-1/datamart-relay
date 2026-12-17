package intake

import (
	"context"
	"errors"
	"log"
	"time"

	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
)

// A temporary third channel consumes the durable old queue. No bindings
// are removed until both new queues are bound, and each leg stays bound
// until a real write for that new queue has been acknowledged by Kafka.
func (b *relay) migrate(ctx context.Context, ch *amqp.Channel, name, consumer string, forward func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- forward(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	bindings := map[string]string{"alerts": source.Binding, "obs": source.ObservationBinding}
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		b.mu.Lock()
		ready := b.connected["alerts"] && b.connected["obs"]
		b.mu.Unlock()
		if !ready {
			continue
		}
		for role, binding := range bindings {
			if b.m.Get("overlap_"+role+"_forwarded") < 1 {
				continue
			}
			if err := ch.QueueUnbind(name, binding, b.exchange, nil); err != nil {
				return err
			}
			b.m.Set("legacy_"+role+"_unbound_at", time.Now().UTC())
			delete(bindings, role)
			log.Printf("legacy %s binding removed after Kafka confirmation", role)
		}
		if len(bindings) > 0 {
			continue
		}
		b.m.Set("legacy_unbound_at", time.Now().UTC())
		break
	}
	for {
		state, err := ch.QueueInspect(name)
		if err != nil {
			return err
		}
		b.m.Set("legacy_remaining", state.Messages)
		if state.Messages == 0 {
			break
		}
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	// Empty ready depth does not include in-flight deliveries. Cancel the
	// subscription, drain its buffered deliveries, then fence the final ACKs
	// with a synchronous inspect on this same channel before conditional delete.
	if err := ch.Cancel(consumer, false); err != nil {
		return err
	}
	err := <-done
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !errors.Is(err, errClosed) || b.m.Get("legacy_in_flight") != 0 {
		return err
	}
	state, err := ch.QueueInspect(name)
	if err != nil {
		return err
	}
	if state.Messages != 0 || state.Consumers != 0 {
		return errors.New("legacy queue still busy")
	}
	b.m.Set("legacy_drained_at", time.Now().UTC())
	if _, err := ch.QueueDelete(name, true, true, false); err != nil {
		return err
	}
	b.m.Set("legacy_deleted_at", time.Now().UTC())
	b.m.Set("legacy_retired", 1)
	log.Print("legacy queue drained and conditionally deleted")
	return nil
}
