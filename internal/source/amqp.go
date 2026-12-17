package source

import (
	"context"
	"errors"
	"regexp"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const Binding = "v02.post.*.WXO-DD.alerts.cap.#"
const ObservationBinding = "v02.post.*.WXO-DD.observations.swob-ml.#"

// Subscribe runs a single bounded, manual-ack subscription. A stable suffix
// lets this instance reconnect to the same queue within its idle lifetime.
func Subscribe(ctx context.Context, suffix, binding string, process func(amqp.Delivery) error) error {
	if !regexp.MustCompile(`^[a-z0-9-]{6,48}$`).MatchString(suffix) {
		return errors.New("invalid queue suffix")
	}
	if binding != Binding && binding != ObservationBinding {
		return errors.New("unexpected subscription binding")
	}
	// The public broker specifies the same anonymous identity for both fields.
	const identity = "anonymous"
	conn, err := amqp.DialConfig("amqps://dd.weather.gc.ca:5671/", amqp.Config{
		SASL:       []amqp.Authentication{&amqp.PlainAuth{Username: identity, Password: identity}},
		Dial:       amqp.DefaultDial(8 * time.Second),
		Heartbeat:  15 * time.Second,
		Properties: amqp.Table{"product": "DatamartRelay", "information": "https://ziaoliu.io/pages/datamart-relay/"},
	})
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(3 * time.Second)) }()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	// Observation probes must not leave a high-volume queue collecting
	// unconsumed messages after the one-record test finishes.
	ephemeral := binding == ObservationBinding
	if ephemeral {
		suffix = "swob-" + suffix
	}
	q, err := ch.QueueDeclare("q_anonymous.subscribe.datamart-relay."+suffix, !ephemeral, ephemeral, ephemeral, false, amqp.Table{"x-expires": int32(600000)})
	if err != nil {
		return err
	}
	if err := ch.QueueBind(q.Name, binding, "xpublic", false, nil); err != nil {
		return err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.ConsumeWithContext(ctx, q.Name, "datamart-relay", false, true, false, false, nil)
	if err != nil {
		return err
	}
	select {
	case d, ok := <-deliveries:
		if !ok {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errors.New("delivery channel closed")
		}
		return process(d)
	case <-ctx.Done():
		return ctx.Err()
	}
}
