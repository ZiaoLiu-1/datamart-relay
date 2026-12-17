package intake

import (
	"strconv"
	"strings"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const maxQuarantineBody = 64 << 10

// Preserve the original delivery for offline inspection and controlled
// requeue. Only explicitly named AMQP fields are copied. In particular, an
// unknown application header must not leak into Kafka or diagnostic output.
func quarantineRecord(d amqp.Delivery, now time.Time, err error, attempts int) *kgo.Record {
	if len(d.Body) > maxQuarantineBody {
		return nil
	}
	reason := rejectionKind(err)
	r := &kgo.Record{
		Topic: live.Quarantine, Timestamp: now, Key: []byte(reason),
		// A zero-length delivery is a real record, not a tombstone.
		Value: append([]byte{}, d.Body...),
		Headers: []kgo.RecordHeader{
			{Key: "routing_key", Value: []byte(d.RoutingKey)},
			{Key: "received_at", Value: []byte(now.UTC().Format(time.RFC3339Nano))},
			{Key: "redelivered", Value: []byte(strconv.FormatBool(d.Redelivered))},
			{Key: "reason", Value: []byte(reason)},
			{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
		},
	}
	var invalid []string
	for _, field := range []string{"sum", "parts"} {
		var raw []byte
		switch value := d.Headers[field].(type) {
		case string:
			raw = []byte(value)
		case []byte:
			raw = value
		case nil:
		default:
			// A requeue must not mistake an unsupported AMQP field for
			// a valid absent value.
			invalid = append(invalid, field)
		}
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: field, Value: raw})
	}
	if len(invalid) != 0 {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: "invalid_header", Value: []byte(strings.Join(invalid, ","))})
	}
	return r
}
