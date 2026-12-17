package intake

import (
	"bytes"
	"errors"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"strings"
	"testing"
	"time"
)

func TestBoundedSafeRejections(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	defer log.SetOutput(old)
	log.SetOutput(&logs)
	now := time.Date(2026, 12, 17, 2, 0, 0, 0, time.UTC)
	d := amqp.Delivery{
		RoutingKey: swobRoute + ".secret-value",
		Body:       []byte("20261217020000.000 https://secret-value@example.invalid 20261217/WXO-DD/observations/swob-ml/20261217/secret-value/secret-value.xml.gz"),
	}
	m := counters{}
	var l rejectionLog
	for i := 0; i < 30; i++ {
		l.record(m, now, d, errSWOBPath)
	}
	l.record(m, now.Add(time.Minute), d, errors.New("unexpected secret-value"))
	output := logs.String()
	if strings.Contains(output, "secret-value") || strings.Contains(output, "example.invalid") ||
		strings.Count(output, "notice rejected") != 5 || !strings.Contains(output, "reason=swob-path product=swob") ||
		!strings.Contains(output, "suffix=.xml.gz") || !strings.Contains(output, "reason=unclassified") || m.Get("rejected_swob-path") != 30 {
		t.Fatal("missing, unsafe or unbounded rejection diagnostic")
	}
}
