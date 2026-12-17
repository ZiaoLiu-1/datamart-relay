// Package live contains the narrow contract between the four relay services.
package live

import (
	"crypto/tls"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

const (
	Quarantine    = "dd.notify.quarantine"
	RequeueGroup  = "relay-requeue-v1"
	RequeueTxnID  = "relay-requeue-txn-v1"
	Alerts        = "dd.notify.alerts"
	Obs           = "dd.notify.obs"
	CAP           = "alerts.cap"
	Active        = "alerts.active"
	FetchGroup    = "relay-fetcher-v1"
	MaterialGroup = "relay-materializer-v1"
	TxnID         = "relay-materializer-txn-v1"
)

type Alert struct {
	Identifier string     `json:"identifier"`
	Sender     string     `json:"sender"`
	MsgType    string     `json:"msgType"`
	URL        string     `json:"url"`
	Sent       time.Time  `json:"sent"`
	Expires    *time.Time `json:"expires"`
	References int        `json:"references"`
}

// No cluster-scoped administration or auto-creation. franz-go's default producer
// is idempotent. Plaintext transport is only allowed in the local loopback lab.
func Options(extra ...kgo.Opt) []kgo.Opt {
	opts := []kgo.Opt{kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ClientID("datamart-relay"), kgo.FetchMaxWait(500 * time.Millisecond)}
	if l := os.Getenv("RELAY_TEST_BROKERS"); l != "" && os.Getenv("KAFKA_BOOTSTRAP") == "" {
		for _, b := range strings.Split(l, ",") {
			if !strings.HasPrefix(b, "127.0.0.1:") {
				panic("lab brokers must be loopback")
			}
		}
		opts = append(opts, kgo.SeedBrokers(strings.Split(l, ",")...))
	} else {
		opts = append(opts, kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP")), kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}), kgo.SASL(plain.Auth{User: os.Getenv("KAFKA_KEY"), Pass: os.Getenv("KAFKA_SECRET")}.AsMechanism()))
	}
	return append(opts, extra...)
}
func New(extra ...kgo.Opt) (*kgo.Client, error) { return kgo.NewClient(Options(extra...)...) }
