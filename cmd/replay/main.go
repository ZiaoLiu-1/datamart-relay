// Command replay runs a self-contained Kafka experiment using synthetic CAP.
// It never contacts a weather service.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"datamart-relay/internal/replay"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
}
func run() error {
	brokers := flag.String("brokers", "127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094", "comma-separated Kafka bootstrap addresses")
	out := flag.String("out", "-", "JSON report path or - for stdout")
	timeout := flag.Duration("timeout", 90*time.Second, "maximum experiment duration")
	gap := flag.Duration("gap", 300*time.Millisecond, "minimum additional wait between fixture deliveries")
	rf := flag.Int("replicas", 3, "lab topic replication factor")
	txn := flag.Bool("transactions", true, "exercise abort, offset rollback and checkpoint restoration")
	flag.Parse()
	if *rf < 1 || *rf > 32767 {
		return fmt.Errorf("invalid replicas %d", *rf)
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	report, err := replay.Run(ctx, replay.Config{Brokers: strings.Split(*brokers, ","), Replicas: int16(*rf), Gap: *gap, Transactions: *txn})
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if *out == "-" {
		_, err = os.Stdout.Write(data)
		return err
	}
	return os.WriteFile(*out, data, 0644)
}
