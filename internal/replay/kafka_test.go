package replay

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// Explicit opt-in: the test creates and removes two fresh RF3 lab topics.
// RELAY_TEST_BROKERS=127.0.0.1:19092 go test ./internal/replay -run TestKafkaRecovery -count=1
func TestKafkaRecovery(t *testing.T) {
	seeds := os.Getenv("RELAY_TEST_BROKERS")
	if seeds == "" {
		t.Skip("set RELAY_TEST_BROKERS to the three-broker lab bootstrap address")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	r, err := Run(ctx, Config{Brokers: strings.Split(seeds, ","), Replicas: 3, Gap: 20 * time.Millisecond, Transactions: true})
	if err != nil {
		t.Fatal(err)
	}
	if !r.Verified || r.Brokers != 3 || r.Transactions == nil || r.Recovery.ResumedOffset != 3 || r.Recovery.Backlog != 5 {
		t.Fatalf("unexpected trial %+v", r)
	}
	tx := r.Transactions
	if tx.BeforeAbort != 5 || tx.AfterAbort != 5 || tx.FinalOffset != 9 || !slices.Contains(tx.UncommittedReads, tx.AbortedOffset) || slices.Contains(tx.CommittedReads, tx.AbortedOffset) {
		t.Fatalf("unexpected transaction result: %+v", tx)
	}
	// Lose one offset and repeat another. Total count still looks correct.
	r.ReadOffsets["resumed"][5] = 4
	if r.verify() == nil || r.Verified || r.Missing != 1 {
		t.Fatal("audit did not catch one missing and one repeated offset")
	}
	r.ReadOffsets["resumed"][5] = 5
	r.Events[5].Active = []string{"B", "E"}
	if r.verify() == nil || r.Verified || r.Mismatches != 1 {
		t.Fatal("audit did not catch stale E")
	}
}
