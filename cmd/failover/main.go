// Command failover runs a destructive test ONLY on this project's disposable
// local Compose stack. It requests a restart on success and ordinary errors.
// After a hard interruption, recover from this directory with docker compose up -d.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const clusterID = "V6UKEzokTOSVOaoKR4cGGg"
const batch = 2048

var local = []string{"127.0.0.1:19092", "127.0.0.1:19093", "127.0.0.1:19094"}

type point struct {
	Leader int32   `json:"leader"`
	Epoch  int32   `json:"epoch"`
	ISR    []int32 `json:"isr"`
}
type report struct {
	Recorded time.Time `json:"recorded_at"`
	Test     string    `json:"test"`
	Before   point     `json:"before"`
	During   point     `json:"during"`
	After    point     `json:"after"`
	BeforeN  int       `json:"acked_before_stop"`
	DuringN  int       `json:"acked_while_down"`
	Gap      float64   `json:"last_ack_to_next_ack_ms"`
	Read     int       `json:"read_back"`
	SHA      string    `json:"sha256_values"`
	Verified bool      `json:"verified"`
}

func wait(ctx context.Context, a *kadm.Client, topic string, size int, exclude int32) (point, error) {
	for ctx.Err() == nil {
		t, err := a.ListTopics(ctx, topic)
		if err == nil {
			p := t[topic].Partitions[0]
			if p.Err == nil && p.Leader > 0 && p.Leader != exclude && len(p.ISR) == size && !slices.Contains(p.ISR, exclude) {
				slices.Sort(p.ISR)
				return point{p.Leader, p.LeaderEpoch, p.ISR}, nil
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	return point{}, fmt.Errorf("no healthy ISR of size %d: %w", size, ctx.Err())
}

func localDocker(ctx context.Context) error {
	if host := os.Getenv("DOCKER_HOST"); host != "" && !strings.HasPrefix(host, "unix:///") {
		return errors.New("refusing a non-local Docker host")
	}
	endpoint, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}").Output()
	if err != nil || !strings.HasPrefix(strings.TrimSpace(string(endpoint)), "unix:///") {
		return errors.New("expected a local Docker context using a Unix socket")
	}
	return nil
}

func compose(action string, node int32) error {
	if node < 1 || node > 3 {
		return errors.New("not a lab node")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-p", "datamart-relay", "-f", "compose.yaml", action, fmt.Sprintf("k%d", node))
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func payload(i int) []byte {
	return []byte(fmt.Sprintf("synthetic relay delivery %06d", i))
}

func run(ctx context.Context, r *report) error {
	k, err := kgo.NewClient(kgo.SeedBrokers(local...), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(45*time.Second))
	if err != nil {
		return err
	}
	defer k.Close()
	a := kadm.NewClient(k)
	md, err := a.Metadata(ctx)
	if err != nil {
		return err
	}
	if md.Cluster != clusterID || len(md.Brokers) != 3 {
		return errors.New("expected the three-node datamart-relay lab")
	}
	topic := fmt.Sprintf("relay.failover.%d", time.Now().UnixNano())
	isr := "2"
	if _, err = a.CreateTopic(ctx, 1, 3, map[string]*string{"min.insync.replicas": &isr}, topic); err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if _, e := a.DeleteTopic(c, topic); e != nil {
			log.Printf("temporary topic retained: %v", e)
		}
	}()
	r.Recorded = time.Now().UTC()
	r.Test = "One host, three Kafka brokers, RF=3, min ISR=2, acks=all. SIGKILL of the data partition leader. Synthetic numbered records."
	if r.Before, err = wait(ctx, a, topic, 3, -1); err != nil {
		return err
	}
	write := func(start, n int) error {
		records := make([]*kgo.Record, n)
		for j := range n {
			records[j] = &kgo.Record{Topic: topic, Key: []byte("relay"), Value: payload(start + j)}
		}
		if err := k.ProduceSync(ctx, records...).FirstErr(); err != nil {
			return err
		}
		for j, rec := range records {
			if rec.Partition != 0 || rec.Offset != int64(start+j) {
				return fmt.Errorf("unexpected ack at %d, got offset %d", start+j, rec.Offset)
			}
		}
		return nil
	}
	if err = write(0, batch); err != nil {
		return err
	}
	r.BeforeN = batch
	last := time.Now()
	stopped := r.Before.Leader
	defer func() {
		if stopped != 0 {
			if err := compose("start", stopped); err != nil {
				log.Printf("restore failed: %v", err)
			}
		}
	}()
	if err = compose("kill", stopped); err != nil {
		return err
	}
	if err = write(batch, 1); err != nil {
		return err
	}
	r.Gap = float64(time.Since(last).Microseconds()) / 1000
	if r.During, err = wait(ctx, a, topic, 2, stopped); err != nil {
		return err
	}
	if r.During.Epoch <= r.Before.Epoch {
		return errors.New("data leader epoch did not advance")
	}
	if err = write(batch+1, batch-1); err != nil {
		return err
	}
	r.DuringN = batch
	if err = compose("start", stopped); err != nil {
		return err
	}
	stopped = 0
	if r.After, err = wait(ctx, a, topic, 3, -1); err != nil {
		return err
	}
	ends, err := a.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if end := ends[topic][0]; end.Err != nil || end.Offset != 2*batch {
		return fmt.Errorf("unexpected high watermark %d (%v)", end.Offset, end.Err)
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(local...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return err
	}
	defer reader.Close()
	h := sha256.New()
	for r.Read < 2*batch {
		f := reader.PollRecords(ctx, 2*batch-r.Read)
		if errs := f.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
		for _, rec := range f.Records() {
			if rec.Offset != int64(r.Read) || !bytes.Equal(rec.Value, payload(r.Read)) {
				return fmt.Errorf("read-back mismatch at offset %d", r.Read)
			}
			h.Write(rec.Value)
			r.Read++
		}
	}
	r.SHA = fmt.Sprintf("%x", h.Sum(nil))
	r.Verified = true
	return nil
}
func main() {
	enabled := flag.Bool("stop-local-leader", false, "allow SIGKILL of one broker in the local datamart-relay compose lab")
	flag.Parse()
	if !*enabled {
		log.Fatal("requires -stop-local-leader")
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(parent, 110*time.Second)
	defer cancel()
	if err := localDocker(ctx); err != nil {
		log.Fatal(err)
	}
	var r report
	if err := run(ctx, &r); err != nil {
		log.Fatal(err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		log.Fatal(err)
	}
}
