package intake

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func captured(topic, body, route string) *kgo.Record {
	d := amqp.Delivery{Body: []byte(body), RoutingKey: route, Redelivered: true, Headers: amqp.Table{"sum": "d,900150983cd24fb0d6963f7d28e17f72", "parts": "1,3,1,0,0"}}
	r := quarantineRecord(d, time.Now().UTC(), errRoute, 0)
	r.Topic = topic
	return r
}

func requeueHeader(r *kgo.Record, name string) string {
	for _, h := range r.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}

func TestRequeuePreservesMetadata(t *testing.T) {
	q := requeueTopics{"quarantine", "obs", "alerts", "group", "txn"}
	in := captured(q.input, swob, swobRoute)
	in.Headers = append(in.Headers, kgo.RecordHeader{Key: "source_queue", Value: []byte("obs")})
	in.Offset = 71
	r, err := q.parse(in, newWindow(8))
	if err != nil || string(r.Key) != "TEST" || r.Topic != q.obs || !bytes.Equal(r.Value, in.Value) || requeueHeader(r, "requeued_from") != "quarantine-0:71" || r.Timestamp.Format(time.RFC3339Nano) != "2026-12-17T01:49:55.382Z" {
		t.Fatalf("bad requeue: %v", err)
	}
	for _, h := range []string{"received_at", "redelivered", "routing_key", "sum", "parts", "attempts", "reason", "source_queue"} {
		if requeueHeader(in, h) == "" || requeueHeader(in, h) != requeueHeader(r, h) {
			t.Errorf("missing or changed %s", h)
		}
	}
	// A binary scalar rejected as a header at ingress remains invalid.
	in = quarantineRecord(amqp.Delivery{Body: []byte(swob), RoutingKey: swobRoute, Headers: amqp.Table{"sum": int64(9)}}, time.Now(), errSumHeader, 4)
	r, err = q.parse(in, newWindow(8))
	if err != nil || r.Topic != q.input || requeueHeader(r, "attempts") != "5" || requeueHeader(r, "invalid_header") != "sum" || requeueHeader(r, "reason") != "sum-header" || !bytes.Equal(r.Value, in.Value) {
		t.Fatal("unsupported header changed meaning")
	}
}

func TestRequeueDuplicatesRequireCommittedNotice(t *testing.T) {
	q := requeueTopics{"quarantine", "obs", "alerts", "group", "txn"}
	recent := newWindow(8)
	parse := func(body, route, duplicate string) *kgo.Record {
		t.Helper()
		r, err := q.parse(captured(q.input, body, route), recent)
		if err != nil || requeueHeader(r, "duplicate") != duplicate {
			t.Fatalf("expected duplicate=%q, parse error=%v", duplicate, err)
		}
		return r
	}
	// Parsing a dry-run or an uncommitted batch cannot seed the window.
	parse(swob, swobRoute, "false")
	obs := parse(swob, swobRoute, "false")
	again := parse(swob, swobRoute, "false")
	alert := parse(warning, warningRoute, "false")
	retry := parse("malformed", swobRoute, "")
	q.rememberCommitted(recent, []*kgo.Record{obs, again, alert, retry})
	parse(swob, swobRoute, "true")
	parse(warning, warningRoute, "true")
	if recent.contains(noticeID(retry)) {
		t.Fatal("a failed delivery seeded the notification window")
	}
}

const childPrefix = "RELAY_REQUEUE_TEST_CHILD"

func TestKafkaRequeue(t *testing.T) {
	if os.Getenv("RELAY_TEST_BROKERS") != "127.0.0.1:19092" || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Skip("requires the isolated loopback Kafka lab")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	prefix := os.Getenv(childPrefix)
	child := prefix != ""
	if child {
		// Only a test-generated namespace can enter the crash barrier.
		suffix, ok := strings.CutPrefix(prefix, "test-requeue-")
		if b, err := hex.DecodeString(suffix); !ok || err != nil || len(b) != 12 {
			t.Fatal("bad test prefix")
		}
	} else {
		var nonce [12]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			t.Fatal(err)
		}
		prefix = "test-requeue-" + hex.EncodeToString(nonce[:])
	}
	q := requeueTopics{prefix + "-q", prefix + "-obs", prefix + "-alerts", prefix + "-group", prefix + "-txn"}
	if child {
		_, err := q.run(ctx, false, func() {
			// Tell the parent that ProduceSync returned and block before
			// End. No defers execute when the parent delivers SIGKILL.
			pipe := os.NewFile(3, "barrier")
			if _, err := pipe.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			pipe.Close()
			<-ctx.Done()
		})
		t.Fatalf("crash barrier unexpectedly returned: %v", err)
	}
	c, err := live.New()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	admin := kadm.NewClient(c)
	for _, topic := range []string{q.input, q.obs, q.alerts} {
		retention := "2592000000"
		if _, err := admin.CreateTopic(ctx, 1, 3, map[string]*string{"retention.ms": &retention}, topic); err != nil {
			t.Fatal(err)
		}
		defer admin.DeleteTopic(ctx, topic)
	}
	defer admin.DeleteGroup(ctx, q.group)
	group := func() int64 {
		t.Helper()
		g, err := admin.FetchOffsetsForTopics(kadm.RequireStable(ctx), q.group, q.input)
		if errors.Is(err, kerr.GroupIDNotFound) {
			return -1
		}
		if err != nil {
			t.Fatal(err)
		}
		return g[q.input][0].At
	}
	// The group coordinator has a separate marker from the data logs.
	// The first OffsetFetch can still omit a newly committed partition.
	// Bound that propagation wait and reject any overshoot immediately.
	awaitGroup := func(want int64) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			got := group()
			if got == want {
				return
			}
			if got > want || time.Now().After(deadline) {
				t.Fatalf("group position %d, want %d", got, want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	ends := func(stable bool) [3]int64 {
		t.Helper()
		get := admin.ListEndOffsets
		if stable {
			get = admin.ListCommittedOffsets
		}
		v, err := get(ctx, q.input, q.obs, q.alerts)
		if err != nil {
			t.Fatal(err)
		}
		if err := v.Error(); err != nil {
			t.Fatal(err)
		}
		return [3]int64{v[q.input][0].Offset, v[q.obs][0].Offset, v[q.alerts][0].Offset}
	}
	// EndTxn can return before every leader has appended its marker.
	// Wait for the fixture to be stable before freezing the next run.
	stableAt := func(want [3]int64) [3]int64 {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			got := ends(true)
			if got == want {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("stable ends %v, want %v", got, want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	run := func(dry bool) requeueSummary {
		t.Helper()
		s, err := q.run(ctx, dry, nil)
		if err != nil {
			t.Fatalf("run %+v: %v", s, err)
		}
		t.Logf("dry=%t range=[%d,%d) obs=%d alerts=%d retried=%d controls=%d transactions=%d", dry, s.Start, s.End, s.Obs, s.Alerts, s.Retried, s.Controls, s.Transactions)
		return s
	}
	first := captured(q.input, swob, swobRoute)
	second := captured(q.input, warning, warningRoute)
	if err := c.ProduceSync(ctx, first, second).FirstErr(); err != nil {
		t.Fatal(err)
	}
	initial := [3]int64{2, 0, 0}
	if s := run(true); s.Obs != 1 || s.Alerts != 1 || s.Transactions != 0 || group() != -1 || ends(false) != initial {
		t.Fatal("dry-run mutated Kafka")
	}

	// Kill a separate copy of the test binary without closing the producer.
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKafkaRequeue$", "-test.v")
	cmd.Env = append(os.Environ(), childPrefix+"="+prefix)
	cmd.ExtraFiles = []*os.File{writer}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	writer.Close()
	var ready [1]byte
	if _, err := io.ReadFull(reader, ready[:]); err != nil || ready[0] != 1 {
		t.Fatalf("no produce acknowledgement: %v", err)
	}
	written := [3]int64{2, 1, 1}
	if ends(false) != written || ends(true) != initial || group() != -1 {
		t.Fatal("missing tentative writes or premature commit")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("child did not die by SIGKILL")
	}
	t.Log("SIGKILL after two broker acknowledgements, before transactional offset commit")
	if s := run(true); s.Processed != 2 || group() != -1 || ends(false) != written || ends(true) != initial {
		t.Fatal("dry-run fenced the previous producer")
	}
	if s := run(false); s.Processed != 2 || s.Transactions != 1 || s.Obs != 1 || s.Alerts != 1 {
		t.Fatal("recovery did not commit exactly the original inputs")
	}
	awaitGroup(2)
	before := stableAt([3]int64{2, 4, 4})
	if s := run(false); s.Processed != 0 || group() != 2 || ends(false) != before {
		t.Fatal("same-group rerun produced new writes")
	}

	// Verify the visible data, not just offset deltas. Both target logs
	// retain an aborted batch and transaction markers.
	for i, tc := range []struct {
		topic string
		input *kgo.Record
	}{{q.obs, first}, {q.alerts, second}} {
		rows := readRequeueLog(t, ctx, tc.topic, before[i+1])
		if len(rows) != 1 || !bytes.Equal(rows[0].Value, tc.input.Value) || requeueHeader(rows[0], "requeued_from") != fmt.Sprintf("%s-0:%d", q.input, tc.input.Offset) || requeueHeader(rows[0], "received_at") != requeueHeader(tc.input, "received_at") || rows[0].Timestamp.UTC().Format(time.RFC3339Nano) != "2026-12-17T01:49:55.382Z" {
			t.Fatalf("target %d: expected one correctly attributed record, got %d", i, len(rows))
		}
	}
	t.Log("read_committed visible after recovery and same-group rerun: obs=1 alerts=1")

	// A marker-only tail still has an offset. It must not be parsed as
	// quarantine input or cause a wait for the next live announcement.
	ghost, err := live.New(kgo.TransactionalID(prefix + "-abort"))
	if err != nil {
		t.Fatal(err)
	}
	defer ghost.Close()
	if err := ghost.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := ghost.ProduceSync(ctx, captured(q.input, swob, swobRoute)).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := ghost.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}
	stableAt([3]int64{4, 4, 4})
	if s := run(false); s.Processed != 0 || s.Controls != 1 {
		t.Fatal("marker-only tail mishandled")
	}

	awaitGroup(4)
	broken := captured(q.input, "malformed", swobRoute)
	if err = c.ProduceSync(ctx, broken).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for n := 1; n <= 2; n++ {
		frozen, at := ends(false), group()
		if s := run(true); s.Retried != 1 || group() != at || ends(false) != frozen {
			t.Fatal("dry-run advanced retry position")
		}
		s := run(false)
		if s.Processed != 1 || s.Retried != 1 || s.Transactions != 1 || s.End != frozen[0] {
			t.Fatal("a run consumed its own output")
		}
		awaitGroup(s.End)
		after := stableAt([3]int64{s.End + 2, before[1], before[2]})
		if after[0] != s.End+2 || after[1] != before[1] || after[2] != before[2] {
			t.Fatal("unexpected retry destinations")
		}
		rows := readRequeueLog(t, ctx, q.input, after[0])
		if len(rows) != 3+n {
			t.Fatalf("visible rows=%d", len(rows))
		}
		last := rows[len(rows)-1]
		if !bytes.Equal(last.Value, broken.Value) || requeueHeader(last, "attempts") != fmt.Sprint(n) || requeueHeader(last, "reason") != "field-count" || requeueHeader(last, "received_at") != requeueHeader(broken, "received_at") {
			t.Fatal("bad retry metadata")
		}
	}

	// Force a second transaction. An external arrival during the first
	// transaction and its own failed output both belong to the next pass.
	var many []*kgo.Record
	for i := 0; i < 34; i++ {
		body := strings.Replace(swob, "minute-swob", fmt.Sprintf("minute-%02d-swob", i), 1)
		many = append(many, captured(q.input, body, swobRoute))
	}
	if err := c.ProduceSync(ctx, many...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	frozen := ends(false)[0]
	injected := false
	s, err := q.run(ctx, false, func() {
		if !injected {
			injected = true
			if err := c.ProduceSync(ctx, captured(q.input, warning, warningRoute)).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err != nil || s.End != frozen || s.Retried != 1 || s.Obs != 34 || s.Alerts != 0 || s.Transactions != 2 {
		t.Fatalf("mixed batch crossed the frozen end: %+v, %v", s, err)
	}
	awaitGroup(frozen)
	stableAt([3]int64{frozen + 3, before[1] + 34 + 2, before[2]})
	seen := map[string]bool{}
	for _, r := range readRequeueLog(t, ctx, q.obs, ends(false)[1]) {
		id := requeueHeader(r, "requeued_from")
		if id == "" || seen[id] {
			t.Fatal("missing or repeated source position")
		}
		seen[id] = true
	}
	if s := run(true); len(seen) != 35 || s.Start != frozen || s.Processed != 2 || s.Retried != 1 || s.Alerts != 1 {
		t.Fatal("late arrivals were skipped or duplicated")
	}
}

func readRequeueLog(t *testing.T, ctx context.Context, topic string, end int64) []*kgo.Record {
	t.Helper()
	c, err := live.New(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}), kgo.KeepControlRecords(), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var rows []*kgo.Record
	for offset := int64(0); offset < end; {
		f := c.PollRecords(ctx, 32)
		if err := f.Err(); err != nil {
			t.Fatal(err)
		}
		for _, r := range f.Records() {
			offset = r.Offset + 1
			if !r.Attrs.IsControl() {
				rows = append(rows, r)
			}
		}
	}
	return rows
}
