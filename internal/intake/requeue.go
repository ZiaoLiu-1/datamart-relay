package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"datamart-relay/internal/live"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type requeueTopics struct {
	input, obs, alerts, group, txnID string
}

type requeueSummary struct {
	DryRun       bool  `json:"dry_run"`
	Start        int64 `json:"start"`
	End          int64 `json:"end"` // exclusive, fixed before processing any rows
	Processed    int   `json:"processed"`
	Obs          int   `json:"obs"`
	Alerts       int   `json:"alerts"`
	Retried      int   `json:"retried"`
	Controls     int   `json:"controls"`
	Transactions int   `json:"transactions"`
}

// Requeue performs one bounded pass. No AMQP connection, file downloads or
// latency measurements are part of reprocessing previously captured notices.
func Requeue(ctx context.Context, dryRun bool) error {
	topics := requeueTopics{live.Quarantine, live.Obs, live.Alerts, live.RequeueGroup, live.RequeueTxnID}
	s, err := topics.run(ctx, dryRun, nil)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(s)
}

// The one-partition quarantine is delete-retained. Its stable prefix can
// include gaps from aborted records and can end in a commit or abort marker.
func (q requeueTopics) bounds(ctx context.Context, c *kgo.Client) (int64, int64, error) {
	admin := kadm.NewClient(c)
	lo, err := admin.ListStartOffsets(ctx, q.input)
	if err != nil {
		return 0, 0, err
	}
	hi, err := admin.ListCommittedOffsets(ctx, q.input)
	if err != nil {
		return 0, 0, err
	}
	first, ok := lo.Lookup(q.input, 0)
	last, exists := hi.Lookup(q.input, 0)
	if !ok || !exists || len(hi[q.input]) != 1 || first.Err != nil || last.Err != nil || first.Offset < 0 {
		return 0, 0, errors.New("quarantine must have one readable partition")
	}
	start, end := first.Offset, last.Offset
	// A fresh broker can serve records before its group coordinator is
	// elected. Keep the same frozen end and never guess a missing position.
	var offsets kadm.OffsetResponses
	for attempt := 0; ; attempt++ {
		offsets, err = admin.FetchOffsetsForTopics(kadm.RequireStable(ctx), q.group, q.input)
		if err == nil {
			err = offsets.Error()
		}
		if attempt == 20 || !(errors.Is(err, kerr.CoordinatorNotAvailable) || errors.Is(err, kerr.NotCoordinator) || errors.Is(err, kerr.CoordinatorLoadInProgress)) {
			break
		}
		if err = wait(ctx, 500*time.Millisecond); err != nil {
			return 0, 0, err
		}
	}
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, 0, err
	}
	if v, found := offsets.Lookup(q.input, 0); found {
		start = max(start, v.At)
	}
	if start > end {
		return 0, 0, errors.New("unstable quarantine bounds")
	}
	return start, end, nil
}

func (q requeueTopics) run(ctx context.Context, dryRun bool, afterWrite func()) (requeueSummary, error) {
	s := requeueSummary{DryRun: dryRun}
	opts := []kgo.Opt{kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.KeepControlRecords(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}
	var c *kgo.Client
	var tx *kgo.GroupTransactSession
	var err error
	if dryRun {
		// No group membership or transaction initialization, even on a
		// first run or immediately after an interrupted real invocation.
		c, err = live.New(opts...)
		if err != nil {
			return s, err
		}
		defer c.Close()
	} else {
		opts = append(opts, kgo.ConsumerGroup(q.group), kgo.ConsumeTopics(q.input), kgo.DisableAutoCommit(),
			kgo.SessionTimeout(12*time.Second), kgo.HeartbeatInterval(3*time.Second), kgo.TransactionalID(q.txnID))
		tx, err = kgo.NewGroupTransactSession(live.Options(opts...)...)
		if err != nil {
			return s, err
		}
		defer tx.Close()
		c = tx.Client()
		// Fence a killed predecessor and resolve its transaction before
		// capturing the stable end and the last committed group position.
		if _, _, err = c.ProducerID(ctx); err != nil {
			return s, err
		}
	}
	s.Start, s.End, err = q.bounds(ctx, c)
	if err != nil || s.Start == s.End {
		return s, err
	}
	if dryRun {
		c.AddConsumePartitions(map[string]map[int32]kgo.Offset{q.input: {0: kgo.NewOffset().At(s.Start)}})
	}

	recent := newWindow(8192)
	next := s.Start
	for next < s.End {
		var batch []*kgo.Record
		var last *kgo.Record
		// Poll one at a time to avoid moving the transaction's input
		// position past the frozen end, even across an aborted batch.
		for next < s.End && len(batch) < 32 {
			tick, cancel := context.WithTimeout(ctx, 90*time.Second)
			f := c.PollRecords(tick, 1)
			cancel()
			if err := f.Err(); err != nil {
				return s, err
			}
			rows := f.Records()
			if len(rows) != 1 || rows[0].Partition != 0 || rows[0].Offset < next || rows[0].Offset >= s.End {
				return s, errors.New("quarantine position outside snapshot")
			}
			last = rows[0]
			next = last.Offset + 1
			if last.Attrs.IsControl() {
				s.Controls++
				continue
			}
			r, err := q.parse(last, recent)
			if err != nil {
				return s, err
			}
			switch r.Topic {
			case q.input:
				s.Retried++
			case q.obs:
				s.Obs++
			case q.alerts:
				s.Alerts++
			}
			s.Processed++
			batch = append(batch, r)
		}
		if dryRun {
			continue
		}
		if len(batch) == 0 {
			// A marker-only tail has no business output to commit with it.
			if err := c.CommitRecords(ctx, last); err != nil {
				return s, err
			}
			continue
		}
		if err := writeRequeue(ctx, tx, batch, afterWrite); err != nil {
			return s, err
		}
		q.rememberCommitted(recent, batch)
		s.Transactions++
	}
	return s, nil
}

// Produce acknowledgements are provisional until the transaction commits.
// Only a previous committed notification can qualify a later duplicate.
func (q requeueTopics) rememberCommitted(recent *window, batch []*kgo.Record) {
	for _, r := range batch {
		if r.Topic == q.obs || r.Topic == q.alerts {
			recent.remember(noticeID(r))
		}
	}
}

// There is no nontransactional fallback for either outcome. An uncertain
// commit terminates this invocation. The next run reads Kafka's decision.
func writeRequeue(ctx context.Context, tx *kgo.GroupTransactSession, batch []*kgo.Record, afterWrite func()) error {
	if err := tx.Begin(); err != nil {
		return err
	}
	if err := tx.ProduceSync(ctx, batch...).FirstErr(); err != nil {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = tx.End(stop, kgo.TryAbort)
		return err
	}
	if afterWrite != nil {
		afterWrite() // test barrier after all produce acknowledgements, before End
	}
	committed, err := tx.End(ctx, kgo.TryCommit)
	if err != nil {
		return err
	}
	if !committed {
		return errors.New("requeue transaction aborted")
	}
	return nil
}

func (q requeueTopics) parse(r *kgo.Record, recent *window) (*kgo.Record, error) {
	h := map[string]string{}
	for _, header := range r.Headers {
		h[header.Key] = string(header.Value)
	}
	attempts, err := strconv.ParseUint(h["attempts"], 10, 63)
	if err != nil {
		return nil, errors.New("invalid quarantine attempt count")
	}
	received, err := time.Parse(time.RFC3339Nano, h["received_at"])
	if err != nil {
		return nil, errors.New("invalid quarantine receive time")
	}
	d := amqp.Delivery{
		RoutingKey: h["routing_key"], Redelivered: h["redelivered"] == "true",
		Headers: amqp.Table{"sum": h["sum"], "parts": h["parts"]}, Body: r.Value,
	}
	// An AMQP header of the wrong type cannot become valid just because
	// the quarantine encoder left its textual representation empty.
	var out *kgo.Record
	if h["invalid_header"] != "" {
		err = errSumHeader
		if h["invalid_header"] == "parts" {
			err = errPartsHeader
		}
	} else {
		out, _, err = noticeRecord(d, received, recent)
	}
	if err != nil {
		reason := []byte(rejectionKind(err))
		retry := &kgo.Record{Topic: q.input, Key: reason, Value: r.Value}
		for _, v := range r.Headers {
			if v.Key != "attempts" && v.Key != "reason" {
				retry.Headers = append(retry.Headers, v)
			}
		}
		retry.Headers = append(retry.Headers,
			kgo.RecordHeader{Key: "attempts", Value: []byte(strconv.FormatUint(attempts+1, 10))},
			kgo.RecordHeader{Key: "reason", Value: reason})
		return retry, nil
	}
	switch out.Topic {
	case live.Obs:
		out.Topic = q.obs
	case live.Alerts:
		out.Topic = q.alerts
	default:
		return nil, errors.New("unexpected requeue destination")
	}
	out.Headers = append(out.Headers,
		kgo.RecordHeader{Key: "routing_key", Value: []byte(h["routing_key"])},
		kgo.RecordHeader{Key: "reason", Value: []byte(h["reason"])},
		kgo.RecordHeader{Key: "attempts", Value: []byte(h["attempts"])},
		kgo.RecordHeader{Key: "requeued_from", Value: []byte(fmt.Sprintf("%s-%d:%d", r.Topic, r.Partition, r.Offset))})
	if role := h["source_queue"]; role != "" {
		out.Headers = append(out.Headers, kgo.RecordHeader{Key: "source_queue", Value: []byte(role)})
	}
	return out, nil
}
