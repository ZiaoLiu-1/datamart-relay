package intake

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

const cooldown = 2100 * time.Millisecond

type downloader struct {
	successful live.Durations
	m          meter
	recent     *window
	get        func(context.Context, source.Notice) ([]byte, error)
	now        func() time.Time
	pause      func(context.Context, time.Duration) error
	last, next time.Time
}

func newDownloader(m meter) *downloader {
	return &downloader{
		m: m, recent: newWindow(8192), now: time.Now, pause: wait,
		get: func(ctx context.Context, n source.Notice) ([]byte, error) { return n.Download(ctx) },
		// The previous process could have sent a request just before stopping.
		next: time.Now().Add(cooldown),
	}
}

// Every request, including a retry, goes through the same serial gate. No
// unused allowance carries over during idle periods. Cool down after the
// response as well, so stalls cannot cause a burst when service returns.
func (d *downloader) request(ctx context.Context, n source.Notice) ([]byte, error) {
	if err := d.pause(ctx, d.next.Sub(d.now())); err != nil {
		return nil, err
	}
	start := d.now()
	if !d.last.IsZero() {
		gap := float64(start.Sub(d.last)) / float64(time.Millisecond)
		if old := d.m.Get("min_interval_ms"); old == 0 || gap < old {
			d.m.Set("min_interval_ms", gap)
		}
	}
	d.last = start
	d.m.Set("last_download", start.UTC())
	d.m.Add("downloads", 1)
	// ParseNotice has already constrained the path to the dated CAP subtree.
	_, path, _ := strings.Cut(n.URL, "://")
	_, path, _ = strings.Cut(path, "/")
	log.Printf("CAP GET at=%s path=/%s", start.UTC().Format(time.RFC3339Nano), path)
	b, err := d.get(ctx, n)
	d.next = d.now().Add(cooldown)
	return b, err
}

func alertNotice(r *kgo.Record) (source.Notice, error) {
	if r.Topic != live.Alerts {
		return source.Notice{}, errInvalid
	}
	h := map[string]string{}
	for _, v := range r.Headers {
		h[v.Key] = string(v.Value)
	}
	received, err := time.Parse(time.RFC3339Nano, h["received_at"])
	if err != nil || h["version"] != "v02" || h["parts"] == "" || h["sum"] == "" {
		return source.Notice{}, errInvalid
	}
	// Treat even the dedicated topic as untrusted. Neither headers nor a
	// caller-supplied URL can select the request target.
	n, err := source.ParseNotice(r.Value, h["sum"], h["parts"], received)
	if err != nil {
		return source.Notice{}, errInvalid
	}
	return n, nil
}

type capSink interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	CommitRecords(context.Context, ...*kgo.Record) error
}

func (d *downloader) failed(ctx context.Context, p capSink, r *kgo.Record, reason string) error {
	// Skip a poison input only after accounting for it. The original Kafka
	// record remains available at this position for an operator's retry.
	d.m.Add("failed", 1)
	log.Printf("CAP skipped partition=%d offset=%d reason=%s", r.Partition, r.Offset, reason)
	return p.CommitRecords(ctx, r)
}

func (d *downloader) handle(ctx context.Context, p capSink, r *kgo.Record) error {
	n, err := alertNotice(r)
	if err != nil {
		return d.failed(ctx, p, r, "invalid-notice")
	}
	id := sha256.Sum256([]byte(n.URL + "\x00" + n.Sum))
	if d.recent.contains(id) {
		d.m.Add("duplicates", 1)
		return p.CommitRecords(ctx, r)
	}
	var raw []byte
	for attempt := 0; attempt < 3; attempt++ {
		raw, err = d.request(ctx, n)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			break
		}
		d.m.Add("download_errors", 1)
		d.next = d.next.Add(time.Second << attempt)
	}
	if errors.Is(err, source.ErrTransientDownload) || errors.Is(err, context.DeadlineExceeded) {
		// Keep the offset uncommitted. After a cooldown the single consumer
		// rejoins from the durable position. If the file later returns 404
		// or 410 it takes the bounded permanent failure path below.
		d.m.Add("deferred", 1)
		log.Printf("CAP deferred partition=%d offset=%d reason=upstream-unavailable", r.Partition, r.Offset)
		return source.ErrTransientDownload
	}
	if err != nil {
		return d.failed(ctx, p, r, "download-or-checksum")
	}
	doc, err := source.ParseCAP(raw)
	if err != nil {
		return d.failed(ctx, p, r, "invalid-cap")
	}
	metadata, err := json.Marshal(doc)
	if err != nil {
		return d.failed(ctx, p, r, "invalid-metadata")
	}
	record := &kgo.Record{Topic: live.CAP, Key: []byte(doc.ID.Identifier), Value: raw, Headers: []kgo.RecordHeader{
		{Key: "url", Value: []byte(n.URL)},
		{Key: "metadata", Value: metadata},
		{Key: "notice", Value: []byte(fmt.Sprintf("%s-%d:%d", r.Topic, r.Partition, r.Offset))},
		{Key: "pubTime", Value: []byte(n.PublishedAt.UTC().Format(time.RFC3339Nano))},
		{Key: "received_at", Value: []byte(n.ReceivedAt.UTC().Format(time.RFC3339Nano))},
		{Key: "sha256", Value: []byte(fmt.Sprintf("%x", sha256.Sum256(raw)))},
	}}
	// Preserve an explicit, bounded set of origin headers. A replayed
	// quarantine entry keeps its original timestamps but must not enter
	// the live fetch latency distribution.
	requeued := false
	for _, h := range r.Headers {
		switch h.Key {
		case "requeued_from":
			requeued = true
			record.Headers = append(record.Headers, h)
		case "routing_key", "reason", "attempts", "source_queue":
			record.Headers = append(record.Headers, h)
		}
	}
	if err := p.ProduceSync(ctx, record).FirstErr(); err != nil {
		return errors.New("CAP write failed, input not committed")
	}
	d.recent.remember(id)
	d.m.Add("verified", 1)
	completed := d.now()
	d.m.Set("last_at", completed.UTC())
	if requeued {
		d.m.Add("requeued_verified", 1)
	} else {
		d.m.Set("fetch_ms", d.successful.Add(completed.Sub(d.last)))
	}
	// A restart here can redeliver a CAP document. Materialization must
	// tolerate the same CAP identity at multiple Kafka offsets.
	return p.CommitRecords(ctx, r)
}

// Fetcher is one serial consumer for all alert partitions. The shared data
// volume also guards against starting a second downloader during a rollout.
func Fetcher(ctx context.Context) error {
	lock, err := singleton("fetcher")
	if err != nil {
		return err
	}
	defer lock.Close()
	m := live.NewMeter("fetcher")
	for _, k := range []string{"downloads", "verified", "failed", "duplicates", "download_errors", "min_interval_ms", "deferred", "requeued_verified"} {
		m.Add(k, 0)
	}
	m.Set("user_agent", source.UserAgent)
	m.Set("cooldown_ms", cooldown.Milliseconds())
	defer m.Flush()
	d := newDownloader(m)
	for ctx.Err() == nil {
		err := d.consume(ctx)
		if !errors.Is(err, source.ErrTransientDownload) {
			return err
		}
		m.Set("retry_pending", true)
		if err := wait(ctx, 30*time.Second); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (d *downloader) consume(ctx context.Context) error {
	c, err := live.New(kgo.ConsumerGroup(live.FetchGroup), kgo.ConsumeTopics(live.Alerts), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.RecordDeliveryTimeout(45*time.Second))
	if err != nil {
		return err
	}
	defer c.CloseAllowingRebalance()
	for ctx.Err() == nil {
		batch := c.PollRecords(ctx, 1)
		if err := batch.Err(); err != nil {
			return errors.New("fetcher Kafka poll interrupted")
		}
		for _, r := range batch.Records() {
			if err := d.handle(ctx, c, r); err != nil {
				if errors.Is(err, source.ErrTransientDownload) {
					return err
				}
				return errors.New("CAP processing or commit interrupted")
			}
			d.m.Set("retry_pending", false)
		}
		c.AllowRebalance()
	}
	return ctx.Err()
}
