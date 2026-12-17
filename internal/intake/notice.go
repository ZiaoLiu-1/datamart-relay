// Package intake relays a fixed subset of public MSC Datamart announcements.
// Only the dedicated fetcher is allowed to fetch a file.
package intake

import (
	"crypto/sha256"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

const unknownOffice = "unknown"

var (
	// SWOB may insert provider directories before the observation date,
	// e.g. partners/<network>/<date>/<station>/<file>.xml. Keep the
	// station in the final directory. These notices are never downloaded.
	swobPath   = regexp.MustCompile(`^/[0-9]{8}/WXO-DD/observations/swob-ml/(?:[a-zA-Z0-9_-]{1,64}/){0,3}[0-9]{8}/([a-zA-Z0-9_-]{1,32})/[a-zA-Z0-9_.-]{1,240}\.xml$`)
	office     = regexp.MustCompile(`^T_[A-Z0-9]{6}_C_([A-Z0-9]{4})_`)
	errInvalid = errors.New("invalid or out-of-scope V02 announcement")
)

// The rolling window flags likely duplicates during retries or short outages.
// A duplicate stays in Kafka: this diagnostic filter is not an authority on
// which deliveries can be discarded. Memory is bounded by the window size.
type window struct {
	mu   sync.Mutex
	ring [][32]byte
	next int
	keys map[[32]byte]struct{}
}

func newWindow(limit int) *window {
	return &window{ring: make([][32]byte, 0, limit), keys: make(map[[32]byte]struct{}, limit)}
}
func (w *window) contains(k [32]byte) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.keys[k]
	return ok
}
func (w *window) remember(k [32]byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.keys[k]; ok {
		return
	}
	if len(w.ring) < cap(w.ring) {
		w.ring = append(w.ring, k)
	} else {
		delete(w.keys, w.ring[w.next])
		w.ring[w.next] = k
		w.next = (w.next + 1) % cap(w.ring)
	}
	w.keys[k] = struct{}{}
}

func textHeader(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", true
	case string:
		return x, len(x) <= 256
	case []byte:
		return string(x), len(x) <= 256
	default:
		return "", false
	}
}

// During migration both consumers share this key. A previous observation
// qualifies only after Kafka has confirmed it. Redelivery is independent.
func noticeID(r *kgo.Record) [32]byte {
	var path, sum, pub string
	for _, h := range r.Headers {
		switch h.Key {
		case "relPath":
			path = string(h.Value)
		case "sum":
			sum = string(h.Value)
		case "pubTime":
			pub = string(h.Value)
		}
	}
	return sha256.Sum256([]byte(path + "\x00" + sum + "\x00" + pub))
}

// From the CAP file name, use the issuing office even where the directory
// is a LAND/WATR designation. SWOB uses the station directory.
func noticeRecord(d amqp.Delivery, now time.Time, recent *window) (*kgo.Record, bool, error) {
	pub, _, path, err := source.ParseV02(d.Body)
	if err != nil {
		return nil, false, err
	}
	sum, ok := textHeader(d.Headers["sum"])
	if !ok {
		return nil, false, errSumHeader
	}
	parts, ok := textHeader(d.Headers["parts"])
	if !ok {
		return nil, false, errPartsHeader
	}
	route := "v02.post." + strings.ReplaceAll(strings.TrimPrefix(path, "/"), "/", ".")
	var topic, key string
	if station := swobPath.FindStringSubmatch(path); station != nil {
		topic, key = live.Obs, station[1]
	} else {
		if strings.Contains(path, "/WXO-DD/observations/swob-ml/") {
			return nil, false, errSWOBPath
		}
		if _, err := source.ParseNotice(d.Body, sum, parts, now); err != nil {
			return nil, false, err
		}
		fields := strings.Split(path, "/")
		topic, key = live.Alerts, fields[6]
		if code := office.FindStringSubmatch(fields[8]); code != nil {
			key = code[1]
		}
		if key == "LAND" || key == "WATR" {
			// Product groups are not issuing offices. Keep the notice.
			key = unknownOffice
		}
	}
	// A broker route normally omits the filename. Validate the product
	// prefix and date against the V02 body before accepting either.
	prefix := strings.Join(strings.SplitN(route, ".", 7)[:6], ".")
	if d.RoutingKey != prefix && !strings.HasPrefix(d.RoutingKey, prefix+".") {
		return nil, false, errRoute
	}
	rec := &kgo.Record{Topic: topic, Timestamp: pub, Key: []byte(key), Value: d.Body, Headers: []kgo.RecordHeader{
		{Key: "pubTime", Value: []byte(pub.UTC().Format(time.RFC3339Nano))},
		{Key: "received_at", Value: []byte(now.UTC().Format(time.RFC3339Nano))},
		{Key: "relPath", Value: []byte(strings.TrimPrefix(path, "/"))},
		{Key: "version", Value: []byte("v02")},
		{Key: "sum", Value: []byte(sum)},
		{Key: "parts", Value: []byte(parts)},
		{Key: "redelivered", Value: []byte(strconv.FormatBool(d.Redelivered))},
	}}
	duplicate := recent.contains(noticeID(rec))
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "duplicate", Value: []byte(strconv.FormatBool(duplicate))})
	return rec, duplicate, nil
}
