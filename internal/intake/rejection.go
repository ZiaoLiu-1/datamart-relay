package intake

import (
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	errSumHeader   = errors.New("unsupported sum header")
	errPartsHeader = errors.New("unsupported parts header")
	errSWOBPath    = errors.New("unexpected SWOB path")
	errRoute       = errors.New("route and payload disagree")
)

// Neither parsing errors nor rejected input are safe to log. Use a closed
// vocabulary, so a future parser that includes the input fails closed.
func rejectionKind(err error) string {
	switch err.Error() {
	case errSumHeader.Error():
		return "sum-header"
	case errPartsHeader.Error():
		return "parts-header"
	case errSWOBPath.Error():
		return "swob-path"
	case errRoute.Error():
		return "route"
	case "oversized V02 notification":
		return "body-size"
	case "expected a V02 triple":
		return "field-count"
	case "invalid V02 publication time":
		return "timestamp"
	case "unexpected V02 origin":
		return "origin"
	case "unexpected V02 CAP path":
		return "cap-path"
	case "expected one complete file":
		return "part-count"
	case "invalid CAP size":
		return "cap-size"
	case "unsupported V02 digest", "invalid V02 digest":
		return "digest"
	default:
		return "unclassified"
	}
}

// Only lengths and a known extension are retained. The path, credentials,
// routing key, checksum and body never appear in logs or telemetry.
func noticeShape(body []byte) string {
	if len(body) > 2048 {
		return "oversize"
	}
	fields := strings.Fields(string(body))
	if len(fields) != 3 {
		return fmt.Sprintf("fields=%d", len(fields))
	}
	path := strings.TrimPrefix(fields[2], "/")
	segments := strings.SplitN(path, "/", 11)
	if len(segments) > 10 {
		return "segments>10"
	}
	for i, v := range segments {
		segments[i] = strconv.Itoa(len(v))
	}
	suffix := "other"
	for _, s := range []string{".cap", ".xml", ".xml.gz", ".gz", ".json", ".zip", ".grib2", "/"} {
		if strings.HasSuffix(path, s) {
			suffix = s
			break
		}
	}
	return "lengths=" + strings.Join(segments, "/") + " suffix=" + suffix
}

type rejectionLog struct {
	next  time.Time
	count int
}

func (l *rejectionLog) record(m meter, now time.Time, d amqp.Delivery, err error) {
	kind := rejectionKind(err)
	m.Add("rejected_"+kind, 1)
	if !now.Before(l.next) {
		l.next = now.Add(time.Minute)
		l.count = 0
	}
	if l.count >= 4 {
		return
	}
	l.count++
	product := "other"
	if strings.Contains(d.RoutingKey, ".WXO-DD.observations.swob-ml.") {
		product = "swob"
	}
	if strings.Contains(d.RoutingKey, ".WXO-DD.alerts.cap.") {
		product = "cap"
	}
	log.Printf("notice rejected at=%s reason=%s product=%s bytes=%d %s", now.UTC().Format(time.RFC3339), kind, product, len(d.Body), noticeShape(d.Body))
}
