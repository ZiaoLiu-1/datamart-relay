package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/material"
	"datamart-relay/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

var errLimit = errors.New("250000 record limit reached, refusing partial report")

type duplicates struct {
	Identities int `json:"duplicate_identities"` // identities occurring at least twice
	Extra      int `json:"duplicate_records"`    // occurrences beyond each first record
}

type repeated struct {
	SHA256    string    `json:"sha256"`
	Published time.Time `json:"published_at"`
	Positions []string  `json:"positions"` // partition:offset
}
type window struct {
	Records int `json:"records"`
	duplicates
	Repeated []*repeated `json:"duplicates"`
}

type totals struct {
	Start      []int64 `json:"start"`
	End        []int64 `json:"end"`
	SumEnd     int64   `json:"sum_end"`
	Records    int     `json:"records"`
	Bytes      int64   `json:"payload_bytes"`
	Guards     int     `json:"guards"`     // non-null guard writes
	Tombstones int     `json:"tombstones"` // includes deletions of guard keys
	Active     *int    `json:"active,omitempty"`
	Missing    int     `json:"missing_headers"` // records lacking one or more required headers
	BadKeys    int     `json:"invalid_keys"`
	Mismatch   int     `json:"timestamp_mismatches"`
	duplicates
	Window *window `json:"window,omitempty"`
}

type tally struct {
	*totals
	name      string
	report    *report
	seen      map[[32]byte]int
	published map[[32]byte]*repeated
	active    map[string]live.Alert
	retired   map[string]time.Time
}

func newTally(out *report, name string, end []int64) *tally {
	s := &totals{Start: make([]int64, len(end)), End: end}
	for _, v := range end {
		s.SumEnd += v
	}
	out.Topics[name] = s
	t := &tally{totals: s, name: name, report: out}
	switch name {
	case live.Alerts, live.Obs:
		t.seen = map[[32]byte]int{}
		t.published = map[[32]byte]*repeated{}
		s.Window = &window{Repeated: []*repeated{}}
	case live.Active:
		t.active = map[string]live.Alert{}
		t.retired = map[string]time.Time{}
	}
	return t
}

func (t *tally) add(r *kgo.Record) error {
	if r.Attrs.IsControl() {
		return nil
	}
	if t.report.Records >= limit {
		return errLimit
	}
	t.report.Records++
	t.Records++
	t.Bytes += int64(len(r.Value))
	if r.Value == nil {
		t.Tombstones++
	}
	if t.name == live.Active {
		t.apply(r)
		return nil
	}
	h := make(map[string]string, len(r.Headers))
	for _, header := range r.Headers {
		h[header.Key] = string(header.Value)
	}
	if t.name == live.CAP {
		if missing(h, "url", "metadata", "notice", "pubTime", "received_at", "sha256") {
			t.Missing++
		}
		doc, err := source.ParseCAP(r.Value)
		if err != nil || doc.ID.Identifier != string(r.Key) {
			t.BadKeys++
		}
		// Only notifications use source pubTime as the Kafka timestamp.
		return nil
	}
	if missing(h, "pubTime", "received_at", "relPath", "version", "sum", "parts", "redelivered", "duplicate") {
		t.Missing++
	}
	pub, _, path, err := source.ParseV02(r.Value)
	if err != nil || !validKey(t.name, path, string(r.Key)) {
		t.BadKeys++
	}
	stamp, parseErr := time.Parse(time.RFC3339Nano, h["pubTime"])
	if parseErr != nil || err != nil || !stamp.Equal(pub) || stamp.UnixMilli() != r.Timestamp.UnixMilli() {
		t.Mismatch++
	}
	if err == nil {
		t.notice(r, pub, h["sum"])
	}
	return nil
}

// Some announcements carry neither a checksum nor parts. Their headers
// are still part of the bridge's schema and may legitimately be empty.
func missing(h map[string]string, keys ...string) bool {
	for _, key := range keys {
		if v, ok := h[key]; !ok || (v == "" && key != "sum" && key != "parts") {
			return true
		}
	}
	return false
}

var (
	station = regexp.MustCompile(`^/[0-9]{8}/WXO-DD/observations/swob-ml/(?:[a-zA-Z0-9_-]{1,64}/){0,3}[0-9]{8}/([a-zA-Z0-9_-]{1,32})/[a-zA-Z0-9_.-]{1,240}\.xml$`)
	office  = regexp.MustCompile(`^/[0-9]{8}/WXO-DD/alerts/cap/[0-9]{8}/([A-Z0-9]{4})/[0-9]{2}/(?:T_[A-Z0-9]{6}_C_([A-Z0-9]{4})_)?[A-Za-z0-9_-]+\.cap$`)
)

func validKey(topic, path, key string) bool {
	if topic == live.Obs {
		m := station.FindStringSubmatch(path)
		return m != nil && m[1] == key
	}
	m := office.FindStringSubmatch(path)
	switch {
	case m == nil:
		return false
	case m[2] != "":
		return m[2] == key
	case m[1] == "LAND" || m[1] == "WATR":
		return key == "unknown"
	default:
		return m[1] == key
	}
}

// Exact retained duplicates use the full original V02 body, a NUL separator
// and the sum header. Bridge diagnostic flags are intentionally ignored.
func (t *tally) notice(r *kgo.Record, pub time.Time, sum string) {
	h := sha256.New()
	h.Write(r.Value)
	h.Write([]byte{0})
	h.Write([]byte(sum))
	id := [32]byte(h.Sum(nil))
	t.seen[id]++
	if t.seen[id] == 2 {
		t.Identities++
	}
	if t.seen[id] > 1 {
		t.Extra++
	}
	if pub.Before(t.report.From) || !pub.Before(t.report.Until) {
		return
	}
	w := t.Window
	w.Records++
	row := t.published[id]
	if row == nil {
		row = &repeated{Published: pub.UTC()}
		t.published[id] = row
	}
	row.Positions = append(row.Positions, fmt.Sprintf("%d:%d", r.Partition, r.Offset))
	if len(row.Positions) == 2 {
		row.SHA256 = hex.EncodeToString(id[:])
		w.Repeated = append(w.Repeated, row)
		w.Identities++
	}
	if len(row.Positions) > 1 {
		w.Extra++
	}
}

const guardPrefix = "\x00retired/"

func (t *tally) apply(r *kgo.Record) {
	if id, ok := strings.CutPrefix(string(r.Key), guardPrefix); ok {
		if b, err := hex.DecodeString(id); err != nil || len(b) != sha256.Size {
			t.BadKeys++
			return
		}
		if r.Value == nil {
			delete(t.retired, id)
			return
		}
		t.Guards++
		until, _ := time.Parse(time.RFC3339Nano, string(r.Value))
		t.retired[id] = until
		return
	}
	key, a, ok := material.DecodeActive(r)
	switch {
	case !ok:
		t.BadKeys++
	case a == nil:
		delete(t.active, key)
	default:
		t.active[key] = *a
	}
}

func (t *tally) finish() {
	if t.name != live.Active {
		return
	}
	at := t.report.AsOf
	n := 0
	for _, a := range t.active {
		id := sha256.Sum256([]byte(a.Sender + "\x00" + a.Identifier + "\x00" + a.Sent.UTC().Format(time.RFC3339Nano)))
		if (a.Expires == nil || a.Expires.After(at)) && !t.retired[hex.EncodeToString(id[:])].After(at) {
			n++
		}
	}
	t.Active = &n
}
