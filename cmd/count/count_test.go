package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/live"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var start = time.Date(2026, 12, 17, 2, 52, 17, 197358000, time.UTC)

func newReport() *report {
	return &report{From: start, Until: start.Add(2 * time.Minute), AsOf: start, Topics: map[string]*totals{}}
}

func obs(pub time.Time, sum string, p int32, o int64) *kgo.Record {
	path := "20261217/WXO-DD/observations/swob-ml/partners/TEST/20261217/TEST1/private-file.xml"
	r := &kgo.Record{
		Topic: live.Obs, Partition: p, Offset: o, Timestamp: pub.Truncate(time.Millisecond), Key: []byte("TEST1"),
		Value: []byte(pub.Format("20060102150405.000000") + " https://dd1.weather.gc.ca/ " + path),
	}
	for k, v := range map[string]string{
		"pubTime": pub.Format(time.RFC3339Nano), "received_at": start.Add(time.Hour).Format(time.RFC3339Nano),
		"sum": sum, "parts": "", "version": "v02", "redelivered": "false", "duplicate": "false", "relPath": path,
	} {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return r
}

func TestDuplicateWindow(t *testing.T) {
	out := newReport()
	c := newTally(out, live.Obs, []int64{12, 5})
	rows := []*kgo.Record{
		obs(start.Add(-time.Microsecond), "s", 0, 7),
		obs(start, "s", 0, 8), obs(start, "s", 0, 9), obs(start, "other", 0, 10),
		obs(out.Until, "s", 0, 11), obs(start, "s", 1, 3), obs(out.Until, "s", 1, 4),
	}
	var size int64
	for _, r := range rows {
		size += int64(len(r.Value))
		if err := c.add(r); err != nil {
			t.Fatal(err)
		}
	}
	if c.Records != 7 || c.SumEnd != 17 || c.Bytes != size || c.Mismatch+c.BadKeys+c.Missing != 0 || c.Identities != 2 || c.Extra != 3 {
		t.Fatalf("unexpected topic totals: %+v", c.totals)
	}
	w := c.Window
	if w.Records != 4 || w.Identities != 1 || w.Extra != 2 || len(w.Repeated) != 1 || strings.Join(w.Repeated[0].Positions, ",") != "0:8,0:9,1:3" {
		t.Fatalf("unexpected window: %+v", w)
	}
	id := sha256.Sum256([]byte(string(rows[1].Value) + "\x00s"))
	if w.Repeated[0].SHA256 != fmt.Sprintf("%x", id) {
		t.Fatal("identity hash mismatch")
	}
	raw, err := json.Marshal(out)
	if err != nil || bytes.Contains(raw, []byte("private-file")) || bytes.Contains(raw, []byte("TEST1")) || !bytes.Contains(raw, []byte(`"duplicate_records":3`)) {
		t.Fatal("unexpected evidence output")
	}
	bad := obs(start, "", 0, 12)
	bad.Key = []byte("wrong")
	bad.Headers = nil
	bad.Timestamp = bad.Timestamp.Add(time.Second)
	if err := c.add(bad); err != nil || c.Missing != 1 || c.Mismatch != 1 || c.BadKeys != 1 {
		t.Fatal("bad record passed")
	}
}

func TestKeyAndHeaderContract(t *testing.T) {
	path := "/20261217/WXO-DD/alerts/cap/20261217/LAND/01/T_WWCN11_C_CWTO_202612170149_0000000001.cap"
	if !validKey(live.Alerts, path, "CWTO") || validKey(live.Alerts, path, "LAND") || !validKey(live.Alerts, strings.Replace(path, "T_WWCN11", "OTHER", 1), "unknown") {
		t.Fatal("office routing mismatch")
	}
	c := newTally(newReport(), live.CAP, []int64{2})
	doc := `<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2"><sender>relay</sender><identifier>ID</identifier><sent>2026-12-17T02:53:00Z</sent><status>Actual</status><scope>Public</scope><msgType>Alert</msgType><info/></alert>`
	r := &kgo.Record{Key: []byte("ID"), Value: []byte(doc)}
	for _, k := range []string{"url", "metadata", "notice", "pubTime", "received_at", "sha256"} {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte("test")})
	}
	if err := c.add(r); err != nil || c.Missing+c.BadKeys+c.Mismatch != 0 {
		t.Fatal("CAP schema rejected")
	}
	r.Key = []byte("wrong")
	r.Headers = nil
	if err := c.add(r); err != nil || c.Missing != 1 || c.BadKeys != 1 {
		t.Fatal("bad CAP schema passed")
	}
}

func TestActiveFold(t *testing.T) {
	c := newTally(newReport(), live.Active, []int64{12})
	add := func(k string, v []byte) {
		t.Helper()
		if err := c.add(&kgo.Record{Key: []byte(k), Value: v}); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"deleted", "guarded", "expired", "open", "open"} {
		a := live.Alert{Identifier: key, Sender: "issuer", Sent: start, MsgType: "Alert"}
		if key == "expired" {
			a.Expires = &start
		}
		b, _ := json.Marshal(a)
		add(key, b)
	}
	add("deleted", nil)
	guard := guardPrefix + fmt.Sprintf("%x", sha256.Sum256([]byte("issuer\x00guarded\x00"+start.Format(time.RFC3339Nano))))
	add(guard, []byte(start.Add(time.Hour).Format(time.RFC3339Nano)))
	c.finish()
	if *c.Active != 1 || c.Records != 7 || c.Guards != 1 || c.Tombstones != 1 || c.BadKeys != 0 {
		t.Fatal("active fold mismatch")
	}
	add(guard, nil)
	c.finish()
	if *c.Active != 2 || c.Tombstones != 2 || c.Guards != 1 {
		t.Fatal("guard deletion mismatch")
	}
}

// Encode real v2 batches with CRC32C to exercise the read_committed decoder
// without a broker or a network connection.
func batch(offset int64, attrs int16, key string, value []byte) []byte {
	r := kmsg.Record{Key: []byte(key), Value: value}
	r.Length = int32(len(r.AppendTo(nil)) - 1)
	b := kmsg.RecordBatch{FirstOffset: offset, Magic: 2, ProducerID: 7, Attributes: attrs, NumRecords: 1, Records: r.AppendTo(nil)}
	b.Length = int32(len(b.AppendTo(nil)) - 12)
	b.CRC = int32(crc32.Checksum(b.AppendTo(nil)[21:], crc32.MakeTable(crc32.Castagnoli)))
	return b.AppendTo(nil)
}

func TestReadCommittedFixedEnd(t *testing.T) {
	c := newTally(newReport(), live.Active, []int64{10})
	raw := kmsg.FetchResponseTopicPartition{LastStableOffset: 12, LogStartOffset: 3, AbortedTransactions: []kmsg.FetchResponseTopicPartitionAbortedTransaction{{FirstOffset: 3, ProducerID: 7}}}
	for _, b := range [][]byte{
		batch(3, 16, "aborted", []byte("never count this")),
		batch(4, 48, "\x00\x00\x00\x00", nil),
		// offsets 5..7 compacted
		batch(8, 16, "removed", nil),
		batch(9, 48, "\x00\x00\x00\x01", nil),
		batch(10, 0, "after-bound", nil),
	} {
		raw.RecordBatches = append(raw.RecordBatches, b...)
	}
	decoder := kgo.DefaultDecompressor()
	if next, err := c.consume(&raw, 3, 10, decoder); err != nil || next != 10 || c.Records != 1 || c.Tombstones != 1 || c.Bytes != 0 {
		t.Fatalf("next=%d err=%v counts=%+v", next, err, c.totals)
	}
	raw.RecordBatches = nil
	if next, err := c.consume(&raw, 10, 12, decoder); err != nil || next != 12 || c.Records != 1 {
		t.Fatal("empty compacted tail")
	}
	raw.LastStableOffset = 11
	if _, err := c.consume(&raw, 10, 12, decoder); err == nil {
		t.Fatal("accepted unstable snapshot")
	}
}

func TestGlobalLimitAndConfig(t *testing.T) {
	out := newReport()
	out.Records = limit - 1
	if err := newTally(out, live.Obs, []int64{1}).add(obs(start, "sum", 0, 0)); err != nil {
		t.Fatal(err)
	}
	if err := newTally(out, live.Active, []int64{1}).add(&kgo.Record{}); err != errLimit || out.Records != limit {
		t.Fatal("global limit failed")
	}
	t.Chdir(t.TempDir())
	for _, k := range []string{"KAFKA_KEY", "KAFKA_SECRET", "KAFKA_CLUSTER", "KAFKA_BOOTSTRAP", "RELAY_TEST_BROKERS"} {
		t.Setenv(k, "")
	}
	if credentials() {
		t.Fatal("accepted missing cwd .env")
	}
	if err := os.WriteFile(".env", []byte("KAFKA_CLUSTER=BASIC\nKAFKA_KEY=key\nKAFKA_SECRET=test=\nKAFKA_BOOTSTRAP=example.invalid:9092\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if !credentials() || os.Getenv("KAFKA_SECRET") != "test=" {
		t.Fatal("bad .env loading")
	}
	t.Setenv("RELAY_TEST_BROKERS", "example.invalid:9092")
	if credentials() {
		t.Fatal("accepted non-loopback lab")
	}
	t.Setenv("RELAY_TEST_BROKERS", "127.0.0.1:19092")
	if !credentials() || os.Getenv("KAFKA_BOOTSTRAP") != "" {
		t.Fatal("lab inherited cloud config")
	}
}

func TestStatusInputs(t *testing.T) {
	t.Chdir(t.TempDir())
	status := `{"offsets_at":"2026-12-17T02:56:00Z","topics":{"dd.notify.obs":{"end":[0,11]},"dd.notify.alerts":{"end":[2]},"alerts.cap":{"end":[3]},"alerts.active":{"end":[4]}}}`
	if err := os.WriteFile("status.json", []byte(status), 0600); err != nil {
		t.Fatal(err)
	}
	snap, out, err := inputs([]string{"status.json"})
	if err != nil || snap.Topics[live.Obs].End[1] != 11 || !out.From.Equal(start) || out.Until.Format(time.RFC3339Nano) != "2026-12-17T02:54:17.2694Z" || !out.AsOf.Equal(snap.OffsetsAt) {
		t.Fatal("bad default snapshot")
	}
	if _, _, err = inputs([]string{"-from", "2026-12-17T02:54:18Z", "status.json"}); err == nil {
		t.Fatal("accepted reversed interval")
	}
	if _, _, err = inputs([]string{"-from", "2026-12-17T02:54:18Z", "-until", "2026-12-17T03:00:00Z", "status.json"}); err != nil {
		t.Fatal(err)
	}
}
