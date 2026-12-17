package material

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"datamart-relay/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

const agency = "relay.example.invalid"
const testDate = "2026-12-16T12:00:00Z"

func message(id, kind string, until time.Time, refs ...string) *kgo.Record {
	xml := fmt.Sprintf(`<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2"><identifier>%s</identifier><sender>%s</sender><sent>%s</sent><status>Actual</status><msgType>%s</msgType><scope>Public</scope>`, id, agency, testDate, kind)
	if len(refs) > 0 {
		var list []string
		for _, v := range refs {
			list = append(list, agency+","+v+","+testDate)
		}
		xml += "<references>" + strings.Join(list, " ") + "</references>"
	}
	if kind != "Cancel" {
		xml += "<info><language>en-CA</language><headline>Never publish this field</headline><expires>" + until.UTC().Format(time.RFC3339Nano) + "</expires></info>"
	}
	return &kgo.Record{Key: []byte(id), Value: []byte(xml + "</alert>"), Headers: []kgo.RecordHeader{{Key: "url", Value: []byte("https://dd.weather.gc.ca/fixture.xml")}}}
}

func TestLifecycleAndTombstones(t *testing.T) {
	s := newState()
	now := time.Date(2026, 12, 16, 12, 10, 0, 0, time.UTC)
	future := now.Add(time.Hour)
	apply := func(r *kgo.Record) []*kgo.Record {
		t.Helper()
		out, err := s.apply(r, now)
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range out {
			if bytes.Contains(record.Value, []byte("Never publish")) {
				t.Fatal("published alert content")
			}
		}
		return out
	}
	a := message("A", "Alert", future)
	first := apply(a)
	if len(first) != 1 {
		t.Fatal("missing initial upsert")
	}
	key, alert, ok := DecodeActive(first[0])
	if !ok || key != "A" || alert == nil || alert.URL == "" {
		t.Fatal("missing metadata URL")
	}
	if len(apply(a)) != 0 {
		t.Fatal("duplicate updated state")
	}
	apply(message("B", "Alert", future))
	u := apply(message("U", "Update", future, "A", "B"))
	if len(u) != 5 || len(s.active) != 1 || s.active["U"].References != 2 {
		t.Fatal("update did not retire both predecessors")
	}
	if _, _, ok = DecodeActive(u[0]); ok {
		t.Fatal("guard escaped to public API")
	}
	if k, v, ok := DecodeActive(u[1]); !ok || v != nil || k != "A" {
		t.Fatal("expected real A tombstone")
	}
	apply(message("C", "Cancel", future, "U", "E"))
	if len(s.active) != 0 {
		t.Fatal("cancel failed")
	}
	if len(apply(message("E", "Alert", future))) != 0 {
		t.Fatal("late target resurrected")
	}
	if len(apply(message("U", "Update", future, "A", "B"))) != 0 {
		t.Fatal("duplicate update resurrected")
	}
	if len(s.guards) != 4 {
		t.Fatal("missing protected references")
	}
	if rows := s.expire(now.Add(guardLife)); len(rows) != 4 || len(s.guards) > 0 {
		t.Fatal("retirement keys not reclaimed")
	}
}

func TestExpiryWithoutInput(t *testing.T) {
	now := time.Now().UTC()
	s := newState()
	_, err := s.apply(message("A", "Alert", now.Add(time.Second)), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.expire(now)) != 0 {
		t.Fatal("premature removal")
	}
	writes := s.expire(now.Add(time.Second))
	if len(writes) != 1 || string(writes[0].Key) != "A" || writes[0].Value != nil {
		t.Fatal("expiry must produce a tombstone")
	}
	if len(s.expire(now.Add(2*time.Second))) != 0 {
		t.Fatal("expiry repeated")
	}
	earlier, later := now.Add(-time.Minute), now.Add(time.Minute)
	if !expires([]source.Info{{Expires: &earlier}, {Expires: &later}}).Equal(later) {
		t.Fatal("wrong last expiry")
	}
	if expires([]source.Info{{Expires: &earlier}, {}}) != nil {
		t.Fatal("missing expiry is open ended")
	}
}

func TestGuardRestoredBeforeLateTarget(t *testing.T) {
	now := time.Now().UTC()
	s := newState()
	out, err := s.apply(message("D", "Cancel", now, "E"), now)
	if err != nil || len(out) != 1 {
		t.Fatal("unknown references need a guard")
	}
	s = newState()
	if err = s.load(out[0]); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.apply(message("E", "Alert", now.Add(time.Hour)), now); err != nil || len(rows) > 0 {
		t.Fatal("lost guard after restart")
	}
	alternate := message("E", "Alert", now.Add(time.Hour))
	alternate.Value = bytes.Replace(alternate.Value, []byte(agency), []byte("other.example.invalid"), 1)
	if rows, err := s.apply(alternate, now); err != nil || len(rows) != 1 {
		t.Fatal("suppression crossed senders")
	}
}

func TestRejectMalformedStateAndExcludeTests(t *testing.T) {
	s := newState()
	for _, row := range []*kgo.Record{
		{Key: []byte("K"), Value: []byte(`{}`)},
		{Key: []byte("K"), Value: []byte{}},
		{Key: nil, Value: nil},
	} {
		if _, _, ok := DecodeActive(row); ok {
			t.Fatal("malformed public row")
		}
		if err := s.load(row); err == nil {
			t.Fatal("malformed state accepted")
		}
	}
	now := time.Now().UTC()
	r := message("A", "Alert", now.Add(time.Hour))
	r.Value = bytes.Replace(r.Value, []byte("Actual"), []byte("Test"), 1)
	if writes, err := s.apply(r, now); err != nil || len(writes) != 0 {
		t.Fatal("test data entered public feed")
	}
	r.Key = []byte("wrong")
	if _, err := s.apply(r, now); err == nil {
		t.Fatal("wrong key accepted")
	}
}
