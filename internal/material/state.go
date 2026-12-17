// Package material maintains the public CAP metadata view in Kafka.
// A single active writer owns all input partitions, since a cancellation
// and the messages it references may have different partition keys.
package material

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"datamart-relay/internal/live"
	"datamart-relay/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A tombstone removes a row, but cannot distinguish a previously cancelled
// message from an unseen one after compaction. A separate reserved key in
// the same transaction remembers that fact for the 90-day input window plus
// one day. NUL is forbidden in XML identifiers. Never return these keys to
// the API as alerts.
const guardPrefix = "\x00retired/"
const guardLife = 91 * 24 * time.Hour

type state struct {
	active  map[string]live.Alert
	guards  map[string]time.Time
	sweepAt time.Time
}

func newState() *state {
	return &state{active: map[string]live.Alert{}, guards: map[string]time.Time{}}
}

func guardKey(id source.ID) string {
	h := sha256.Sum256([]byte(id.Sender + "\x00" + id.Identifier + "\x00" + id.Sent.UTC().Format(time.RFC3339Nano)))
	return guardPrefix + hex.EncodeToString(h[:])
}

func same(a live.Alert, id source.ID) bool {
	return a.Sender == id.Sender && a.Identifier == id.Identifier && a.Sent.Equal(id.Sent)
}

// A CAP message is active while at least one info block is unexpired.
// An omitted expiry on any block leaves the message open-ended.
func expires(infos []source.Info) *time.Time {
	var latest *time.Time
	for _, i := range infos {
		if i.Expires == nil {
			return nil
		}
		if latest == nil || i.Expires.After(*latest) {
			latest = i.Expires
		}
	}
	return latest
}

func retiredAt(a live.Alert, at time.Time) bool { return a.Expires != nil && !a.Expires.After(at) }

func record(key string, value []byte) *kgo.Record {
	return &kgo.Record{Key: []byte(key), Value: value}
}

// apply and expire mutate the writer's private view. On any failure the
// writer discards that entire view and must restore committed Kafka state.
func (s *state) apply(r *kgo.Record, now time.Time) ([]*kgo.Record, error) {
	m, err := source.ParseCAP(r.Value)
	if err != nil {
		return nil, fmt.Errorf("invalid CAP at %d:%d: %w", r.Partition, r.Offset, err)
	}
	if string(r.Key) != m.ID.Identifier {
		return nil, errors.New("CAP identifier does not match record key")
	}
	// The lab has its own test topic. Exercise/Test messages never cancel
	// or create real alerts on the live path.
	if m.Status != "Actual" {
		return nil, nil
	}
	var writes []*kgo.Record
	if m.MsgType == "Cancel" || m.MsgType == "Update" {
		for _, ref := range m.References {
			key := guardKey(ref)
			if !s.guards[key].After(now) {
				until := now.Add(guardLife)
				s.guards[key] = until
				writes = append(writes, record(key, []byte(until.UTC().Format(time.RFC3339Nano))))
			}
			// Repeat the removal if an upsert-only writer was interrupted
			// between the guard and the tombstone.
			if old, exists := s.active[ref.Identifier]; exists && same(old, ref) {
				delete(s.active, ref.Identifier)
				writes = append(writes, record(ref.Identifier, nil))
			}
		}
	}
	// Even a superseded Update still invalidates its own predecessors.
	if m.MsgType == "Cancel" || s.guards[guardKey(m.ID)].After(now) {
		return writes, nil
	}
	id := m.ID.Identifier
	old, exists := s.active[id]
	if exists && !same(old, m.ID) {
		return nil, errors.New("different CAP identities share an active identifier")
	}
	a := live.Alert{
		Identifier: id, Sender: m.ID.Sender, Sent: m.ID.Sent, MsgType: m.MsgType,
		Expires: expires(m.Info), References: len(m.References),
	}
	for _, h := range r.Headers {
		if h.Key == "url" {
			a.URL = string(h.Value)
		}
	}
	if retiredAt(a, now) {
		// A first delivery may already be expired. It never enters the view.
		if exists {
			delete(s.active, id)
			writes = append(writes, record(id, nil))
		}
		return writes, nil
	}
	if exists {
		return writes, nil
	}
	b, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	s.active[id] = a
	return append(writes, record(id, b)), nil
}

func (s *state) expire(now time.Time) []*kgo.Record {
	var writes []*kgo.Record
	for id, a := range s.active {
		if retiredAt(a, now) || s.guards[guardKey(source.ID{Identifier: id, Sender: a.Sender, Sent: a.Sent})].After(now) {
			delete(s.active, id)
			writes = append(writes, record(id, nil))
		}
	}
	if !s.sweepAt.After(now) {
		for key, until := range s.guards {
			if !until.After(now) {
				delete(s.guards, key)
				writes = append(writes, record(key, nil))
			}
		}
		s.sweepAt = now.Add(time.Hour)
	}
	return writes
}

// DecodeActive filters internal guards and controls. A nil value with ok=true
// represents a deletion. A malformed row is never interpreted as a deletion.
func DecodeActive(r *kgo.Record) (key string, value *live.Alert, ok bool) {
	if r == nil || len(r.Key) == 0 || r.Key[0] == 0 || r.Attrs.IsControl() {
		return "", nil, false
	}
	key = string(r.Key)
	if r.Value == nil {
		return key, nil, true
	}
	var a live.Alert
	if json.Unmarshal(r.Value, &a) != nil || a.Identifier != key || a.Sender == "" || a.Sent.IsZero() || (a.MsgType != "Alert" && a.MsgType != "Update") {
		return "", nil, false
	}
	return key, &a, true
}

func (s *state) load(r *kgo.Record) error {
	if r.Attrs.IsControl() {
		return nil
	}
	if key := string(r.Key); strings.HasPrefix(key, guardPrefix) {
		if r.Value == nil {
			delete(s.guards, key)
			return nil
		}
		until, err := time.Parse(time.RFC3339Nano, string(r.Value))
		if err != nil {
			return errors.New("invalid retirement marker")
		}
		s.guards[key] = until
		return nil
	}
	id, a, ok := DecodeActive(r)
	if !ok {
		return fmt.Errorf("invalid active row at %d:%d", r.Partition, r.Offset)
	}
	if a == nil {
		delete(s.active, id)
	} else {
		s.active[id] = *a
	}
	return nil
}
