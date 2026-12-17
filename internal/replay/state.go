// Package replay runs a bounded, single-partition recovery experiment.
// It materializes message identity and lifetime, not per-area public warnings.
package replay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"datamart-relay/internal/source"
)

var ErrConflict = errors.New("same CAP identity with different content")

type entry struct {
	ID        source.ID  `json:"id"`
	Digest    string     `json:"sha256"`
	Candidate bool       `json:"candidate"`
	Until     *time.Time `json:"until,omitempty"`
}

// State tracks both delivered IDs and referenced IDs. A cancellation may
// precede its target and must outlive removal of that target from active views.
// This lab is finite. A long-running relay would need a bounded retention policy
// for both maps, covering the longest tolerated redelivery and replay interval.
type State struct {
	seen         map[source.ID]entry
	suppressed   map[source.ID]bool
	ignoreCancel bool // intentionally faulty reader, used only as a negative control
}

func NewState() *State {
	return &State{seen: make(map[source.ID]entry), suppressed: make(map[source.ID]bool)}
}

func digest(v []byte) string {
	h := sha256.Sum256(v)
	return hex.EncodeToString(h[:])
}

// An active message has at least one non-expired info block. An absent
// expires is open-ended. No inference about individual areas is made.
func latestExpiry(infos []source.Info) *time.Time {
	var last *time.Time
	for _, i := range infos {
		if i.Expires == nil {
			return nil
		}
		if last == nil || last.Before(*i.Expires) {
			t := *i.Expires
			last = &t
		}
	}
	return last
}

func (s *State) Apply(raw []byte, at time.Time) (source.CAP, string, error) {
	m, err := source.ParseCAP(raw)
	if err != nil {
		return m, "", err
	}
	h := digest(raw)
	if old, ok := s.seen[m.ID]; ok {
		if old.Digest != h {
			return m, "conflict", fmt.Errorf("%w: %s", ErrConflict, m.ID.Identifier)
		}
		return m, "duplicate", nil
	}
	item := entry{ID: m.ID, Digest: h, Candidate: m.MsgType != "Cancel", Until: latestExpiry(m.Info)}
	s.seen[m.ID] = item
	if m.MsgType == "Cancel" && s.ignoreCancel {
		return m, "ignored", nil
	}
	if m.MsgType == "Update" || m.MsgType == "Cancel" {
		for _, r := range m.References {
			s.suppressed[r] = true
		}
	}
	switch {
	case !item.Candidate:
		return m, "cancelled", nil
	case s.suppressed[m.ID]:
		return m, "suppressed", nil
	case item.Until != nil && !item.Until.After(at):
		return m, "expired", nil
	case m.MsgType == "Update":
		return m, "updated", nil
	default:
		return m, "activated", nil
	}
}

func compareID(a, b source.ID) int {
	if c := strings.Compare(a.Identifier, b.Identifier); c != 0 {
		return c
	}
	if c := strings.Compare(a.Sender, b.Sender); c != 0 {
		return c
	}
	return a.Sent.Compare(b.Sent)
}

// Active projects the messages received so far at the given expiry clock.
// No incoming message is needed to age out an info block.
func (s *State) Active(at time.Time) []source.ID {
	ids := make([]source.ID, 0)
	for id, e := range s.seen {
		if e.Candidate && !s.suppressed[id] && (e.Until == nil || e.Until.After(at)) {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, compareID)
	return ids
}

type checkpoint struct {
	Next       int64       `json:"next_offset"`
	Seen       []entry     `json:"seen"`
	Suppressed []source.ID `json:"suppressed"`
}

// Checkpoints store all three pieces needed to resume at the next offset.
// Sort maps before serialization to make the checkpoint digest reproducible.
func (s *State) snapshot(next int64) ([]byte, error) {
	c := checkpoint{Next: next}
	for _, v := range s.seen {
		c.Seen = append(c.Seen, v)
	}
	for id := range s.suppressed {
		c.Suppressed = append(c.Suppressed, id)
	}
	slices.SortFunc(c.Seen, func(i, j entry) int { return compareID(i.ID, j.ID) })
	slices.SortFunc(c.Suppressed, compareID)
	return json.Marshal(c)
}

func restore(b []byte, next int64) (*State, error) {
	var c checkpoint
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.Next != next || len(c.Seen) == 0 {
		return nil, fmt.Errorf("checkpoint offset %d cannot resume at %d (%d entries)", c.Next, next, len(c.Seen))
	}
	s := NewState()
	for _, v := range c.Seen {
		s.seen[v.ID] = v
	}
	for _, id := range c.Suppressed {
		s.suppressed[id] = true
	}
	return s, nil
}
