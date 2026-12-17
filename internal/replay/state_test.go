package replay

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestMessageLifecycles(t *testing.T) {
	docs := Fixture()
	if len(docs) != 9 || !bytes.Equal(docs[2], docs[6]) {
		t.Fatal("expected nine deliveries including one identical retry")
	}
	want := []string{"activated", "activated", "updated", "cancelled", "cancelled", "suppressed", "duplicate", "expired", "activated"}
	s := NewState()
	for i, b := range docs {
		msg, out, err := s.Apply(b, asOf)
		if err != nil || msg.Status != "Test" || out != want[i] {
			t.Fatalf("row %d: %+v %s %v", i+1, msg, out, err)
		}
		if got := labels(s.Active(asOf)); !slices.Equal(got, oracle[i]) {
			t.Fatalf("row %d: %v != %v", i+1, got, oracle[i])
		}
	}
	if len(s.seen) != 8 || len(s.suppressed) != 3 {
		t.Fatalf("seen %d; suppressed %d", len(s.seen), len(s.suppressed))
	}
	// Check expiry without delivering anything else.
	for _, test := range []struct {
		delta  time.Duration
		active []string
	}{
		{-time.Second, []string{"B", "F", "G"}},
		{0, []string{"B", "G"}},
		{230 * time.Minute, []string{}},
	} {
		if got := labels(s.Active(asOf.Add(test.delta))); !slices.Equal(got, test.active) {
			t.Errorf("%s: got %v, want %v", test.delta, got, test.active)
		}
	}
}

func TestResumeAfterEveryPrefix(t *testing.T) {
	docs := Fixture()
	for n := 1; n < len(docs); n++ {
		s := NewState()
		for _, raw := range docs[:n] {
			if _, _, err := s.Apply(raw, asOf); err != nil {
				t.Fatal(err)
			}
		}
		saved, err := s.snapshot(int64(n))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := restore(saved, int64(n+1)); err == nil {
			t.Fatalf("accepted stale checkpoint at %d", n)
		}
		next, err := restore(saved, int64(n))
		if err != nil {
			t.Fatal(err)
		}
		again, err := next.snapshot(int64(n))
		if err != nil || !bytes.Equal(saved, again) {
			t.Fatalf("unstable checkpoint after %d", n)
		}
		for i := n; i < len(docs); i++ {
			_, out, err := next.Apply(docs[i], asOf)
			if err != nil {
				t.Fatal(err)
			}
			if (i == 5 && out != "suppressed") || (i == 6 && out != "duplicate") {
				t.Fatalf("at %d after restoring %d: %s", i+1, n, out)
			}
			if !slices.Equal(labels(next.Active(asOf)), oracle[i]) {
				t.Fatalf("wrong state at %d after restoring %d", i+1, n)
			}
		}
	}
}

func TestOldReaderLeavesTwoStaleMessages(t *testing.T) {
	old := NewState()
	old.ignoreCancel = true
	for _, b := range Fixture() {
		if _, _, err := old.Apply(b, asOf); err != nil {
			t.Fatal(err)
		}
	}
	if ids := labels(old.Active(asOf)); !slices.Equal(ids, []string{"B", "E", "G", "U"}) {
		t.Fatalf("negative control failed, got %v", ids)
	}
}

func TestIDAndDigest(t *testing.T) {
	s := NewState()
	original := Fixture()[0]
	apply := func(doc []byte, want string) {
		t.Helper()
		if _, got, err := s.Apply(doc, asOf); err != nil || got != want {
			t.Fatalf("%s %v", got, err)
		}
	}
	apply(original, "activated")
	changed := bytes.Replace(original, []byte("Relay simulation"), []byte("Conflicting text"), 1)
	if _, _, err := s.Apply(changed, asOf); !errors.Is(err, ErrConflict) {
		t.Fatalf("wanted conflict: %v", err)
	}
	if _, _, err := s.Apply([]byte("<bad>"), asOf); err == nil {
		t.Fatal("wanted parse error")
	}
	apply(original, "duplicate")
	apply(bytes.Replace(original, []byte(sender), []byte("x@example.invalid"), 1), "activated")
	apply(bytes.Replace(original, []byte("12:00:00"), []byte("12:01:00"), 1), "activated")
	if got := s.Active(asOf); len(got) != 3 {
		t.Fatalf("identifier collision: %v", got)
	}
}

func TestMultipleInfoExpiry(t *testing.T) {
	// Add a second block to F, which expires exactly at the fixed cutoff.
	for _, test := range []struct {
		extra                  string
		atCutoff, oneHourLater bool
	}{
		{"", true, true},
		{"<expires>2026-12-16T12:11:00Z</expires>", true, false},
		{"<expires>2026-12-16T12:09:00Z</expires>", false, false},
	} {
		s := NewState()
		raw := bytes.Replace(Fixture()[7], []byte("</alert>"), []byte("<info><language>fr-CA</language>"+test.extra+"</info></alert>"), 1)
		if _, _, err := s.Apply(raw, asOf); err != nil {
			t.Fatal(err)
		}
		if live := len(s.Active(asOf)) > 0; live != test.atCutoff {
			t.Errorf("wrong lifetime for %q", test.extra)
		}
		if live := len(s.Active(asOf.Add(time.Hour))) > 0; live != test.oneHourLater {
			t.Errorf("wrong open-ended lifetime for %q", test.extra)
		}
	}
}

func TestReorderedDeliveriesConverge(t *testing.T) {
	// Reordering can change intermediate views. After the entire fixture is
	// present, all referenced IDs and expirations yield the same final set.
	rng := rand.New(rand.NewPCG(42, 149))
	docs := Fixture()
	for range 100 {
		order := rng.Perm(len(docs))
		s := NewState()
		for _, i := range order {
			if _, _, err := s.Apply(docs[i], asOf); err != nil {
				t.Fatal(err)
			}
		}
		if got := labels(s.Active(asOf)); !slices.Equal(got, []string{"B", "G"}) {
			t.Fatalf("order %v produced %v", order, got)
		}
	}
}
