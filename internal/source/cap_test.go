package source

import (
	"strings"
	"testing"
	"time"
)

const update = `<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
    <identifier>update</identifier>
    <sender>station@example.invalid</sender>
    <sent>2026-01-01T07:15:00-05:00</sent>
    <status>Test</status><scope>Public</scope><msgType>Update</msgType>
    <references>
        station@example.invalid,first,2026-01-01T07:00:00-05:00
        station@example.invalid,second,2026-01-01T12:10:00Z
    </references>
    <info><language>en-CA</language><expires>2026-01-01T13:00:00Z</expires></info>
    <info><language>fr-CA</language></info>
</alert>`

func TestCAPLifecycles(t *testing.T) {
	a, err := ParseCAP([]byte(update))
	if err != nil {
		t.Fatal(err)
	}
	first := ID{"station@example.invalid", "first", time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	if a.ID.Sent.Hour() != 12 || a.ID.Sent.Location() != time.UTC || len(a.References) != 2 || a.References[0] != first || a.References[1].Identifier != "second" {
		t.Fatalf("incomplete references: %+v", a)
	}
	if len(a.Info) != 2 || a.Info[0].Language != "en-CA" || a.Info[0].Expires.Hour() != 13 || a.Info[1].Expires != nil {
		t.Fatalf("info: %+v", a.Info)
	}
	cancel := strings.Replace(strings.Split(update, "<info>")[0]+"</alert>", "Update", "Cancel", 1)
	if _, err := ParseCAP([]byte(cancel)); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidCAP(t *testing.T) {
	for _, s := range []string{
		"<alert/>", update + update, update + "not XML", strings.Repeat("x", MaxBytes+1),
		strings.Replace(update, "-05:00", "?", 1),
		strings.Replace(update, "13:00:00", "31:00:00", 1),
		strings.Replace(update, "first,", "first", 1),
		strings.Replace(update, "Public", "Restricted", 1),
		strings.Replace(update, "<identifier>update", "<identifier>", 1),
		strings.ReplaceAll(update, "references", "unused"),
	} {
		if _, err := ParseCAP([]byte(s)); err == nil {
			t.Error("invalid XML passed")
		}
	}
}
