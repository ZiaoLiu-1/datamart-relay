package replay

import (
	"fmt"
	"strings"
	"time"

	"datamart-relay/internal/source"
)

// The virtual clock is independent of the broker's timestamp and the host
// clock. Only the delivery order differs from CAP sent order.
var asOf = time.Date(2026, 12, 16, 12, 10, 0, 0, time.UTC)

const sender = "relay@example.invalid"

// Keep the oracle hand-authored. Computing it with State would let a faulty
// implementation validate itself. Display IDs are unique to this fixture.
var oracle = [][]string{
	{"A"}, {"A", "B"}, {"B", "U"}, {"B"}, {"B"}, {"B"}, {"B"}, {"B"}, {"B", "G"},
}

func labels(ids []source.ID) []string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = id.Identifier
	}
	return names
}

// Fixture produces original synthetic CAP Test documents. The repeated U is
// byte-for-byte identical but gets its own independent Kafka offset.
func Fixture() [][]byte {
	const regular = "16:00"
	type spec struct {
		id, sent, kind, until string
		refs                  []string
	}
	rows := []spec{
		{"A", "12:00", "Alert", regular, nil},
		{"B", "12:01", "Alert", regular, nil},
		{"U", "12:02", "Update", regular, []string{"A"}},
		{"C", "12:04", "Cancel", "", []string{"A", "U"}},
		{"D", "12:05", "Cancel", "", []string{"E"}},
		{"E", "12:03", "Alert", regular, nil},
		{"U", "12:02", "Update", regular, []string{"A"}},
		{"F", "12:06", "Alert", "12:10", nil},
		{"G", "12:07", "Alert", regular, nil},
	}
	iso := func(hm string) string { return asOf.Format(time.DateOnly) + "T" + hm + ":00+00:00" }
	sent := map[string]string{}
	for _, row := range rows {
		sent[row.id] = iso(row.sent)
	}
	out := make([][]byte, 0, len(rows))
	for _, row := range rows {
		var b strings.Builder
		fmt.Fprintf(&b, `<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2"><identifier>%s</identifier><sender>%s</sender><sent>%s</sent><status>Test</status><msgType>%s</msgType><scope>Public</scope>`, row.id, sender, sent[row.id], row.kind)
		if len(row.refs) > 0 {
			refs := make([]string, len(row.refs))
			for i, id := range row.refs {
				refs[i] = sender + "," + id + "," + sent[id]
			}
			fmt.Fprintf(&b, "<references>%s</references>", strings.Join(refs, " "))
		}
		if row.until != "" {
			fmt.Fprintf(&b, `<info><language>en-CA</language><category>Met</category><event>Relay simulation</event><urgency>Unknown</urgency><severity>Unknown</severity><certainty>Unknown</certainty><expires>%s</expires><area><areaDesc>Test region</areaDesc></area></info>`, iso(row.until))
		}
		b.WriteString("</alert>")
		out = append(out, []byte(b.String()))
	}
	return out
}
