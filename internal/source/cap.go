// Package source decodes the delivery and lifecycle fields used by the relay.
// It does not interpret warning severity or replace a full CAP validator.
package source

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

const MaxBytes = 512 << 10

// ID names one message. Instants use UTC, including those in references.
type ID struct {
	Sender     string    `json:"sender"`
	Identifier string    `json:"identifier"`
	Sent       time.Time `json:"sent"`
}

type Info struct {
	Language string     `json:"language"`
	Expires  *time.Time `json:"expires,omitempty"`
}

type CAP struct {
	ID         ID     `json:"id"`
	MsgType    string `json:"msg_type"`
	Status     string `json:"status"`
	Scope      string `json:"scope"`
	References []ID   `json:"references,omitempty"`
	Info       []Info `json:"info,omitempty"`
}

func messageID(sender, identifier, sent string) (ID, error) {
	sender, identifier = strings.TrimSpace(sender), strings.TrimSpace(identifier)
	if sender == "" || identifier == "" || strings.ContainsAny(sender+identifier, " ,\r\n\t") {
		return ID{}, errors.New("missing or invalid CAP identifier or sender")
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(sent))
	if err != nil {
		return ID{}, errors.New("invalid CAP sent timestamp")
	}
	return ID{sender, identifier, t.UTC()}, nil
}

// ParseCAP extracts the CAP 1.2 fields needed to reconstruct message status.
// An absent expiry is distinct from an expiry in the past.
func ParseCAP(b []byte) (CAP, error) {
	if len(b) > MaxBytes {
		return CAP{}, errors.New("CAP exceeds byte limit")
	}
	var a struct {
		XMLName    xml.Name `xml:"urn:oasis:names:tc:emergency:cap:1.2 alert"`
		Sender     string   `xml:"sender"`
		Identifier string   `xml:"identifier"`
		Sent       string   `xml:"sent"`
		MsgType    string   `xml:"msgType"`
		Scope      string   `xml:"scope"`
		Status     string   `xml:"status"`
		References string   `xml:"references"`
		Info       []struct {
			Language string `xml:"language"`
			Expires  string `xml:"expires"`
		} `xml:"info"`
	}
	dec := xml.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&a); err != nil {
		return CAP{}, fmt.Errorf("CAP XML: %w", err)
	}
	for {
		tk, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return CAP{}, err
		}
		if _, ok := tk.(xml.Comment); ok {
			continue
		}
		if ch, ok := tk.(xml.CharData); !ok || len(bytes.TrimSpace(ch)) != 0 {
			return CAP{}, errors.New("trailing content after CAP alert")
		}
	}
	id, err := messageID(a.Sender, a.Identifier, a.Sent)
	if err != nil {
		return CAP{}, err
	}
	m := CAP{ID: id, MsgType: strings.TrimSpace(a.MsgType), Status: strings.TrimSpace(a.Status), Scope: strings.TrimSpace(a.Scope)}
	if m.Scope != "Public" || (m.Status != "Actual" && m.Status != "Test" && m.Status != "Exercise") {
		return CAP{}, errors.New("unsupported CAP status or scope")
	}
	switch m.MsgType {
	case "Alert", "Update", "Cancel":
	default:
		return CAP{}, errors.New("unsupported CAP message type")
	}
	for _, ref := range strings.Fields(a.References) {
		p := strings.Split(ref, ",")
		if len(p) != 3 {
			return CAP{}, errors.New("invalid CAP reference triple")
		}
		r, err := messageID(p[0], p[1], p[2])
		if err != nil {
			return CAP{}, fmt.Errorf("CAP reference: %w", err)
		}
		m.References = append(m.References, r)
	}
	if m.MsgType != "Alert" && len(m.References) == 0 {
		return CAP{}, errors.New("Update and Cancel require references")
	}
	if m.MsgType != "Cancel" && len(a.Info) == 0 {
		return CAP{}, errors.New("CAP alert or update requires info")
	}
	for _, v := range a.Info {
		i := Info{Language: strings.TrimSpace(v.Language)}
		if raw := strings.TrimSpace(v.Expires); raw != "" {
			t, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				return CAP{}, errors.New("invalid CAP expires timestamp")
			}
			t = t.UTC()
			i.Expires = &t
		}
		m.Info = append(m.Info, i)
	}
	return m, nil
}
