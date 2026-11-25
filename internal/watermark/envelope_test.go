package watermark

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"tagweir/internal/ledger"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	input := ledger.Revision{
		Collection: "catalog", Seq: 10, Artifact: "case", Label: "qa", Version: 4,
		Author: "workcell", Category: "historical", Value: "new note", Previous: 3,
		RecordedAt: time.Unix(1234567, 1000),
	}
	event := NewEvent(input)
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Decode(data)
	if err != nil || out.ID != "catalog:10" || !out.Revision.RecordedAt.Equal(input.RecordedAt) || out.Revision.Category != "historical" {
		t.Fatalf("unexpected event: %+v (%v)", out, err)
	}
	corrupt := bytes.Replace(data, []byte("catalog:10"), []byte("catalog:11"), 1)
	if _, err := Decode(corrupt); err == nil {
		t.Fatal("mismatched identity accepted")
	}
	if _, err := Decode(append(data, []byte("{}")...)); err == nil {
		t.Fatal("additional record accepted")
	}
}
