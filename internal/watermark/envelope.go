package watermark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

const EnvelopeVersion = 1
const Kind = "tag.revised"
const MaxEnvelope = 32 * 1024

type Event struct {
	Format   int             `json:"format"`
	ID       string          `json:"id"`
	Kind     string          `json:"kind"`
	Revision ledger.Revision `json:"revision"`
}

func EventID(collection string, sequence int64) string {
	return fmt.Sprintf("%s:%d", collection, sequence)
}

func NewEvent(r ledger.Revision) Event {
	r.RecordedAt = r.RecordedAt.UTC()
	return Event{Format: EnvelopeVersion, ID: EventID(r.Collection, r.Seq), Kind: Kind, Revision: r}
}

func Stage(ctx context.Context, tx pgx.Tx, revision ledger.Revision) error {
	event := NewEvent(revision)
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (collection,seq,event_id,envelope) VALUES ($1,$2,$3,$4::jsonb)`,
		revision.Collection, revision.Seq, event.ID, body)
	return err
}

func Decode(body []byte) (Event, error) {
	if len(body) == 0 || len(body) > MaxEnvelope {
		return Event{}, fmt.Errorf("invalid envelope length %d", len(body))
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	var e Event
	if err := d.Decode(&e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return Event{}, fmt.Errorf("trailing data after event")
	}
	return e, e.Validate()
}

func (e Event) Validate() error {
	r := e.Revision
	if e.Format != EnvelopeVersion || e.Kind != Kind {
		return fmt.Errorf("unsupported event format or kind")
	}
	if r.Seq <= 0 || e.ID != EventID(r.Collection, r.Seq) {
		return fmt.Errorf("event identity and revision do not match")
	}
	if err := ledger.ValidateID("collection", r.Collection); err != nil {
		return err
	}
	if err := ledger.ValidateID("author", r.Author); err != nil {
		return err
	}
	check := ledger.Change{Artifact: r.Artifact, Label: r.Label, Version: r.Version, Value: r.Value, Delete: r.Deleted}
	if err := check.Validate(); err != nil {
		return err
	}
	if r.Previous < 0 || r.Previous >= r.Seq || r.RecordedAt.Equal(time.Time{}) {
		return fmt.Errorf("invalid revision context")
	}
	if r.Category != "current" && r.Category != "historical" {
		return fmt.Errorf("invalid revision category")
	}
	return nil
}
