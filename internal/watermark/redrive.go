package watermark

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"tagweir/internal/ledger"
)

type ReplayReport struct {
	Collection string `json:"collection"`
	ID         string `json:"event_id"`
	Seq        int64  `json:"seq"`
}

func (s *Store) Replay(ctx context.Context, b Broker, collection string, seq int64) (ReplayReport, error) {
	if err := ledger.ValidateID("collection", collection); err != nil {
		return ReplayReport{}, err
	}
	if seq < 1 {
		return ReplayReport{}, ledger.Fail(ledger.Invalid, "revision must be positive")
	}
	var event Outbound
	err := s.db.Query().QueryRow(ctx, `
		SELECT collection,seq,event_id,envelope FROM outbox WHERE collection=$1 AND seq=$2 AND sent_at IS NOT NULL`,
		collection, seq).Scan(&event.Collection, &event.Seq, &event.ID, &event.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReplayReport{}, ledger.Fail(ledger.Missing, "only previously published revisions can be replayed")
	}
	if err != nil {
		return ReplayReport{}, err
	}
	ch, err := b.connect(ctx)
	if err != nil {
		return ReplayReport{}, err
	}
	defer ch.close()
	if err := ch.Confirm(false); err != nil {
		return ReplayReport{}, err
	}
	if err := send(ctx, ch.Channel, ch.NotifyReturn(make(chan amqp.Return, 1)), b.Queue, event); err != nil {
		return ReplayReport{}, fmt.Errorf("republish %s: %w", event.ID, err)
	}
	return ReplayReport{Collection: collection, ID: event.ID, Seq: event.Seq}, nil
}
