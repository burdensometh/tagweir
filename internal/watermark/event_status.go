package watermark

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type EventStatus struct {
	Event                      Event      `json:"event"`
	StagedAt                   time.Time  `json:"staged_at"`
	ConfirmedAt                *time.Time `json:"confirmed_at"`
	ReceivedAt                 *time.Time `json:"received_at"`
	SubReceiptCount            int64      `json:"subscription_receipts"`
	IncludedInPublishWatermark bool       `json:"included_in_publish_watermark"`
	IncludedInReceiveWatermark bool       `json:"included_in_receive_watermark"`
}

func (s *Store) EventStatus(ctx context.Context, collection string, seq int64) (EventStatus, error) {
	if seq <= 0 {
		return EventStatus{}, ledger.Fail(ledger.Invalid, "event revision must be positive")
	}
	const statement = `
		SELECT o.envelope,o.inserted_at,o.sent_at,i.received_at,
		       (SELECT count(*) FROM receipts r WHERE r.collection=o.collection AND r.seq=o.seq),
		       o.seq<=d.published,o.seq<=d.received
		FROM outbox o JOIN delivery_state d USING(collection) LEFT JOIN inbox i USING(collection,seq)
		WHERE o.collection=$1 AND o.seq=$2
	`
	var item EventStatus
	var envelope []byte
	err := s.db.Query().QueryRow(ctx, statement, collection, seq).
		Scan(&envelope, &item.StagedAt, &item.ConfirmedAt, &item.ReceivedAt,
			&item.SubReceiptCount, &item.IncludedInPublishWatermark, &item.IncludedInReceiveWatermark)
	if errors.Is(err, pgx.ErrNoRows) {
		return item, ledger.Fail(ledger.Missing, "event revision was not found")
	}
	if err != nil {
		return item, err
	}
	if err := json.Unmarshal(envelope, &item.Event); err != nil {
		return EventStatus{}, err
	}
	return item, nil
}
