package watermark

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Store struct {
	db *ledger.DB
}

func New(db *ledger.DB) *Store {
	return &Store{db: db}
}

type Outbound struct {
	Collection string
	Seq        int64
	ID         string
	Body       []byte
}

type Send func(context.Context, Outbound) error

func (s *Store) PublishNext(ctx context.Context, send Send) (bool, error) {
	var sent bool
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		var collection string
		err := tx.QueryRow(ctx, `
			SELECT d.collection FROM delivery_state d
			JOIN outbox o ON o.collection=d.collection AND o.seq=d.published+1
			WHERE o.sent_at IS NULL ORDER BY o.inserted_at,d.collection LIMIT 1
			FOR UPDATE OF d SKIP LOCKED`).Scan(&collection)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var event Outbound
		err = tx.QueryRow(ctx, `
			SELECT o.collection,o.seq,o.event_id,o.envelope FROM delivery_state d
			JOIN outbox o ON o.collection=d.collection AND o.seq=d.published+1
			WHERE d.collection=$1 AND o.sent_at IS NULL`, collection).
			Scan(&event.Collection, &event.Seq, &event.ID, &event.Body)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := send(ctx, event); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE outbox SET sent_at=clock_timestamp() WHERE collection=$1 AND seq=$2",
			event.Collection, event.Seq); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE delivery_state SET published=$2,published_at=clock_timestamp() WHERE collection=$1",
			event.Collection, event.Seq)
		sent = err == nil
		return err
	})
	return sent, err
}

func State(ctx context.Context, q ledger.Query, collection string) (ledger.Delivery, error) {
	var d ledger.Delivery
	err := q.QueryRow(ctx, `
		SELECT published,received,published_at,received_at FROM delivery_state WHERE collection=$1`,
		collection).Scan(&d.Published, &d.Received, &d.PublishedAt, &d.ReceivedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, ledger.Fail(ledger.Missing, "collection does not exist")
	}
	return d, err
}

func (s *Store) State(ctx context.Context, collection string) (ledger.Delivery, error) {
	return State(ctx, s.db.Query(), collection)
}

func (s *Store) Ingest(ctx context.Context, event Event) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		r := event.Revision
		var dbID string
		var identical bool
		err := tx.QueryRow(ctx, `
			SELECT event_id,envelope=$4::jsonb FROM outbox WHERE collection=$1 AND seq=$2 AND event_id=$3`,
			r.Collection, r.Seq, event.ID, body).Scan(&dbID, &identical)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !identical) {
			return ledger.Fail(ledger.Conflict, "delivery does not match the recorded event")
		}
		if err != nil {
			return err
		}
		var received int64
		if err := tx.QueryRow(ctx, "SELECT received FROM delivery_state WHERE collection=$1 FOR UPDATE", r.Collection).
			Scan(&received); err != nil {
			return err
		}

		res, err := tx.Exec(ctx, `
			INSERT INTO inbox(collection,seq,event_id,envelope) VALUES ($1,$2,$3,$4::jsonb)
			ON CONFLICT (collection,seq) DO NOTHING`, r.Collection, r.Seq, dbID, body)
		if err != nil {
			return err
		}
		if res.RowsAffected() == 0 {
			return nil
		}
		if r.Seq != received+1 {
			return nil
		}
		return closeReceiveGap(ctx, tx, r.Collection, received)
	})
}

func closeReceiveGap(ctx context.Context, tx pgx.Tx, collection string, received int64) error {
	// Only walk rows that can extend the contiguous receive watermark. Old
	// inbox entries are retained for subscriber catch-up and receipt lookup.
	const advance = `
		WITH RECURSIVE consecutive(seq) AS (
		    SELECT $2::bigint
		    UNION ALL
		    SELECT i.seq FROM consecutive p JOIN inbox i ON i.collection=$1 AND i.seq=p.seq+1
		    WHERE p.seq<9223372036854775807
		)
		UPDATE delivery_state SET received=(SELECT max(seq) FROM consecutive),received_at=clock_timestamp()
		WHERE collection=$1
	`
	_, err := tx.Exec(ctx, advance, collection, received)
	return err
}
