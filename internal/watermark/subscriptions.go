package watermark

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Join struct {
	ID             string `json:"id"`
	ArtifactPrefix string `json:"artifact_prefix"`
	Label          string `json:"label"`
	Mode           string `json:"mode"`
	After          *int64 `json:"after,omitempty"`
}

type Subscription struct {
	Collection     string    `json:"collection"`
	ID             string    `json:"id"`
	ArtifactPrefix string    `json:"artifact_prefix"`
	Label          string    `json:"label"`
	Mode           string    `json:"mode"`
	StartAfter     int64     `json:"start_after"`
	Through        int64     `json:"through"`
	Status         string    `json:"status"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

func (j Join) validate() error {
	if err := ledger.ValidateID("subscription", j.ID); err != nil {
		return err
	}
	if j.ArtifactPrefix != "" {
		if err := ledger.ValidateID("artifact_prefix", j.ArtifactPrefix); err != nil {
			return err
		}
	}
	if j.Label != "" {
		if err := ledger.ValidateID("label", j.Label); err != nil {
			return err
		}
	}
	if j.Mode != "all" && j.Mode != "current" {
		return ledger.Fail(ledger.Invalid, "mode must be all or current")
	}
	if j.After != nil && *j.After < 0 {
		return ledger.Fail(ledger.Invalid, "after must be nonnegative")
	}
	return nil
}

const subColumns = "collection,id,artifact_prefix,label,mode,start_after,through,status,created_at,updated_at"

func readSubscription(scanner ledger.Scanner) (Subscription, error) {
	var s Subscription
	err := scanner.Scan(&s.Collection, &s.ID, &s.ArtifactPrefix, &s.Label, &s.Mode,
		&s.StartAfter, &s.Through, &s.Status, &s.CreatedAt, &s.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ledger.Fail(ledger.Missing, "subscription does not exist")
	}
	return s, err
}

func findSubscription(ctx context.Context, q ledger.Query, collection, id string) (Subscription, error) {
	return readSubscription(q.QueryRow(ctx, "SELECT "+subColumns+
		" FROM subscriptions WHERE collection=$1 AND id=$2", collection, id))
}

func (s *Store) Subscription(ctx context.Context, collection, id string) (Subscription, error) {
	return findSubscription(ctx, s.db.Query(), collection, id)
}

func (s *Store) Join(ctx context.Context, collection string, join Join) (Subscription, error) {
	if err := join.validate(); err != nil {
		return Subscription{}, err
	}
	var result Subscription
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		out, err := findSubscription(ctx, tx, collection, join.ID)
		if err == nil {
			if out.ArtifactPrefix != join.ArtifactPrefix || out.Label != join.Label ||
				out.Mode != join.Mode || (join.After != nil && *join.After != out.StartAfter) {
				return ledger.Fail(ledger.Conflict, "subscription id already has a different definition")
			}
			result = out
			return nil
		}
		if !ledger.IsCode(err, ledger.Missing) {
			return err
		}
		after := coll.Tail
		if join.After != nil {
			after = *join.After
		}
		if after > coll.Tail {
			return ledger.Fail(ledger.Invalid, "subscription starts beyond the current tail")
		}
		result, err = readSubscription(tx.QueryRow(ctx, `
			INSERT INTO subscriptions (collection,id,artifact_prefix,label,mode,start_after,through)
			VALUES ($1,$2,$3,$4,$5,$6,$6) RETURNING `+subColumns,
			collection, join.ID, join.ArtifactPrefix, join.Label, join.Mode, after))
		return err
	})
	return result, err
}

func (s *Store) List(ctx context.Context, collection, after string, limit int) ([]Subscription, error) {
	if limit < 1 || limit > ledger.MaxPage {
		return nil, ledger.Fail(ledger.Invalid, "invalid subscription page size")
	}
	result := make([]Subscription, 0)
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.FindCollection(ctx, tx, collection); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT "+subColumns+`
			FROM subscriptions WHERE collection=$1 AND id>$2 ORDER BY id LIMIT $3`,
			collection, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			sub, err := readSubscription(rows)
			if err != nil {
				return err
			}
			result = append(result, sub)
		}
		return rows.Err()
	})
	return result, err
}

func (s *Store) Pause(ctx context.Context, collection, id string, paused bool) (Subscription, error) {
	status := "active"
	if paused {
		status = "paused"
	}
	return readSubscription(s.db.Query().QueryRow(ctx, `
		UPDATE subscriptions SET status=$3,
		    updated_at=CASE WHEN status=$3 THEN updated_at ELSE clock_timestamp() END
		WHERE collection=$1 AND id=$2 RETURNING `+subColumns, collection, id, status))
}

func (s *Store) AdvanceSubscription(ctx context.Context, size int) (bool, error) {
	var progress bool
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		var collection, id string
		var received int64
		err := tx.QueryRow(ctx, `
			SELECT s.collection,s.id,d.received FROM subscriptions s JOIN delivery_state d USING(collection)
			WHERE s.status='active' AND s.through<d.received ORDER BY s.updated_at,s.collection,s.id
			LIMIT 1 FOR UPDATE OF s SKIP LOCKED`).Scan(&collection, &id, &received)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		sub, err := findSubscription(ctx, tx, collection, id)
		if err != nil {
			return err
		}
		target := sub.Through + min(int64(size), received-sub.Through)
		if target <= sub.Through {
			return nil
		}
		if err := materialize(ctx, tx, sub, target); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE subscriptions SET through=$3,updated_at=clock_timestamp() WHERE collection=$1 AND id=$2`,
			collection, id, target)
		progress = err == nil
		return err
	})
	return progress, err
}

func materialize(ctx context.Context, tx pgx.Tx, sub Subscription, target int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO receipts(collection,subscription,seq,event_id)
		SELECT collection,$2,seq,event_id FROM inbox
		WHERE collection=$1 AND seq>$3 AND seq<=$4
		  AND starts_with(envelope->'revision'->>'artifact',$5)
		  AND ($6='' OR envelope->'revision'->>'label'=$6)
		  AND ($7='all' OR envelope->'revision'->>'category'=$7)
		ORDER BY seq ON CONFLICT (collection,subscription,seq) DO NOTHING`,
		sub.Collection, sub.ID, sub.Through, target, sub.ArtifactPrefix, sub.Label, sub.Mode)
	return err
}

type Receipt struct {
	Subscription string    `json:"subscription"`
	Event        Event     `json:"event"`
	DeliveredAt  time.Time `json:"delivered_at"`
}

type Receipts struct {
	Through int64     `json:"through"`
	Next    int64     `json:"next"`
	More    bool      `json:"more"`
	Rows    []Receipt `json:"rows"`
}

func (s *Store) Receipts(ctx context.Context, collection, id string, after int64, through *int64, limit int) (Receipts, error) {
	if after < 0 || limit < 1 || limit > ledger.MaxPage {
		return Receipts{}, ledger.Fail(ledger.Invalid, "invalid receipt bounds")
	}
	result := Receipts{Next: after, Rows: make([]Receipt, 0)}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		sub, err := findSubscription(ctx, tx, collection, id)
		if err != nil {
			return err
		}
		result.Through = sub.Through
		if through != nil {
			if *through > sub.Through {
				return ledger.Fail(ledger.Invalid, "through exceeds the subscriber's completed window")
			}
			result.Through = *through
		}
		if result.Through < after {
			return ledger.Fail(ledger.Invalid, "through precedes after")
		}
		return readReceipts(ctx, tx, sub, after, limit, &result)
	})
	return result, err
}

func readReceipts(ctx context.Context, tx pgx.Tx, sub Subscription, after int64, limit int, result *Receipts) error {
	rows, err := tx.Query(ctx, `
		SELECT i.envelope,r.delivered_at FROM receipts r JOIN inbox i USING(collection,seq)
		WHERE r.collection=$1 AND r.subscription=$2 AND r.seq>$3 AND r.seq<=$4 ORDER BY r.seq LIMIT $5`,
		sub.Collection, sub.ID, after, result.Through, limit+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if len(result.Rows) == limit {
			result.More = true
			break
		}
		receipt := Receipt{Subscription: sub.ID}
		var body []byte
		if err := rows.Scan(&body, &receipt.DeliveredAt); err != nil {
			return err
		}
		if err := json.Unmarshal(body, &receipt.Event); err != nil {
			return err
		}
		result.Rows = append(result.Rows, receipt)
		result.Next = receipt.Event.Revision.Seq
	}
	return rows.Err()
}
