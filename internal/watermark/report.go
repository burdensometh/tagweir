package watermark

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Gap struct {
	From    int64      `json:"from"`
	Through int64      `json:"through"`
	Total   int64      `json:"total"`
	First   *int64     `json:"first,omitempty"`
	Oldest  *time.Time `json:"oldest,omitempty"`
}

type DeliveryReport struct {
	ledger.Delivery
	Tail                 int64  `json:"tail"`
	Unconfirmed          Gap    `json:"unconfirmed"`
	Unseen               Gap    `json:"unseen"`
	SubscribersBehind    int64  `json:"subscribers_behind"`
	PausedSubscribers    int64  `json:"paused_subscribers"`
	SubscriberMinThrough *int64 `json:"subscriber_min_through,omitempty"`
}

func (s *Store) Report(ctx context.Context, collection string) (DeliveryReport, error) {
	var out DeliveryReport
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		c, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		out.Tail = c.Tail
		out.Delivery, err = State(ctx, tx, collection)
		if err != nil {
			return err
		}
		out.Unconfirmed.From = out.Published
		out.Unconfirmed.Through = c.Tail
		out.Unseen.From = out.Received
		out.Unseen.Through = max(out.Received, out.Published)
		if err := inspectOutbox(ctx, tx, collection, &out); err != nil {
			return err
		}
		return inspectSubscribers(ctx, tx, collection, &out)
	})
	return out, err
}

func inspectOutbox(ctx context.Context, tx pgx.Tx, collection string, out *DeliveryReport) error {
	err := tx.QueryRow(ctx, `
		SELECT count(*),min(seq),min(inserted_at) FROM outbox
		WHERE collection=$1 AND seq>$2 AND seq<=$3 AND sent_at IS NULL`,
		collection, out.Unconfirmed.From, out.Unconfirmed.Through).
		Scan(&out.Unconfirmed.Total, &out.Unconfirmed.First, &out.Unconfirmed.Oldest)
	if err != nil {
		return err
	}
	return tx.QueryRow(ctx, `
		SELECT count(*),min(o.seq),min(o.sent_at)
		FROM outbox o LEFT JOIN inbox i USING(collection,seq)
		WHERE o.collection=$1 AND o.seq>$2 AND o.seq<=$3 AND i.seq IS NULL`,
		collection, out.Unseen.From, out.Unseen.Through).
		Scan(&out.Unseen.Total, &out.Unseen.First, &out.Unseen.Oldest)
}

func inspectSubscribers(ctx context.Context, tx pgx.Tx, collection string, out *DeliveryReport) error {
	return tx.QueryRow(ctx, `
		SELECT count(*) FILTER(WHERE status='active' AND through<$2),
		       count(*) FILTER(WHERE status='paused'),min(through) FILTER(WHERE status='active')
		FROM subscriptions WHERE collection=$1`, collection, out.Received).
		Scan(&out.SubscribersBehind, &out.PausedSubscribers, &out.SubscriberMinThrough)
}
