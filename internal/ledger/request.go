package ledger

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func (d *DB) WriteResult(ctx context.Context, collection, key string) (WriteReceipt, error) {
	out := WriteReceipt{Key: key, Reused: true}
	err := d.View(ctx, func(tx pgx.Tx) error {
		var first, last int64
		err := tx.QueryRow(ctx, `
			SELECT first_seq,last_seq FROM write_requests WHERE collection=$1 AND id=$2`,
			collection, key).Scan(&first, &last)
		if errors.Is(err, pgx.ErrNoRows) {
			return Fail(Missing, "write key has no committed result")
		}
		if err != nil {
			return err
		}
		out.Revisions, err = loadWriteRange(ctx, tx, collection, key, first, last)
		return err
	})
	return out, err
}

func loadWriteRange(ctx context.Context, q Query, collection, key string, first, last int64) ([]Revision, error) {
	rows, err := ScanHistory(ctx, q, false, collection, ScanFilter{
		After: first - 1, Through: last, Limit: int(last-first) + 1,
	})
	if err != nil {
		return nil, err
	}
	if int64(len(rows)) != last-first+1 {
		return nil, Fail(Unavailable, "write receipt %s has an incomplete sequence range", key)
	}
	return rows, nil
}
