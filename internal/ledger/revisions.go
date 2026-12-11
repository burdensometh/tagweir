package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/jackc/pgx/v5"
)

type OnRevision func(context.Context, pgx.Tx, Collection, Revision) error

func (d *DB) Write(ctx context.Context, collection string, write Write, companion OnRevision) (WriteReceipt, error) {
	if err := write.Validate(); err != nil {
		return WriteReceipt{}, err
	}
	fingerprint, err := write.Fingerprint()
	if err != nil {
		return WriteReceipt{}, err
	}
	receipt := WriteReceipt{Key: write.Key}
	err = d.WriteTx(ctx, func(tx pgx.Tx) error {
		scope, err := LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		found, err := previousWrite(ctx, tx, scope.ID, write.Key, fingerprint, &receipt)
		if err != nil || found {
			return err
		}
		if scope.Tail > math.MaxInt64-int64(len(write.Changes)) {
			return Fail(Conflict, "collection sequence space exhausted")
		}
		known := make(map[string]bool, len(write.Changes))
		for _, change := range write.Changes {
			if !known[change.Artifact] {
				if _, err := FindArtifact(ctx, tx, collection, change.Artifact); err != nil {
					return err
				}
				known[change.Artifact] = true
			}
		}

		for i, change := range write.Changes {
			seq := scope.Tail + int64(i) + 1
			revision, err := appendRevision(ctx, tx, scope.ID, write.Author, change, seq)
			if err != nil {
				return err
			}
			if err := companion(ctx, tx, scope, revision); err != nil {
				return err
			}
			receipt.Revisions = append(receipt.Revisions, revision)
		}

		last := receipt.Revisions[len(receipt.Revisions)-1].Seq
		if _, err := tx.Exec(ctx, `
			INSERT INTO write_requests (collection,id,fingerprint,first_seq,last_seq) VALUES ($1,$2,$3,$4,$5)`,
			scope.ID, write.Key, fingerprint, receipt.Revisions[0].Seq, last); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE collections SET tail=$2 WHERE id=$1", scope.ID, last)
		return err
	})
	if err != nil {
		return WriteReceipt{}, err
	}
	return receipt, nil
}

func previousWrite(ctx context.Context, q Query, collection, key, fingerprint string, receipt *WriteReceipt) (bool, error) {
	var stored string
	var first, last int64
	err := q.QueryRow(ctx, `
		SELECT fingerprint,first_seq,last_seq FROM write_requests WHERE collection=$1 AND id=$2`,
		collection, key).Scan(&stored, &first, &last)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if fingerprint != stored {
		return true, Fail(Conflict, "write key has already been used for a different batch")
	}
	revisions, err := loadWriteRange(ctx, q, collection, key, first, last)
	if err != nil {
		return true, err
	}
	receipt.Reused = true
	receipt.Revisions = revisions
	return true, nil
}

func appendRevision(ctx context.Context, tx pgx.Tx, collection, author string, c Change, seq int64) (Revision, error) {
	r := Revision{
		Collection: collection,
		Seq:        seq,
		Artifact:   c.Artifact,
		Label:      c.Label,
		Version:    c.Version,
		Value:      c.Value,
		Deleted:    c.Delete,
		Author:     author,
		Category:   "current",
	}
	var highestVersion int64
	err := tx.QueryRow(ctx, `
		SELECT COALESCE((SELECT seq FROM version_heads WHERE collection=$1 AND artifact=$2 AND label=$3 AND version=$4),0),
		       COALESCE((SELECT version FROM heads WHERE collection=$1 AND artifact=$2 AND label=$3),0)`,
		collection, c.Artifact, c.Label, c.Version).Scan(&r.Previous, &highestVersion)
	if err != nil {
		return r, err
	}
	if c.Expect != nil && *c.Expect != r.Previous {
		return r, Fail(Stale, "%s/%s version %d expected revision %d but has %d",
			c.Artifact, c.Label, c.Version, *c.Expect, r.Previous)
	}
	if c.Version < highestVersion {
		r.Category = "historical"
	}
	insert := `INSERT INTO revisions (collection,seq,artifact,label,version,value,deleted,author,category,previous)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING recorded_at`
	if err := tx.QueryRow(ctx, insert, r.Values()[:10]...).Scan(&r.RecordedAt); err != nil {
		return r, err
	}
	if err := AdvanceHeads(ctx, tx, false, r); err != nil {
		return r, err
	}
	return r, nil
}

func AdvanceHeads(ctx context.Context, tx pgx.Tx, shadow bool, r Revision) error {
	keys, exact := "heads", "version_heads"
	if shadow {
		keys, exact = "shadow_heads", "shadow_version_heads"
	}
	args := []any{r.Collection, r.Artifact, r.Label, r.Version, r.Seq}
	_, err := tx.Exec(ctx, `
		INSERT INTO `+exact+` (collection,artifact,label,version,seq) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (collection,artifact,label,version) DO UPDATE SET seq=EXCLUDED.seq
		WHERE EXCLUDED.seq>`+exact+`.seq`, args...)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO `+keys+` (collection,artifact,label,version,seq) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (collection,artifact,label) DO UPDATE SET version=EXCLUDED.version,seq=EXCLUDED.seq
		WHERE (EXCLUDED.version,EXCLUDED.seq)>(`+keys+`.version,`+keys+`.seq)`, args...)
	return err
}

func HistoryTable(shadow bool) string {
	if shadow {
		return "shadow_revisions"
	}
	return "revisions"
}

func ScanHistory(ctx context.Context, q Query, shadow bool, collection string, f ScanFilter) ([]Revision, error) {
	params := []any{collection, f.After, f.Through, f.Limit}
	var statement strings.Builder
	statement.WriteString("SELECT " + RestoreColumns + " FROM " + HistoryTable(shadow) +
		" WHERE collection=$1 AND seq>$2 AND seq<=$3")
	if f.Artifact != "" {
		params = append(params, f.Artifact)
		fmt.Fprintf(&statement, " AND artifact=$%d", len(params))
	}
	if f.Label != "" {
		params = append(params, f.Label)
		fmt.Fprintf(&statement, " AND label=$%d", len(params))
	}
	if f.Version != 0 {
		params = append(params, f.Version)
		fmt.Fprintf(&statement, " AND version=$%d", len(params))
	}
	statement.WriteString(" ORDER BY seq LIMIT $4")
	rows, err := q.Query(ctx, statement.String(), params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Revision, 0, f.Limit)
	for rows.Next() {
		row, err := ScanRestoreRevision(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
