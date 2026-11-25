package backfill

import (
	"context"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Coverage struct {
	Job                  Job    `json:"job"`
	Tail                 int64  `json:"tail"`
	FirstMissingWitness  *int64 `json:"first_missing_witness"`
	FirstMissingRevision *int64 `json:"first_missing_revision"`
	WitnessPages         int64  `json:"witness_pages"`
	WitnessedRevisions   int64  `json:"witnessed_revisions"`
	MirroredRevisions    int64  `json:"mirrored_revisions"`
	UnmirroredLive       int64  `json:"unmirrored_live"`
}

func (s *Store) Coverage(ctx context.Context, collection string) (Coverage, error) {
	var out Coverage
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		var err error
		out.Job, err = Find(ctx, tx, collection)
		if err != nil {
			return err
		}
		c, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		out.Tail = c.Tail
		return inspectCoverage(ctx, tx, &out)
	})
	return out, err
}

func inspectCoverage(ctx context.Context, tx pgx.Tx, out *Coverage) error {
	const statement = `
		WITH ranges AS (
		    SELECT page,first_seq,last_seq,copied,
		        lag(last_seq,1,0) OVER(ORDER BY first_seq) previous_end
		    FROM witnesses WHERE collection=$1
		), range_totals AS (
		    SELECT count(*) pages, COALESCE(sum(copied),0)::bigint copied,
		        min(previous_end+1) FILTER (WHERE previous_end+1<>first_seq) AS hole,
		        COALESCE(max(last_seq),0) AS last_witness
		    FROM ranges
		), projection_totals AS (
		    SELECT
		        min(r.seq) FILTER (WHERE p.seq IS NULL AND r.seq<=$2) AS missing,
		        count(*) FILTER (WHERE p.seq IS NOT NULL AND r.seq>$3) AS live,
		        count(*) FILTER (WHERE p.seq IS NULL AND r.seq>$3) AS live_missing
		    FROM revisions r LEFT JOIN shadow_revisions p USING(collection,seq)
		    WHERE r.collection=$1 AND (r.seq<=$2 OR r.seq>$3)
		)
		SELECT pages,copied,
		   CASE WHEN last_witness<$2 THEN LEAST(hole,last_witness+1) ELSE hole END,
		   missing,live,live_missing
		FROM range_totals CROSS JOIN projection_totals`
	return tx.QueryRow(ctx, statement, out.Job.Collection, out.Job.Cursor, out.Job.Through).
		Scan(&out.WitnessPages, &out.WitnessedRevisions, &out.FirstMissingWitness,
			&out.FirstMissingRevision, &out.MirroredRevisions, &out.UnmirroredLive)
}
