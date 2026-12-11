package projection

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Window struct {
	After    int64  `json:"after"`
	Through  *int64 `json:"through,omitempty"`
	Limit    int    `json:"limit"`
	Artifact string `json:"artifact,omitempty"`
	Label    string `json:"label,omitempty"`
	Version  int64  `json:"version,omitempty"`
}

type History struct {
	View
	Rows []ledger.Revision `json:"rows"`
	Next int64             `json:"next"`
	More bool              `json:"more"`
}

func (s *Store) History(ctx context.Context, collection string, window Window, epoch *int64) (History, error) {
	var output History
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		output.View = CurrentView(coll)
		if epoch != nil {
			output.View, err = ViewAt(ctx, tx, coll, *epoch)
			if err != nil {
				return err
			}
		}
		if window.Through != nil {
			if *window.Through > coll.Tail {
				return ledger.Fail(ledger.Invalid, "through exceeds the ledger tail")
			}
			output.Through = *window.Through
		}
		return readHistory(ctx, tx, collection, window, &output)
	})
	return output, err
}

func readHistory(ctx context.Context, q ledger.Query, collection string, window Window, output *History) error {
	f := ledger.ScanFilter{
		After: window.After, Through: output.Through, Limit: window.Limit,
		Artifact: window.Artifact, Label: window.Label, Version: window.Version,
	}
	if err := f.Validate(); err != nil {
		return err
	}
	f.Limit++
	rows, err := ledger.ScanHistory(ctx, q, output.IsShadow(), collection, f)
	if err != nil {
		return err
	}
	output.More = len(rows) > window.Limit
	if output.More {
		rows = rows[:window.Limit]
	}
	output.Rows = rows
	output.Next = window.After
	if len(rows) > 0 {
		output.Next = rows[len(rows)-1].Seq
	}
	return nil
}

type Difference struct {
	Seq  int64  `json:"seq"`
	Kind string `json:"kind"`
}

type Comparison struct {
	From            int64        `json:"from"`
	Through         int64        `json:"through"`
	LegacyCount     int64        `json:"legacy_count"`
	ProjectionCount int64        `json:"projection_count"`
	DifferenceCount int64        `json:"difference_count"`
	Samples         []Difference `json:"samples"`
}

const compareRanges = `
	WITH left_rows AS (
	    SELECT * FROM revisions WHERE collection=$1 AND seq>$2 AND seq<=$3
	), right_rows AS (
	    SELECT * FROM shadow_revisions WHERE collection=$1 AND seq>$2 AND seq<=$3
	), differences AS (
	    SELECT COALESCE(l.seq,r.seq) AS seq,
	        CASE WHEN l.seq IS NULL THEN 'extra'
	             WHEN r.seq IS NULL THEN 'missing'
	             WHEN ROW(l.artifact,l.label,l.version,l.value,l.deleted,l.author,l.category,l.previous,l.basis,l.recorded_at)
	                  IS DISTINCT FROM ROW(r.artifact,r.label,r.version,r.value,r.deleted,r.author,r.category,r.previous,r.basis,r.recorded_at)
	             THEN 'content' END AS kind
	    FROM left_rows l FULL JOIN right_rows r ON l.seq=r.seq
	)
`

func (s *Store) Compare(ctx context.Context, collection string, after int64, through *int64, samples int) (Comparison, error) {
	out := Comparison{From: after, Samples: make([]Difference, 0)}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		out.Through = coll.Tail
		if through != nil {
			out.Through = *through
		}
		if after < 0 || out.Through < after || coll.Tail < out.Through || samples < 1 || samples > 100 {
			return ledger.Fail(ledger.Invalid, "invalid comparison bounds or sample size")
		}
		args := []any{collection, after, out.Through}
		err = tx.QueryRow(ctx, compareRanges+`
			SELECT (SELECT count(*) FROM left_rows), (SELECT count(*) FROM right_rows),
			       (SELECT count(*) FROM differences WHERE kind IS NOT NULL)`, args...).
			Scan(&out.LegacyCount, &out.ProjectionCount, &out.DifferenceCount)
		if err != nil {
			return err
		}
		if out.DifferenceCount == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, compareRanges+`
			SELECT seq,kind FROM differences WHERE kind IS NOT NULL ORDER BY seq LIMIT $4`, append(args, samples)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var diff Difference
			if err := rows.Scan(&diff.Seq, &diff.Kind); err != nil {
				return err
			}
			out.Samples = append(out.Samples, diff)
		}
		return rows.Err()
	})
	if err != nil {
		return Comparison{}, fmt.Errorf("compare revisions: %w", err)
	}
	return out, nil
}
