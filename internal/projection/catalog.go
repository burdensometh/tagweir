package projection

import (
	"context"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type CatalogFilter struct {
	After          string `json:"after,omitempty"`
	Prefix         string `json:"prefix,omitempty"`
	Through        *int64 `json:"through,omitempty"`
	IncludeDeleted bool   `json:"include_deleted"`
	Limit          int    `json:"limit"`
}

type Catalog struct {
	View
	Artifact string            `json:"artifact"`
	After    string            `json:"after"`
	More     bool              `json:"more"`
	Rows     []ledger.Revision `json:"rows"`
}

func (f CatalogFilter) validate() error {
	if f.Limit < 1 || f.Limit > ledger.MaxPage {
		return ledger.Fail(ledger.Invalid, "invalid label page size")
	}
	if f.After != "" {
		if err := ledger.ValidateID("after", f.After); err != nil {
			return err
		}
	}
	if f.Prefix != "" {
		return ledger.ValidateID("prefix", f.Prefix)
	}
	return nil
}

func (s *Store) Catalog(ctx context.Context, collection, artifact string, filter CatalogFilter, epoch *int64) (Catalog, error) {
	if err := filter.validate(); err != nil {
		return Catalog{}, err
	}
	out := Catalog{Artifact: artifact, After: filter.After, Rows: make([]ledger.Revision, 0, filter.Limit)}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		if _, err := ledger.FindArtifact(ctx, tx, collection, artifact); err != nil {
			return err
		}
		out.View = CurrentView(coll)
		if epoch != nil {
			out.View, err = ViewAt(ctx, tx, coll, *epoch)
			if err != nil {
				return err
			}
		}
		if filter.Through != nil {
			if *filter.Through < 0 || *filter.Through > coll.Tail {
				return ledger.Fail(ledger.Invalid, "invalid catalog cut")
			}
			out.Through = *filter.Through
		}
		return catalogRows(ctx, tx, collection, filter, &out)
	})
	return out, err
}

func catalogRows(ctx context.Context, tx pgx.Tx, collection string, f CatalogFilter, result *Catalog) error {
	// The outer filter discards deleted heads only after choosing a version.
	// Filtering during the rank step would resurrect an older live value. A
	// restore that lowered the current version must win at the cut, so rows at
	// or after the label's last restore are ranked before falling back to the
	// ordinary greatest-version order.
	query := `
		SELECT ` + ledger.RestoreColumns + ` FROM (
		    SELECT DISTINCT ON(label) ` + ledger.RestoreColumns + ` FROM (
		        SELECT ` + ledger.RestoreColumns + `,
		            max(seq) FILTER (WHERE category='restore') OVER (PARTITION BY label) AS last_restore
		        FROM ` + ledger.HistoryTable(result.IsShadow()) + `
		        WHERE collection=$1 AND artifact=$2 AND label>$3 AND starts_with(label,$4) AND seq<=$5
		    ) cut
		    WHERE last_restore IS NULL OR seq>=last_restore
		    ORDER BY label,version DESC,seq DESC
		) heads WHERE $6 OR NOT deleted ORDER BY label LIMIT $7
	`
	rows, err := tx.Query(ctx, query, collection, result.Artifact, f.After, f.Prefix, result.Through, f.IncludeDeleted, f.Limit+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if len(result.Rows) == f.Limit {
			result.More = true
			break
		}
		r, err := ledger.ScanRestoreRevision(rows)
		if err != nil {
			return err
		}
		result.Rows = append(result.Rows, r)
		result.After = r.Label
	}
	return rows.Err()
}

type Timeline struct {
	View
	Buckets []VersionBucket `json:"buckets"`
	Before  *int64          `json:"before,omitempty"`
}

type VersionBucket struct {
	Version int64 `json:"version"`
	First   int64 `json:"first"`
	Last    int64 `json:"last"`
	Changes int64 `json:"changes"`
}

func (s *Store) Timeline(ctx context.Context, collection string, point Point, before *int64, size int) (Timeline, error) {
	if err := point.validate(); err != nil {
		return Timeline{}, err
	}
	if (before != nil && *before < 1) || size < 1 || size > ledger.MaxPage {
		return Timeline{}, ledger.Fail(ledger.Invalid, "invalid timeline window")
	}
	out := Timeline{Buckets: make([]VersionBucket, 0, size)}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		if _, err := ledger.FindArtifact(ctx, tx, collection, point.Artifact); err != nil {
			return err
		}
		out.View = CurrentView(coll)
		if point.Through != nil {
			if *point.Through > coll.Tail {
				return ledger.Fail(ledger.Invalid, "timeline cut exceeds the ledger tail")
			}
			out.Through = *point.Through
		}
		return versionBuckets(ctx, tx, collection, point, before, size, &out)
	})
	return out, err
}

func versionBuckets(ctx context.Context, tx pgx.Tx, collection string, p Point, before *int64, size int, out *Timeline) error {
	rows, err := tx.Query(ctx, `
		SELECT version,min(seq),max(seq),count(*) FROM `+ledger.HistoryTable(out.IsShadow())+`
		WHERE collection=$1 AND artifact=$2 AND label=$3 AND seq<=$4 AND ($5::bigint IS NULL OR version<$5)
		GROUP BY version ORDER BY version DESC LIMIT $6`, collection, p.Artifact, p.Label, out.Through, before, size+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Buckets) == size {
			out.Before = &out.Buckets[size-1].Version
			break
		}
		var bucket VersionBucket
		if err := rows.Scan(&bucket.Version, &bucket.First, &bucket.Last, &bucket.Changes); err != nil {
			return err
		}
		out.Buckets = append(out.Buckets, bucket)
	}
	return rows.Err()
}
