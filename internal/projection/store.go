package projection

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Store struct {
	db *ledger.DB
}

func New(db *ledger.DB) *Store {
	return &Store{db: db}
}

func Apply(ctx context.Context, tx pgx.Tx, r ledger.Revision) error {
	result, err := tx.Exec(ctx, `
		INSERT INTO shadow_revisions (`+ledger.HistoryColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (collection,seq) DO NOTHING`, r.Values()...)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		stored, err := ledger.ScanRestoreRevision(tx.QueryRow(ctx, "SELECT "+ledger.RestoreColumns+
			" FROM shadow_revisions WHERE collection=$1 AND seq=$2", r.Collection, r.Seq))
		if err != nil {
			return err
		}
		if !SameRevision(r, stored) {
			return ledger.Fail(ledger.Conflict, "projection differs at revision %d", r.Seq)
		}
	}
	return ledger.AdvanceHeads(ctx, tx, true, r)
}

func SameRevision(left, right ledger.Revision) bool {
	return left.Collection == right.Collection &&
		left.Seq == right.Seq &&
		left.Artifact == right.Artifact &&
		left.Label == right.Label &&
		left.Version == right.Version &&
		left.Value == right.Value &&
		left.Deleted == right.Deleted &&
		left.Author == right.Author &&
		left.Category == right.Category &&
		left.Previous == right.Previous &&
		pointerBasisEqual(left.Basis, right.Basis) &&
		left.RecordedAt.Equal(right.RecordedAt)
}

func pointerBasisEqual(left, right *int64) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

// ApplyRestore mirrors a restore revision into the projection and moves the
// shadow current head unconditionally, matching the legacy restore semantics.
// The revision's recorded_at is already populated from the legacy insert in
// the same transaction, so the projection keeps the identical timestamp.
func ApplyRestore(ctx context.Context, tx pgx.Tx, r ledger.Revision) error {
	result, err := tx.Exec(ctx, `
		INSERT INTO shadow_revisions (`+ledger.RestoreColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (collection,seq) DO NOTHING`, r.RestoreValues()...)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		stored, err := ledger.ScanRestoreRevision(tx.QueryRow(ctx, "SELECT "+ledger.RestoreColumns+
			" FROM shadow_revisions WHERE collection=$1 AND seq=$2", r.Collection, r.Seq))
		if err != nil {
			return err
		}
		if !SameRevision(r, stored) {
			return ledger.Fail(ledger.Conflict, "projection differs at revision %d", r.Seq)
		}
	}
	return ledger.AdvanceRestoreHeads(ctx, tx, true, r)
}

type View struct {
	Source  string `json:"source"`
	Epoch   int64  `json:"epoch"`
	Through int64  `json:"through"`
}

func CurrentView(c ledger.Collection) View {
	return View{Source: c.Source, Epoch: c.Epoch, Through: c.Tail}
}

func (v View) IsShadow() bool {
	return v.Source == "projection"
}

type Result struct {
	View
	Revision ledger.Revision `json:"revision"`
}

type Point struct {
	Artifact string
	Label    string
	Version  int64
	Through  *int64
}

func (p Point) validate() error {
	if err := ledger.ValidateID("artifact", p.Artifact); err != nil {
		return err
	}
	if err := ledger.ValidateID("label", p.Label); err != nil {
		return err
	}
	if p.Version < 0 || (p.Through != nil && *p.Through < 0) {
		return ledger.Fail(ledger.Invalid, "invalid historical boundary")
	}
	return nil
}

func (s *Store) Get(ctx context.Context, collection string, point Point) (Result, error) {
	if err := point.validate(); err != nil {
		return Result{}, err
	}
	var result Result
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		result.View = CurrentView(coll)
		if point.Through != nil {
			if *point.Through > coll.Tail {
				return ledger.Fail(ledger.Invalid, "through exceeds the ledger tail")
			}
			result.Through = *point.Through
		}
		result.Revision, err = lookup(ctx, tx, collection, result.View, point)
		return err
	})
	return result, err
}

func lookup(ctx context.Context, q ledger.Query, collection string, view View, p Point) (ledger.Revision, error) {
	table := ledger.HistoryTable(view.IsShadow())
	args := []any{collection, p.Artifact, p.Label}
	var sql string
	if p.Through == nil {
		heads, versions := "heads", "version_heads"
		if view.IsShadow() {
			heads, versions = "shadow_heads", "shadow_version_heads"
		}
		from := "(SELECT seq FROM " + heads + " WHERE collection=$1 AND artifact=$2 AND label=$3)"
		if p.Version > 0 {
			from = "(SELECT seq FROM " + versions + " WHERE collection=$1 AND artifact=$2 AND label=$3 AND version=$4)"
			args = append(args, p.Version)
		}
		sql = "SELECT " + ledger.RestoreColumns + " FROM " + table + " WHERE collection=$1 AND seq=" + from
	} else {
		args = append(args, view.Through)
		// At a historical cut a version-lowering restore is the effective head
		// even though higher versions exist with smaller sequences. Rows at or
		// after the last restore win; otherwise greatest version applies.
		sql = `
			SELECT ` + ledger.RestoreColumns + ` FROM (
			    SELECT ` + ledger.RestoreColumns + `,
			        max(seq) FILTER (WHERE category='restore') OVER (PARTITION BY label) AS last_restore
			    FROM ` + table + `
			    WHERE collection=$1 AND artifact=$2 AND label=$3 AND seq<=$4
			) cut
			WHERE last_restore IS NULL OR seq>=last_restore
			ORDER BY version DESC,seq DESC LIMIT 1`
		if p.Version > 0 {
			// An exact version read always returns its own latest revision.
			sql = "SELECT " + ledger.RestoreColumns + " FROM " + table +
				" WHERE collection=$1 AND artifact=$2 AND label=$3 AND seq<=$4 AND version=$5" +
				" ORDER BY version DESC,seq DESC LIMIT 1"
			args = append(args, p.Version)
		}
	}
	r, err := ledger.ScanRestoreRevision(q.QueryRow(ctx, sql, args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ledger.Fail(ledger.Missing, "no revision matches this label and version")
	}
	return r, err
}

type BatchItem struct {
	Artifact string `json:"artifact"`
	Label    string `json:"label"`
	Version  int64  `json:"version"`
}
type BatchValue struct {
	BatchItem
	Revision *ledger.Revision `json:"revision"`
}
type BatchResult struct {
	View
	Items []BatchValue `json:"items"`
}

func (s *Store) GetMany(ctx context.Context, collection string, items []BatchItem, bound *int64) (BatchResult, error) {
	if len(items) < 1 || len(items) > ledger.MaxBatch {
		return BatchResult{}, ledger.Fail(ledger.Invalid, "lookup requires 1 to %d items", ledger.MaxBatch)
	}
	for _, item := range items {
		point := Point{Artifact: item.Artifact, Label: item.Label, Version: item.Version, Through: bound}
		if err := point.validate(); err != nil {
			return BatchResult{}, err
		}
	}
	result := BatchResult{Items: make([]BatchValue, 0, len(items))}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		result.View = CurrentView(coll)
		if bound != nil {
			if *bound > coll.Tail {
				return ledger.Fail(ledger.Invalid, "through exceeds the ledger tail")
			}
			result.Through = *bound
		}
		seen := make(map[BatchItem]*ledger.Revision)
		for _, item := range items {
			value, found := seen[item]
			if !found {
				r, err := lookup(ctx, tx, collection, result.View, Point{
					Artifact: item.Artifact, Label: item.Label, Version: item.Version, Through: bound,
				})
				if err == nil {
					value = &r
				} else if !ledger.IsCode(err, ledger.Missing) {
					return err
				}
				seen[item] = value
			}
			result.Items = append(result.Items, BatchValue{BatchItem: item, Revision: value})
		}
		return nil
	})
	return result, err
}

func ViewAt(ctx context.Context, q ledger.Query, collection ledger.Collection, epoch int64) (View, error) {
	if epoch == collection.Epoch {
		return CurrentView(collection), nil
	}
	var v View
	err := q.QueryRow(ctx, "SELECT epoch,source FROM route_history WHERE collection=$1 AND epoch=$2",
		collection.ID, epoch).Scan(&v.Epoch, &v.Source)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, fmt.Errorf("unknown route epoch %d", epoch)
	}
	v.Through = collection.Tail
	return v, err
}
