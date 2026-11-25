package backfill

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Job struct {
	Collection string     `json:"collection"`
	Through    int64      `json:"through"`
	Cursor     int64      `json:"cursor"`
	State      string     `json:"state"`
	PageSize   int        `json:"page_size"`
	Attempts   int        `json:"attempts"`
	Failures   int        `json:"failures"`
	Pages      int64      `json:"pages"`
	Seen       int64      `json:"seen"`
	LastError  string     `json:"last_error,omitempty"`
	UpdatedAt  time.Time  `json:"updated_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

func (j Job) Remaining() int64 {
	return j.Through - j.Cursor
}

func (j Job) Complete() bool {
	return j.State == "complete" && j.Cursor == j.Through && j.Seen == j.Through
}

type Witness struct {
	Collection  string    `json:"collection"`
	Page        int64     `json:"page"`
	First       int64     `json:"first"`
	Last        int64     `json:"last"`
	Copied      int       `json:"copied"`
	Fingerprint string    `json:"fingerprint"`
	RecordedAt  time.Time `json:"recorded_at"`
}

type Store struct {
	db          *ledger.DB
	maxFailures int
}

func New(db *ledger.DB, maxFailures int) *Store {
	return &Store{db: db, maxFailures: maxFailures}
}

const jobColumns = "collection,through,cursor,state,page_size,attempts,failures,pages,seen,last_error,updated_at,finished_at"

func scanJob(q ledger.Scanner) (Job, error) {
	var j Job
	err := q.Scan(&j.Collection, &j.Through, &j.Cursor, &j.State, &j.PageSize, &j.Attempts,
		&j.Failures, &j.Pages, &j.Seen, &j.LastError, &j.UpdatedAt, &j.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return j, ledger.Fail(ledger.Missing, "backfill has not been started")
	}
	return j, err
}

func Find(ctx context.Context, q ledger.Query, collection string) (Job, error) {
	return scanJob(q.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE collection=$1", collection))
}

func (s *Store) Get(ctx context.Context, collection string) (Job, error) {
	return Find(ctx, s.db.Query(), collection)
}

func (s *Store) Start(ctx context.Context, collection string, size int, pause bool) (Job, error) {
	if size < 1 || size > ledger.MaxPage {
		return Job{}, ledger.Fail(ledger.Invalid, "page_size must be between 1 and %d", ledger.MaxPage)
	}
	result := Job{}
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		if coll.MirrorAfter != nil {
			job, err := Find(ctx, tx, collection)
			if err != nil {
				return err
			}
			if job.PageSize != size {
				return ledger.Fail(ledger.Conflict, "collection already has a differently sized frozen backfill")
			}
			result = job
			return nil
		}

		state := "running"
		if pause {
			state = "paused"
		}
		if coll.Tail == 0 {
			state = "complete"
		}
		created, err := scanJob(tx.QueryRow(ctx, `
			INSERT INTO jobs(collection,through,state,page_size,finished_at)
			VALUES ($1,$2,$3,$4,CASE WHEN $3='complete' THEN clock_timestamp() END)
			RETURNING `+jobColumns, collection, coll.Tail, state, size))
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE collections SET mirror_after=tail WHERE id=$1", collection); err != nil {
			return err
		}
		result = created
		return nil
	})
	return result, err
}

func (s *Store) SetPaused(ctx context.Context, collection string, paused bool) (Job, error) {
	var result Job
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.LockCollection(ctx, tx, collection); err != nil {
			return err
		}
		job, err := Find(ctx, tx, collection)
		if err != nil {
			return err
		}
		if job.Complete() || (paused && job.State == "paused") || (!paused && job.State == "running") {
			result = job
			return nil
		}
		if paused && job.State == "failed" {
			return ledger.Fail(ledger.Conflict, "failed backfill must be resumed before pausing")
		}
		state := "running"
		if paused {
			state = "paused"
		}
		result, err = scanJob(tx.QueryRow(ctx, `
			UPDATE jobs SET state=$2, failures=0, last_error='', updated_at=clock_timestamp()
			WHERE collection=$1 RETURNING `+jobColumns, collection, state))
		return err
	})
	return result, err
}

func (s *Store) Witnesses(ctx context.Context, collection string, after int64, limit int) ([]Witness, error) {
	if after < 0 || limit < 1 || limit > ledger.MaxPage {
		return nil, ledger.Fail(ledger.Invalid, "invalid witness bounds")
	}
	out := make([]Witness, 0)
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		if _, err := Find(ctx, tx, collection); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT collection,page,first_seq,last_seq,copied,fingerprint,recorded_at
			FROM witnesses WHERE collection=$1 AND page>$2 ORDER BY page LIMIT $3`,
			collection, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var witness Witness
			if err := rows.Scan(&witness.Collection, &witness.Page, &witness.First, &witness.Last,
				&witness.Copied, &witness.Fingerprint, &witness.RecordedAt); err != nil {
				return err
			}
			out = append(out, witness)
		}
		return rows.Err()
	})
	return out, err
}
