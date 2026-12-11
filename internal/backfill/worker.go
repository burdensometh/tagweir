package backfill

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
	"tagweir/internal/projection"
)

type Page struct {
	Job     Job      `json:"job"`
	Witness *Witness `json:"witness,omitempty"`
}

func (s *Store) Step(ctx context.Context, collection string, manual bool) (Page, error) {
	var result Page
	var attempted *Job
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.LockCollection(ctx, tx, collection); err != nil {
			return err
		}
		job, err := Find(ctx, tx, collection)
		if err != nil {
			return err
		}
		result.Job = job
		if job.Complete() || (!manual && job.State != "running") {
			return nil
		}
		if manual && job.State != "paused" {
			return ledger.Fail(ledger.Conflict, "manual stepping requires a paused backfill")
		}
		attempted = &job
		return copyPage(ctx, tx, &result)
	})
	if err == nil {
		return result, nil
	}
	if attempted == nil || ctx.Err() != nil {
		return Page{}, err
	}
	if noteErr := s.noteFailure(ctx, *attempted, err); noteErr != nil {
		return Page{}, errors.Join(err, noteErr)
	}
	return Page{}, err
}

func copyPage(ctx context.Context, tx pgx.Tx, result *Page) error {
	job := result.Job
	records, err := ledger.ScanHistory(ctx, tx, false, job.Collection, ledger.ScanFilter{
		After: job.Cursor, Through: job.Through, Limit: job.PageSize,
	})
	if err != nil {
		return err
	}
	want := min(job.Remaining(), int64(job.PageSize))
	if len(records) == 0 || int64(len(records)) != want {
		return fmt.Errorf("coverage incomplete at %d: expected %d revisions, read %d", job.Cursor, want, len(records))
	}

	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	for i, record := range records {
		if record.Seq != job.Cursor+int64(i)+1 {
			return fmt.Errorf("coverage missing at %d before %d", job.Cursor+int64(i)+1, record.Seq)
		}
		apply := projection.Apply
		if record.Category == ledger.CategoryRestore {
			apply = projection.ApplyRestore
		}
		if err := apply(ctx, tx, record); err != nil {
			return err
		}
		record.RecordedAt = record.RecordedAt.UTC()
		if err := encoder.Encode(record); err != nil {
			return err
		}
	}

	witness := Witness{
		Collection:  job.Collection,
		Page:        job.Pages + 1,
		First:       records[0].Seq,
		Last:        records[len(records)-1].Seq,
		Copied:      len(records),
		Fingerprint: hex.EncodeToString(hash.Sum(nil)),
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO witnesses(collection,page,first_seq,last_seq,copied,fingerprint) VALUES ($1,$2,$3,$4,$5,$6)
		RETURNING recorded_at`,
		witness.Collection, witness.Page, witness.First, witness.Last, witness.Copied, witness.Fingerprint).
		Scan(&witness.RecordedAt)
	if err != nil {
		return err
	}
	updated, err := scanJob(tx.QueryRow(ctx, `
		UPDATE jobs SET cursor=$2, pages=pages+1, seen=seen+$3, failures=0, last_error='',
		    attempts=attempts+1, updated_at=clock_timestamp(),
		    state=CASE WHEN $2=through THEN 'complete' ELSE state END,
		    finished_at=CASE WHEN $2=through THEN clock_timestamp() ELSE NULL END
		WHERE collection=$1 RETURNING `+jobColumns, job.Collection, witness.Last, witness.Copied))
	if err != nil {
		return err
	}
	result.Job = updated
	result.Witness = &witness
	return nil
}

func (s *Store) noteFailure(ctx context.Context, job Job, cause error) error {
	message := "page transaction failed"
	var fault *ledger.Fault
	if errors.As(cause, &fault) {
		message = fault.Text
	}
	// The failed transaction has been rolled back. Ignore observations of a page
	// that another worker has already completed in the meantime.
	_, err := s.db.Query().Exec(ctx, `
		UPDATE jobs SET attempts=attempts+1, failures=failures+1, last_error=$5,
		    state=CASE WHEN failures+1 >= $4 THEN 'failed' ELSE state END,
		    updated_at=clock_timestamp()
		WHERE collection=$1 AND cursor=$2 AND state=$3`,
		job.Collection, job.Cursor, job.State, s.maxFailures, message)
	return err
}

func (s *Store) nextCollection(ctx context.Context) (string, error) {
	var id string
	err := s.db.Query().QueryRow(ctx, `
		SELECT collection FROM jobs WHERE state='running' ORDER BY updated_at, collection LIMIT 1`).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

func (s *Store) Run(ctx context.Context, logger *slog.Logger, tick time.Duration) {
	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			stepCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			id, err := s.nextCollection(stepCtx)
			if id != "" && err == nil {
				var page Page
				page, err = s.Step(stepCtx, id, false)
				if err == nil && page.Witness != nil {
					logger.Info("backfill witness committed", "collection", id,
						"first", page.Witness.First, "last", page.Witness.Last,
						"state", page.Job.State)
				}
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("backfill step failed", "collection", id, "error", err)
			}
		}
	}
}
