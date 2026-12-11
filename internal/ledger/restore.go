package ledger

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
)

// Restore applies an operator command that re-establishes a label's current
// value from a chosen historical revision. It appends a new first-class
// revision rather than mutating history: the basis revision and every prior
// receipt remain inspectable.
//
// The command is idempotent on its key, mirrors write semantics, and refuses
// to overwrite a head that advanced after the command was prepared. Restore
// revisions are never staged into the outbox, so neither a retry nor a replay
// can publish them again.
func (d *DB) Restore(ctx context.Context, collection string, command Restore, companion OnRevision) (RestoreReceipt, error) {
	if err := command.Validate(); err != nil {
		return RestoreReceipt{}, err
	}
	fingerprint, err := command.Fingerprint()
	if err != nil {
		return RestoreReceipt{}, err
	}
	receipt := RestoreReceipt{Key: command.Key}
	err = d.WriteTx(ctx, func(tx pgx.Tx) error {
		scope, err := LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		if found, err := previousRestore(ctx, tx, scope.ID, command, fingerprint, &receipt); err != nil || found {
			return err
		}
		if scope.Tail >= math.MaxInt64 {
			return Fail(Conflict, "collection sequence space exhausted")
		}
		if _, err := FindArtifact(ctx, tx, scope.ID, command.Artifact); err != nil {
			return err
		}

		basis, err := loadBasis(ctx, tx, scope.ID, command)
		if err != nil {
			return err
		}
		receipt.Basis = basis

		var headSeq, versionHead int64
		err = tx.QueryRow(ctx, `
			SELECT COALESCE((SELECT seq FROM heads
			 WHERE collection=$1 AND artifact=$2 AND label=$3),0),
			       COALESCE((SELECT seq FROM version_heads
			 WHERE collection=$1 AND artifact=$2 AND label=$3 AND version=$4),0)`,
			scope.ID, command.Artifact, command.Label, basis.Version).Scan(&headSeq, &versionHead)
		if err != nil {
			return err
		}
		// Optimistic guard: the label head captured when the command was
		// prepared must still be the current head, otherwise a concurrent
		// writer's newer revision would be silently overwritten.
		if headSeq != command.ExpectedHead {
			return Fail(Conflict, "%s/%s head moved to revision %d after restore was prepared at %d",
				command.Artifact, command.Label, headSeq, command.ExpectedHead)
		}

		seq := scope.Tail + 1
		revision := Revision{
			Collection: scope.ID,
			Seq:        seq,
			Artifact:   command.Artifact,
			Label:      command.Label,
			Version:    basis.Version,
			Value:      basis.Value,
			Deleted:    basis.Deleted,
			Author:     command.Author,
			Category:   CategoryRestore,
			Previous:   versionHead,
			Basis:      &basis.Seq,
		}
		recordedAt, err := insertRestoreRevision(ctx, tx, revision)
		if err != nil {
			return err
		}
		revision.RecordedAt = recordedAt
		if err := AdvanceRestoreHeads(ctx, tx, false, revision); err != nil {
			return err
		}
		if err := companion(ctx, tx, scope, revision); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO restore_requests
			    (collection,id,fingerprint,artifact,label,expected_head,first_seq,last_seq)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$7)`,
			scope.ID, command.Key, fingerprint, command.Artifact, command.Label,
			command.ExpectedHead, seq); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE collections SET tail=$2 WHERE id=$1", scope.ID, seq); err != nil {
			return err
		}
		receipt.Revision = revision
		return nil
	})
	if err != nil {
		return RestoreReceipt{}, err
	}
	return receipt, nil
}

// AdvanceRestoreHeads moves the current label head unconditionally: a restore
// deliberately re-establishes an older value, unlike an ordinary amendment
// which can never lower the head. The exact-version head stays monotonic.
func AdvanceRestoreHeads(ctx context.Context, tx pgx.Tx, shadow bool, r Revision) error {
	keys, exact := "heads", "version_heads"
	if shadow {
		keys, exact = "shadow_heads", "shadow_version_heads"
	}
	args := []any{r.Collection, r.Artifact, r.Label, r.Version, r.Seq}
	if _, err := tx.Exec(ctx, `
		INSERT INTO `+exact+` (collection,artifact,label,version,seq) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (collection,artifact,label,version) DO UPDATE SET seq=EXCLUDED.seq
		WHERE EXCLUDED.seq>`+exact+`.seq`, args...); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO `+keys+` (collection,artifact,label,version,seq) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (collection,artifact,label)
		DO UPDATE SET version=EXCLUDED.version,seq=EXCLUDED.seq`, args...)
	return err
}

func loadBasis(ctx context.Context, tx pgx.Tx, collection string, command Restore) (Revision, error) {
	basis, err := loadBasisBySeq(ctx, tx, collection, command.BasisSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return basis, Fail(Missing, "basis revision %d does not exist", command.BasisSeq)
	}
	if err != nil {
		return basis, err
	}
	if basis.Artifact != command.Artifact || basis.Label != command.Label {
		return basis, Fail(Invalid,
			"basis revision %d belongs to %s/%s, not the requested %s/%s",
			command.BasisSeq, basis.Artifact, basis.Label, command.Artifact, command.Label)
	}
	return basis, nil
}

func insertRestoreRevision(ctx context.Context, tx pgx.Tx, r Revision) (time.Time, error) {
	var recordedAt time.Time
	err := tx.QueryRow(ctx, `
		INSERT INTO revisions (`+restoreInsert+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		RETURNING recorded_at`, r.RestoreInsertValues()...).Scan(&recordedAt)
	return recordedAt, err
}

func previousRestore(ctx context.Context, q Query, collection string, command Restore, fingerprint string, receipt *RestoreReceipt) (bool, error) {
	var stored string
	var first int64
	err := q.QueryRow(ctx, `
		SELECT fingerprint,first_seq FROM restore_requests
		WHERE collection=$1 AND id=$2`, collection, command.Key).Scan(&stored, &first)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if fingerprint != stored {
		return true, Fail(Conflict, "restore key has already been used for a different command")
	}
	revision, err := loadRestoreRevision(ctx, q, collection, first)
	if err != nil {
		return true, err
	}
	if revision.Basis == nil {
		return true, Fail(Unavailable, "restore %s has no recorded basis", command.Key)
	}
	basis, err := loadBasisBySeq(ctx, q, collection, *revision.Basis)
	if err != nil {
		return true, err
	}
	receipt.Reused = true
	receipt.Revision = revision
	receipt.Basis = basis
	return true, nil
}

func loadRestoreRevision(ctx context.Context, q Query, collection string, seq int64) (Revision, error) {
	return ScanRestoreRevision(q.QueryRow(ctx, "SELECT "+RestoreColumns+
		" FROM revisions WHERE collection=$1 AND seq=$2", collection, seq))
}

func loadBasisBySeq(ctx context.Context, q Query, collection string, seq int64) (Revision, error) {
	return ScanRestoreRevision(q.QueryRow(ctx, "SELECT "+RestoreColumns+
		" FROM revisions WHERE collection=$1 AND seq=$2", collection, seq))
}

// RestoreResult resolves a previously committed restore by its key, the
// restore equivalent of a write receipt.
func (d *DB) RestoreResult(ctx context.Context, collection, key string) (RestoreReceipt, error) {
	out := RestoreReceipt{Key: key, Reused: true}
	err := d.View(ctx, func(tx pgx.Tx) error {
		var first int64
		err := tx.QueryRow(ctx, `
			SELECT first_seq FROM restore_requests WHERE collection=$1 AND id=$2`,
			collection, key).Scan(&first)
		if errors.Is(err, pgx.ErrNoRows) {
			return Fail(Missing, "restore key has no committed result")
		}
		if err != nil {
			return err
		}
		revision, err := loadRestoreRevision(ctx, tx, collection, first)
		if err != nil {
			return err
		}
		if revision.Basis == nil {
			return Fail(Unavailable, "restore receipt %s is missing its basis", key)
		}
		basis, err := loadBasisBySeq(ctx, tx, collection, *revision.Basis)
		if err != nil {
			return err
		}
		out.Revision = revision
		out.Basis = basis
		return nil
	})
	return out, err
}
