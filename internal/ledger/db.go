package ledger

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

type DB struct {
	pool *pgxpool.Pool
}

type Query interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func Open(ctx context.Context, url string, maxConnections int32) (*DB, error) {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	config.MaxConns = maxConnections
	config.MaxConnIdleTime = 3 * time.Minute
	config.HealthCheckPeriod = 30 * time.Second
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	db := &DB{pool: pool}
	if err := db.Ping(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (d *DB) Close() {
	d.pool.Close()
}

func (d *DB) Ping(ctx context.Context) error {
	return d.pool.Ping(ctx)
}

func (d *DB) Query() Query {
	return d.pool
}

func (d *DB) WriteTx(ctx context.Context, f func(pgx.Tx) error) error {
	return d.inTx(ctx, pgx.TxOptions{}, f)
}

func (d *DB) View(ctx context.Context, f func(pgx.Tx) error) error {
	return d.inTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, f)
}

func (d *DB) inTx(ctx context.Context, options pgx.TxOptions, f func(pgx.Tx) error) error {
	tx, err := d.pool.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (d *DB) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations, "migrations")
	if err != nil {
		return err
	}
	return d.WriteTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(710326451031)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS schema_versions (name text PRIMARY KEY, installed_at timestamptz NOT NULL DEFAULT clock_timestamp())"); err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
				continue
			}
			if err := applyMigration(ctx, tx, entry.Name()); err != nil {
				return err
			}
		}
		return nil
	})
}

func applyMigration(ctx context.Context, tx pgx.Tx, name string) error {
	var exists bool
	err := tx.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM schema_versions WHERE name=$1)", name).Scan(&exists)
	if err != nil || exists {
		return err
	}
	script, err := migrations.ReadFile("migrations/" + name)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, string(script), pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("migration %s: %w", name, err)
	}
	_, err = tx.Exec(ctx, "INSERT INTO schema_versions (name) VALUES ($1)", name)
	return err
}

const collectionColumns = "id, title, created_at, tail, source, epoch, mirror_after"

func scanCollection(row Scanner) (Collection, error) {
	var c Collection
	err := row.Scan(&c.ID, &c.Title, &c.CreatedAt, &c.Tail, &c.Source, &c.Epoch, &c.MirrorAfter)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, Fail(Missing, "collection does not exist")
	}
	return c, err
}

func FindCollection(ctx context.Context, q Query, id string) (Collection, error) {
	return scanCollection(q.QueryRow(ctx, "SELECT "+collectionColumns+" FROM collections WHERE id=$1", id))
}

func LockCollection(ctx context.Context, tx pgx.Tx, id string) (Collection, error) {
	return scanCollection(tx.QueryRow(ctx, "SELECT "+collectionColumns+" FROM collections WHERE id=$1 FOR UPDATE", id))
}

func (d *DB) CreateCollection(ctx context.Context, id, title string) (Collection, error) {
	if err := ValidateID("collection", id); err != nil {
		return Collection{}, err
	}
	if err := ValidateText("title", title, 256, false); err != nil {
		return Collection{}, err
	}
	var result Collection
	err := d.WriteTx(ctx, func(tx pgx.Tx) error {
		cmd, err := tx.Exec(ctx, "INSERT INTO collections (id,title) VALUES ($1,$2) ON CONFLICT DO NOTHING", id, title)
		if err != nil {
			return err
		}
		row, err := LockCollection(ctx, tx, id)
		if err != nil {
			return err
		}
		if row.Title != title {
			return Fail(Conflict, "collection title differs from the registered title")
		}
		result = row
		if cmd.RowsAffected() == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, "INSERT INTO delivery_state (collection) VALUES ($1)", id); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO route_history (collection,epoch,source,request,actor,through)
			VALUES ($1,1,'legacy','','system',0)`, id)
		return err
	})
	return result, err
}

func (d *DB) Collections(ctx context.Context, after string, limit int) ([]Collection, error) {
	rows, err := d.pool.Query(ctx,
		"SELECT "+collectionColumns+" FROM collections WHERE id > $1 ORDER BY id LIMIT $2", after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Collection, 0)
	for rows.Next() {
		c, err := scanCollection(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (d *DB) RegisterArtifact(ctx context.Context, collection, id, description string) (Artifact, error) {
	if err := ValidateID("artifact", id); err != nil {
		return Artifact{}, err
	}
	if err := ValidateText("description", description, 1024, true); err != nil {
		return Artifact{}, err
	}
	var result Artifact
	err := d.WriteTx(ctx, func(tx pgx.Tx) error {
		if _, err := LockCollection(ctx, tx, collection); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO artifacts (collection,artifact,description) VALUES ($1,$2,$3)
			ON CONFLICT DO NOTHING`, collection, id, description); err != nil {
			return err
		}
		var err error
		result, err = FindArtifact(ctx, tx, collection, id)
		if err == nil && result.Description != description {
			return Fail(Conflict, "artifact description differs from the registered description")
		}
		return err
	})
	return result, err
}

const artifactColumns = "collection, artifact, description, registered_at"

func scanArtifact(row Scanner) (Artifact, error) {
	var a Artifact
	err := row.Scan(&a.Collection, &a.ID, &a.Description, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, Fail(Missing, "artifact does not exist")
	}
	return a, err
}

func FindArtifact(ctx context.Context, q Query, collection, id string) (Artifact, error) {
	return scanArtifact(q.QueryRow(ctx, "SELECT "+artifactColumns+
		" FROM artifacts WHERE collection=$1 AND artifact=$2", collection, id))
}

func (d *DB) Artifacts(ctx context.Context, collection, after string, limit int) ([]Artifact, error) {
	result := make([]Artifact, 0)
	err := d.View(ctx, func(tx pgx.Tx) error {
		if _, err := FindCollection(ctx, tx, collection); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT "+artifactColumns+
			" FROM artifacts WHERE collection=$1 AND artifact>$2 ORDER BY artifact LIMIT $3",
			collection, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			a, err := scanArtifact(rows)
			if err != nil {
				return err
			}
			result = append(result, a)
		}
		return rows.Err()
	})
	return result, err
}
