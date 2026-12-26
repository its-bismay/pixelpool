package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/its-bismay/pixelpool/backend/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrate applies embedded, ordered SQL files atomically. The transaction-level
// advisory lock serializes concurrent application startups. Recording checksums
// ensures already-applied migration files cannot be silently changed.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	files, err := fs.ReadDir(migrations.Files, ".")
	if err != nil || len(files) == 0 {
		return errors.New("no database migrations found")
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.New("cannot begin database migration transaction")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()

	// Fixed application-specific key; released automatically on commit/rollback.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(731982473019::bigint)"); err != nil {
		return errors.New("cannot acquire database migration lock")
	}
	if _, err := tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS pixelpool_schema_migrations (
			version TEXT PRIMARY KEY,
			checksum TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`); err != nil {
		return errors.New("cannot create migration history table")
	}

	// fs.ReadDir returns entries sorted lexically by filename.
	for _, file := range files {
		name := file.Name()
		content, err := migrations.Files.ReadFile(name)
		if err != nil {
			return fmt.Errorf("cannot read migration %s", name)
		}
		digest := sha256.Sum256(content)
		checksum := hex.EncodeToString(digest[:])

		var appliedChecksum string
		err = tx.QueryRow(ctx,
			"SELECT checksum FROM pixelpool_schema_migrations WHERE version = $1",
			name,
		).Scan(&appliedChecksum)
		switch {
		case err == nil:
			if checksum != appliedChecksum {
				return fmt.Errorf("previously applied migration %s has changed", name)
			}
			continue
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("cannot read migration history for %s", name)
		}

		if _, err := tx.Exec(ctx, string(content)); err != nil {
			return fmt.Errorf("cannot apply migration %s", name)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO pixelpool_schema_migrations (version, checksum) VALUES ($1, $2)",
			name, checksum,
		); err != nil {
			return fmt.Errorf("cannot record migration %s", name)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("cannot commit database migrations")
	}
	return nil
}
