package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Run explicitly against the configured Neon database:
// PIXELPOOL_INTEGRATION=1 go test -race -v ./internal/db
func TestLiveNeonSchema(t *testing.T) {
	if os.Getenv("PIXELPOOL_INTEGRATION") != "1" {
		t.Skip("set PIXELPOOL_INTEGRATION=1 to run against Neon")
	}
	cfg, err := config.Load("../../.env")
	if err != nil {
		t.Fatal("could not load backend configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool, err := Open(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatal("could not connect to Neon")
	}
	defer pool.Close()

	for range 2 {
		if err := Migrate(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	var migrations int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pixelpool_schema_migrations WHERE version = '001_initial.sql'").Scan(&migrations); err != nil || migrations != 1 {
		t.Fatal("migration should be recorded exactly once")
	}
	t.Log("migration applied and repeated safely")

	// Integration fixtures stay inside a transaction and are never committed.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal("could not start fixture transaction")
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = tx.Rollback(cleanup)
	}()

	var batchID, imageID pgtype.UUID
	if err := tx.QueryRow(ctx, "INSERT INTO batches (total, workers) VALUES (1, 4) RETURNING id").Scan(&batchID); err != nil {
		t.Fatal("could not insert batch")
	}
	key := fmt.Sprintf("phase1-test/%x", batchID.Bytes)
	if err := tx.QueryRow(ctx,
		"INSERT INTO images (batch_id, original_name, original_key) VALUES ($1, 'test.jpg', $2) RETURNING id",
		batchID, key+"/original",
	).Scan(&imageID); err != nil {
		t.Fatal("could not insert image")
	}
	if _, err := tx.Exec(ctx,
		"INSERT INTO outputs (image_id, width, r2_key, size_bytes) VALUES ($1, 320, $2, 100)",
		imageID, key+"/320",
	); err != nil {
		t.Fatal("could not insert output")
	}
	t.Log("batch, image and output rows inserted")

	assertSQLState(t, ctx, tx, "23505",
		"INSERT INTO outputs (image_id, width, r2_key, size_bytes) VALUES ($1, 320, $2, 100)", imageID, key+"/duplicate")
	assertSQLState(t, ctx, tx, "23514", "UPDATE batches SET done = 2 WHERE id = $1", batchID)
	assertSQLState(t, ctx, tx, "23514", "UPDATE images SET status = 'invalid' WHERE id = $1", imageID)
	assertSQLState(t, ctx, tx, "23514", "UPDATE outputs SET width = 1281 WHERE image_id = $1", imageID)
	assertSQLState(t, ctx, tx, "23503",
		"INSERT INTO images (batch_id, original_name, original_key) VALUES (gen_random_uuid(), 'orphan.jpg', $1)", key+"/orphan")
	t.Log("unique, check and foreign-key constraints verified")

	if _, err := tx.Exec(ctx, "DELETE FROM batches WHERE id = $1", batchID); err != nil {
		t.Fatal("could not delete fixture batch")
	}
	var childCount int
	if err := tx.QueryRow(ctx,
		"SELECT (SELECT count(*) FROM images WHERE batch_id = $1) + (SELECT count(*) FROM outputs WHERE image_id = $2)",
		batchID, imageID,
	).Scan(&childCount); err != nil || childCount != 0 {
		t.Fatal("child rows should be removed by cascading foreign keys")
	}
	t.Log("cascade deletion verified; transaction will be rolled back")
}

func assertSQLState(t *testing.T, ctx context.Context, tx pgx.Tx, want, query string, args ...any) {
	t.Helper()
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal("could not start savepoint")
	}
	_, err = savepoint.Exec(ctx, query, args...)
	var pgErr *pgconn.PgError
	if rollbackErr := savepoint.Rollback(ctx); rollbackErr != nil {
		t.Fatal("could not roll back savepoint")
	}
	if !errors.As(err, &pgErr) || pgErr.Code != want {
		t.Fatalf("expected SQLSTATE %s", want)
	}
}
