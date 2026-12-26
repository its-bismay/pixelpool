package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const abortedUploadError = "upload aborted before queueing"

type UploadRepository struct {
	pool *pgxpool.Pool
}

func NewUploadRepository(pool *pgxpool.Pool) *UploadRepository {
	return &UploadRepository{pool: pool}
}

func (r *UploadRepository) CreateUploadingBatch(ctx context.Context, id string, workers int) error {
	_, err := r.pool.Exec(ctx,
		"INSERT INTO batches (id, status, workers) VALUES ($1, 'uploading', $2)", id, workers)
	if err != nil {
		return errors.New("cannot create upload batch")
	}
	return nil
}

// AddUploadingImage records the object key before any R2 PUT. The count and
// image row are updated together, and are durable during a slow network upload.
func (r *UploadRepository) AddUploadingImage(ctx context.Context, batchID, imageID, name, key string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return errors.New("cannot begin image insert")
	}
	defer rollback(tx)

	result, err := tx.Exec(ctx, `
		UPDATE batches SET total = total + 1
		WHERE id = $1 AND status = 'uploading' AND total < 100
	`, batchID)
	if err != nil || result.RowsAffected() != 1 {
		return errors.New("cannot update uploading batch")
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO images (id, batch_id, original_name, original_key, status)
		VALUES ($1, $2, $3, $4, 'uploading')
	`, imageID, batchID, name, key); err != nil {
		return errors.New("cannot record uploading image")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("cannot commit uploading image")
	}
	return nil
}

// QueueUpload publishes all images together only after every R2 PUT succeeds.
func (r *UploadRepository) QueueUpload(ctx context.Context, batchID string, total int) error {
	if total < 1 || total > 100 {
		return errors.New("invalid batch size")
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return errors.New("cannot begin queue transaction")
	}
	defer rollback(tx)

	result, err := tx.Exec(ctx, `
		UPDATE batches SET status = 'queued'
		WHERE id = $1 AND status = 'uploading' AND total = $2
	`, batchID, total)
	if err != nil || result.RowsAffected() != 1 {
		return errors.New("cannot queue batch")
	}
	result, err = tx.Exec(ctx, `
		UPDATE images SET status = 'queued' WHERE batch_id = $1 AND status = 'uploading'
	`, batchID)
	if err != nil || result.RowsAffected() != int64(total) {
		return errors.New("cannot queue all batch images")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("cannot commit queued batch")
	}
	return nil
}

// AbortUpload atomically claims only an uploading batch for cleanup, marks it
// failed, and returns all its recorded object keys. If a queue commit succeeded
// despite an ambiguous client error, the batch is no longer uploading and its
// objects must not be deleted.
func (r *UploadRepository) AbortUpload(ctx context.Context, batchID string) ([]string, bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, false, errors.New("cannot begin upload cleanup")
	}
	defer rollback(tx)

	result, err := tx.Exec(ctx, `
		UPDATE batches SET status = 'failed', failed = total
		WHERE id = $1 AND status = 'uploading'
	`, batchID)
	if err != nil {
		return nil, false, errors.New("cannot claim uploading batch for cleanup")
	}
	var rows pgx.Rows
	if result.RowsAffected() == 0 {
		// An earlier abort may have committed before a crash or failed delete.
		// Only the upload-abort sentinel qualifies; regular failed processing
		// batches must never be treated as abandoned uploads.
		var eligible bool
		err := tx.QueryRow(ctx, `
			SELECT status='failed' AND done=0 AND NOT EXISTS (
				SELECT 1 FROM images WHERE batch_id=$1 AND error IS DISTINCT FROM $2
			) FROM batches WHERE id=$1 FOR UPDATE
		`, batchID, abortedUploadError).Scan(&eligible)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, errors.New("cannot check interrupted upload")
		}
		if !eligible {
			return nil, false, nil
		}
		rows, err = tx.Query(ctx, "SELECT original_key FROM images WHERE batch_id=$1", batchID)
		if err != nil {
			return nil, false, errors.New("cannot read interrupted upload keys")
		}
	} else {
		rows, err = tx.Query(ctx, `
			UPDATE images SET status = 'failed', error = $2
			WHERE batch_id = $1 RETURNING original_key
		`, batchID, abortedUploadError)
	}
	if err != nil {
		return nil, false, errors.New("cannot claim uploading images for cleanup")
	}
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			rows.Close()
			return nil, false, errors.New("cannot read upload cleanup keys")
		}
		keys = append(keys, key)
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, false, errors.New("cannot read upload cleanup keys")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, errors.New("cannot commit upload cleanup claim")
	}
	return keys, true, nil
}

// InterruptedUploads identifies uploads whose process stopped before queueing
// or whose first attempt at object cleanup was incomplete.
func (r *UploadRepository) InterruptedUploads(ctx context.Context) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id::text FROM batches WHERE status='uploading' OR (
			status='failed' AND done=0 AND NOT EXISTS (
				SELECT 1 FROM images WHERE batch_id=batches.id AND error IS DISTINCT FROM $1
			)
		) ORDER BY created_at
	`, abortedUploadError)
	if err != nil {
		return nil, errors.New("cannot list interrupted uploads")
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, errors.New("cannot read interrupted uploads")
		}
		ids = append(ids, id)
	}
	if rows.Err() != nil {
		return nil, errors.New("cannot read interrupted uploads")
	}
	return ids, nil
}

// DeleteAbortedUpload removes metadata only once every recorded R2 object has
// been removed. Retained failed rows make incomplete cleanup discoverable.
func (r *UploadRepository) DeleteAbortedUpload(ctx context.Context, batchID string) error {
	_, err := r.pool.Exec(ctx, `
		DELETE FROM batches WHERE id = $1 AND status = 'failed' AND done = 0
		AND NOT EXISTS (
			SELECT 1 FROM images WHERE batch_id = $1 AND error IS DISTINCT FROM $2
		)
	`, batchID, abortedUploadError)
	if err != nil {
		return errors.New("cannot remove aborted upload metadata")
	}
	return nil
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}
