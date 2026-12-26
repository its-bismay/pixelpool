package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrBatchNotFound       = errors.New("batch not found")
	ErrBatchNotCancellable = errors.New("batch cannot be cancelled in its current state")
)

type Job struct {
	BatchID     string
	ImageID     string
	OriginalKey string
	CleanupOnly bool
}

type OutputRecord struct {
	Width     int
	Key       string
	SizeBytes int64
}

type BatchState struct {
	BatchID string `json:"batch_id"`
	Status  string `json:"status"`
	Total   int    `json:"total"`
	Done    int    `json:"done"`
	Failed  int    `json:"failed"`
}

type ProcessingRepository struct {
	pool *pgxpool.Pool
}

func NewProcessingRepository(pool *pgxpool.Pool) *ProcessingRepository {
	return &ProcessingRepository{pool: pool}
}

// Recover runs before starting the single application instance's workers.
// Terminal images are never requeued; partial output keys can be overwritten.
func (r *ProcessingRepository) Recover(ctx context.Context) error {
	return r.recover(ctx, nil)
}

func (r *ProcessingRepository) recover(ctx context.Context, batchID any) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return errors.New("cannot begin job recovery")
	}
	defer rollback(tx)

	// Keep the same parent-before-child locking order as worker transactions.
	if _, err := tx.Exec(ctx, `
		UPDATE batches SET status = 'queued'
		WHERE status = 'processing' AND ($1::uuid IS NULL OR id = $1)
	`, batchID); err != nil {
		return errors.New("cannot recover batches")
	}
	if _, err := tx.Exec(ctx, `
		UPDATE images i SET status = 'queued', error = NULL, cleanup_pending = true
		FROM batches b WHERE i.batch_id = b.id AND i.status = 'processing'
		AND b.status IN ('queued','processing') AND ($1::uuid IS NULL OR b.id = $1)
	`, batchID); err != nil {
		return errors.New("cannot recover interrupted images")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("cannot commit job recovery")
	}
	return nil
}

// ListWork provides a bounded snapshot; Claim is the authoritative transition.
// Terminal output cleanup is also durable and uses the same worker pool.
func (r *ProcessingRepository) ListWork(ctx context.Context, limit int) ([]Job, error) {
	return r.listWork(ctx, limit, nil)
}

func (r *ProcessingRepository) listWork(ctx context.Context, limit int, batchID any) ([]Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT i.batch_id::text, i.id::text, i.original_key,
		       i.status IN ('failed','cancelled') AS cleanup
		FROM images i JOIN batches b ON b.id = i.batch_id
		WHERE ($2::uuid IS NULL OR b.id = $2) AND (
			(i.status = 'queued' AND b.status IN ('queued','processing'))
			OR (i.cleanup_pending AND i.status IN ('failed','cancelled'))
		)
		ORDER BY cleanup, i.created_at, i.id LIMIT $1
	`, limit, batchID)
	if err != nil {
		return nil, errors.New("cannot list queued work")
	}
	defer rows.Close()

	var jobs []Job
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.BatchID, &job.ImageID, &job.OriginalKey, &job.CleanupOnly); err != nil {
			return nil, errors.New("cannot read queued work")
		}
		jobs = append(jobs, job)
	}
	if rows.Err() != nil {
		return nil, errors.New("cannot read queued work")
	}
	return jobs, nil
}

// Claim and all completion/cancellation transitions lock the parent first.
// This keeps concurrent workers' counters and batch status consistent.
func (r *ProcessingRepository) Claim(ctx context.Context, job Job) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, errors.New("cannot begin job claim")
	}
	defer rollback(tx)
	batch, err := lockBatch(ctx, tx, job.BatchID)
	if errors.Is(err, ErrBatchNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !active(batch.Status) {
		return false, nil
	}
	result, err := tx.Exec(ctx, `
		UPDATE images SET status = 'processing', error = NULL, cleanup_pending = true
		WHERE id = $1 AND batch_id = $2 AND status = 'queued'
	`, job.ImageID, job.BatchID)
	if err != nil {
		return false, errors.New("cannot claim image")
	}
	if result.RowsAffected() != 1 {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE batches SET status = 'processing',
		processing_started_at = COALESCE(processing_started_at, clock_timestamp())
		WHERE id = $1
	`, job.BatchID); err != nil {
		return false, errors.New("cannot start batch")
	}
	if err := tx.Commit(ctx); err != nil {
		return false, errors.New("cannot commit image claim")
	}
	return true, nil
}

// Finish commits the output metadata and counters together. Repeating a
// completion after an uncertain commit returns the existing terminal status.
func (r *ProcessingRepository) Finish(ctx context.Context, job Job, outputs []OutputRecord, failure string) (string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", errors.New("cannot begin image completion")
	}
	defer rollback(tx)
	batch, err := lockBatch(ctx, tx, job.BatchID)
	if errors.Is(err, ErrBatchNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	status, err := lockImage(ctx, tx, job)
	if err != nil {
		return "", err
	}
	if status != "processing" || !active(batch.Status) {
		return status, nil
	}

	done, failed := 0, 0
	finalStatus := "failed"
	if failure == "" {
		if len(outputs) < 1 || len(outputs) > 3 {
			return "", errors.New("invalid output count")
		}
		// Replace any stale metadata inside the same transaction; a repeated
		// completion sees the terminal status and cannot increment counters.
		if _, err := tx.Exec(ctx, "DELETE FROM outputs WHERE image_id=$1", job.ImageID); err != nil {
			return "", errors.New("cannot remove stale output metadata")
		}
		for _, output := range outputs {
			if _, err := tx.Exec(ctx, `
				INSERT INTO outputs (image_id,width,r2_key,size_bytes) VALUES ($1,$2,$3,$4)
			`, job.ImageID, output.Width, output.Key, output.SizeBytes); err != nil {
				return "", errors.New("cannot record output")
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE images SET status='done', error=NULL, cleanup_pending=false WHERE id=$1
		`, job.ImageID); err != nil {
			return "", errors.New("cannot complete image")
		}
		done, finalStatus = 1, "done"
	} else {
		if _, err := tx.Exec(ctx, "DELETE FROM outputs WHERE image_id=$1", job.ImageID); err != nil {
			return "", errors.New("cannot remove failed image outputs")
		}
		if _, err := tx.Exec(ctx, `
			UPDATE images SET status='failed', error=$2, cleanup_pending=true WHERE id=$1
		`, job.ImageID, failure); err != nil {
			return "", errors.New("cannot mark image failed")
		}
		failed = 1
	}

	// processing_ms is batch wall-clock time from the first claim, not the
	// summed CPU time of concurrent images. It includes any restart interval.
	if _, err := tx.Exec(ctx, `
		UPDATE batches SET done=done+$2, failed=failed+$3,
		    status=CASE WHEN done+failed+$2+$3=total
		        THEN CASE WHEN failed+$3>0 THEN 'failed' ELSE 'done' END
		        ELSE 'processing' END,
		    processing_ms=GREATEST(processing_ms,
		        (EXTRACT(EPOCH FROM (clock_timestamp()-processing_started_at))*1000)::bigint)
		WHERE id=$1
	`, job.BatchID, done, failed); err != nil {
		return "", errors.New("cannot update batch progress")
	}
	if err := tx.Commit(ctx); err != nil {
		return "", errors.New("cannot commit image completion")
	}
	return finalStatus, nil
}

// Requeue returns interrupted work to the durable queue. Completed or
// cancelled rows are left unchanged, including after ambiguous commits.
func (r *ProcessingRepository) Requeue(ctx context.Context, job Job) (string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", errors.New("cannot begin requeue")
	}
	defer rollback(tx)
	batch, err := lockBatch(ctx, tx, job.BatchID)
	if errors.Is(err, ErrBatchNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	status, err := lockImage(ctx, tx, job)
	if err != nil {
		return "", err
	}
	if status != "processing" || !active(batch.Status) {
		return status, nil
	}
	if _, err := tx.Exec(ctx, "UPDATE images SET status='queued', error=NULL WHERE id=$1", job.ImageID); err != nil {
		return "", errors.New("cannot requeue image")
	}
	if err := tx.Commit(ctx); err != nil {
		return "", errors.New("cannot commit requeued image")
	}
	return "queued", nil
}

func (r *ProcessingRepository) CancelBatch(ctx context.Context, id string) (BatchState, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return BatchState{}, errors.New("cannot begin cancellation")
	}
	defer rollback(tx)
	batch, err := lockBatch(ctx, tx, id)
	if err != nil {
		return BatchState{}, err
	}
	if batch.Status == "cancelled" {
		return batch, nil
	}
	if !active(batch.Status) {
		return batch, ErrBatchNotCancellable
	}

	// A previously started image retains its cleanup_pending flag; a fresh
	// queued image has never written an output and needs no object deletion.
	if _, err := tx.Exec(ctx, `
		UPDATE images SET status='cancelled', error=NULL
		WHERE batch_id=$1 AND status IN ('queued','processing')
	`, id); err != nil {
		return BatchState{}, errors.New("cannot cancel images")
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM outputs WHERE image_id IN
		    (SELECT id FROM images WHERE batch_id=$1 AND status='cancelled')
	`, id); err != nil {
		return BatchState{}, errors.New("cannot remove cancelled output metadata")
	}
	if _, err := tx.Exec(ctx, `
		UPDATE batches SET status='cancelled', processing_ms=GREATEST(processing_ms,
			COALESCE((EXTRACT(EPOCH FROM (clock_timestamp()-processing_started_at))*1000)::bigint,0))
		WHERE id=$1
	`, id); err != nil {
		return BatchState{}, errors.New("cannot cancel batch")
	}
	if err := tx.Commit(ctx); err != nil {
		return BatchState{}, errors.New("cannot commit cancellation")
	}
	batch.Status = "cancelled"
	return batch, nil
}

func (r *ProcessingRepository) ClearCleanup(ctx context.Context, job Job) error {
	if _, err := r.pool.Exec(ctx, `
		UPDATE images SET cleanup_pending=false WHERE id=$1 AND batch_id=$2
		AND status IN ('failed','cancelled')
	`, job.ImageID, job.BatchID); err != nil {
		return errors.New("cannot record output cleanup")
	}
	return nil
}

func active(status string) bool {
	return status == "queued" || status == "processing"
}

func lockBatch(ctx context.Context, tx pgx.Tx, id string) (BatchState, error) {
	var state BatchState
	err := tx.QueryRow(ctx, `
		SELECT id::text,status,total,done,failed FROM batches WHERE id=$1 FOR UPDATE
	`, id).Scan(&state.BatchID, &state.Status, &state.Total, &state.Done, &state.Failed)
	if errors.Is(err, pgx.ErrNoRows) {
		return BatchState{}, ErrBatchNotFound
	}
	if err != nil {
		return BatchState{}, errors.New("cannot lock batch")
	}
	return state, nil
}

func lockImage(ctx context.Context, tx pgx.Tx, job Job) (string, error) {
	var status string
	err := tx.QueryRow(ctx, "SELECT status FROM images WHERE id=$1 AND batch_id=$2 FOR UPDATE",
		job.ImageID, job.BatchID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", errors.New("cannot lock image")
	}
	return status, nil
}
