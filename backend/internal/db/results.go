package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BatchProgress is a complete snapshot of the public batch counters. Processed
// includes successes and failures, but not cancelled work.
type BatchProgress struct {
	BatchID             string     `json:"batch_id"`
	Status              string     `json:"status"`
	Total               int        `json:"total"`
	Done                int        `json:"done"`
	Failed              int        `json:"failed"`
	Cancelled           int        `json:"cancelled"`
	Queued              int        `json:"queued"`
	Processing          int        `json:"processing"`
	Uploading           int        `json:"uploading"`
	Workers             int        `json:"workers"`
	ProcessingMS        int64      `json:"processing_ms"`
	CreatedAt           time.Time  `json:"created_at"`
	ProcessingStartedAt *time.Time `json:"processing_started_at"`
	Processed           int        `json:"processed"`
	ProgressPercent     int        `json:"progress_percent"`
	Terminal            bool       `json:"terminal"`
}

type StoredOutput struct {
	ID        string
	Width     int
	Key       string
	SizeBytes int64
}

type ImageSnapshot struct {
	ID           string
	OriginalName string
	Status       string
	Error        *string
	CreatedAt    time.Time
	Outputs      []StoredOutput
}

type BatchSnapshot struct {
	Progress BatchProgress
	Images   []ImageSnapshot
}

type ResultsRepository struct {
	pool *pgxpool.Pool
}

func NewResultsRepository(pool *pgxpool.Pool) *ResultsRepository {
	return &ResultsRepository{pool: pool}
}

// Both queries below use the same aggregation. One SQL statement provides a
// consistent MVCC snapshot of batch counters, image states and output rows.
const progressQuery = `
	SELECT b.id::text AS batch_id,b.status,b.total,b.done,b.failed,
		COUNT(i.id) FILTER (WHERE i.status='cancelled')::int AS cancelled,
		COUNT(i.id) FILTER (WHERE i.status='queued')::int AS queued,
		COUNT(i.id) FILTER (WHERE i.status='processing')::int AS processing,
		COUNT(i.id) FILTER (WHERE i.status='uploading')::int AS uploading,
		b.workers,
		CASE WHEN b.status IN ('queued','processing') AND b.processing_started_at IS NOT NULL
			THEN GREATEST(b.processing_ms,
				(EXTRACT(EPOCH FROM (statement_timestamp()-b.processing_started_at))*1000)::bigint)
			ELSE b.processing_ms END AS processing_ms,
		b.created_at,b.processing_started_at
	FROM batches b LEFT JOIN images i ON i.batch_id=b.id
	WHERE b.id=$1 GROUP BY b.id
`

func (p *BatchProgress) fields() []any {
	return []any{
		&p.BatchID, &p.Status, &p.Total, &p.Done, &p.Failed,
		&p.Cancelled, &p.Queued, &p.Processing, &p.Uploading, &p.Workers,
		&p.ProcessingMS, &p.CreatedAt, &p.ProcessingStartedAt,
	}
}

func (p *BatchProgress) derive() {
	p.CreatedAt = p.CreatedAt.UTC()
	if p.ProcessingStartedAt != nil {
		start := p.ProcessingStartedAt.UTC()
		p.ProcessingStartedAt = &start
	}
	p.Processed = p.Done + p.Failed
	if p.Total > 0 {
		p.ProgressPercent = 100 * p.Processed / p.Total
	}
	p.Terminal = p.Status == "done" || p.Status == "failed" || p.Status == "cancelled"
}

func (r *ResultsRepository) GetProgress(ctx context.Context, id string) (BatchProgress, error) {
	var progress BatchProgress
	if err := r.pool.QueryRow(ctx, progressQuery, id).Scan(progress.fields()...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return BatchProgress{}, ErrBatchNotFound
		}
		return BatchProgress{}, errors.New("cannot read batch progress")
	}
	progress.derive()
	return progress, nil
}

func (r *ResultsRepository) GetBatch(ctx context.Context, id string) (BatchSnapshot, error) {
	rows, err := r.pool.Query(ctx, "WITH progress AS ("+progressQuery+`)
		SELECT p.*,i.id::text,i.original_name,i.status,i.error,i.created_at,
			o.id::text,o.width,o.r2_key,o.size_bytes
		FROM progress p LEFT JOIN images i ON i.batch_id=p.batch_id::uuid
		LEFT JOIN outputs o ON o.image_id=i.id AND i.status='done'
		ORDER BY i.created_at,i.id,o.width DESC,o.id
	`, id)
	if err != nil {
		return BatchSnapshot{}, errors.New("cannot read batch results")
	}
	defer rows.Close()

	snapshot := BatchSnapshot{Images: make([]ImageSnapshot, 0)}
	found := false
	for rows.Next() {
		found = true
		var imageID, name, status, imageError, outputID, key *string
		var createdAt *time.Time
		var width *int
		var size *int64
		fields := append(snapshot.Progress.fields(),
			&imageID, &name, &status, &imageError, &createdAt,
			&outputID, &width, &key, &size,
		)
		if err := rows.Scan(fields...); err != nil {
			return BatchSnapshot{}, errors.New("cannot read batch result row")
		}
		if imageID == nil {
			continue // An existing uploading batch can temporarily have no images.
		}
		if name == nil || status == nil || createdAt == nil {
			return BatchSnapshot{}, errors.New("invalid image metadata")
		}
		if len(snapshot.Images) == 0 || snapshot.Images[len(snapshot.Images)-1].ID != *imageID {
			snapshot.Images = append(snapshot.Images, ImageSnapshot{
				ID: *imageID, OriginalName: *name, Status: *status,
				Error: imageError, CreatedAt: createdAt.UTC(), Outputs: make([]StoredOutput, 0),
			})
		}
		if outputID != nil {
			if width == nil || key == nil || size == nil {
				return BatchSnapshot{}, errors.New("invalid output metadata")
			}
			image := &snapshot.Images[len(snapshot.Images)-1]
			image.Outputs = append(image.Outputs, StoredOutput{ID: *outputID, Width: *width, Key: *key, SizeBytes: *size})
		}
	}
	if rows.Err() != nil {
		return BatchSnapshot{}, errors.New("cannot read batch result rows")
	}
	if !found {
		return BatchSnapshot{}, ErrBatchNotFound
	}
	snapshot.Progress.derive()
	return snapshot, nil
}
