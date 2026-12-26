ALTER TABLE batches ADD COLUMN processing_started_at TIMESTAMPTZ;
ALTER TABLE images ADD COLUMN cleanup_pending BOOLEAN NOT NULL DEFAULT false;

-- Existing in-flight images may have partially written deterministic outputs.
UPDATE images SET cleanup_pending = true WHERE status = 'processing';

CREATE INDEX images_cleanup_idx ON images (created_at, id)
    WHERE cleanup_pending AND status IN ('failed', 'cancelled');
