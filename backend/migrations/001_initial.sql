CREATE TABLE batches (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status TEXT NOT NULL DEFAULT 'uploading'
        CHECK (status IN ('uploading', 'queued', 'processing', 'done', 'failed', 'cancelled')),
    total INTEGER NOT NULL DEFAULT 0 CHECK (total BETWEEN 0 AND 100),
    done INTEGER NOT NULL DEFAULT 0 CHECK (done >= 0),
    failed INTEGER NOT NULL DEFAULT 0 CHECK (failed >= 0),
    workers INTEGER NOT NULL CHECK (workers > 0),
    processing_ms BIGINT NOT NULL DEFAULT 0 CHECK (processing_ms >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (done + failed <= total)
);

CREATE TABLE images (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id UUID NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    original_name TEXT NOT NULL,
    original_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'uploading'
        CHECK (status IN ('uploading', 'queued', 'processing', 'done', 'failed', 'cancelled')),
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX images_batch_id_idx ON images (batch_id);
CREATE INDEX images_recovery_idx ON images (status) WHERE status IN ('queued', 'processing');

CREATE TABLE outputs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    image_id UUID NOT NULL REFERENCES images(id) ON DELETE CASCADE,
    width INTEGER NOT NULL CHECK (width BETWEEN 1 AND 1280),
    r2_key TEXT NOT NULL UNIQUE,
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0),
    UNIQUE (image_id, width)
);
