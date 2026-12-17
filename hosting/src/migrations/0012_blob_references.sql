CREATE TABLE flektor_blob_refs (
    digest TEXT PRIMARY KEY,
    size BIGINT NOT NULL CHECK (size >= 0),
    store_uri TEXT NOT NULL,
    content_type TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    state TEXT NOT NULL CHECK (state IN ('upload_pending', 'available')),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE flektor_blob_upload_outbox (
    digest TEXT PRIMARY KEY REFERENCES flektor_blob_refs(digest) ON DELETE CASCADE,
    consumer_id TEXT,
    delivery_token BIGINT NOT NULL DEFAULT 0 CHECK (delivery_token >= 0),
    lease_expires_at TIMESTAMPTZ,
    attempt BIGINT NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CHECK (
        (consumer_id IS NULL AND lease_expires_at IS NULL AND delivery_token = 0 AND attempt = 0)
        OR (consumer_id IS NOT NULL AND lease_expires_at IS NOT NULL AND delivery_token > 0 AND attempt > 0)
    )
);

CREATE INDEX flektor_blob_upload_outbox_lease_idx
    ON flektor_blob_upload_outbox (lease_expires_at, created_at, digest);
