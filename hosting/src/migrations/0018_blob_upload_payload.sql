ALTER TABLE flektor_blob_upload_outbox
    ADD COLUMN upload_payload BYTEA;

ALTER TABLE flektor_blob_upload_outbox
    ADD CONSTRAINT flektor_blob_upload_payload_size_check
    CHECK (upload_payload IS NULL OR octet_length(upload_payload) <= 16777216);

CREATE TABLE flektor_object_catalog_entries (
    kind TEXT NOT NULL CHECK (kind IN ('config', 'schema', 'asset', 'profile', 'profile_config')),
    scope_key TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    workflow_id TEXT NOT NULL DEFAULT '',
    object_id TEXT NOT NULL,
    object_version BIGINT NOT NULL CHECK (object_version > 0),
    object_key TEXT NOT NULL,
    payload_digest TEXT NOT NULL CHECK (payload_digest ~ '^sha256:[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (kind, scope_key, namespace, workflow_id, object_id, object_version)
);

CREATE INDEX flektor_object_catalog_latest_idx
    ON flektor_object_catalog_entries
       (kind, scope_key, namespace, workflow_id, object_id, object_version DESC);
