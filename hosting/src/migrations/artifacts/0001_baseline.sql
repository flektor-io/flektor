CREATE TABLE flektor_blob_refs (
    digest TEXT NOT NULL,
    size BIGINT NOT NULL,
    store_uri TEXT NOT NULL,
    content_type TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    state TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (digest),
    CHECK (schema_version > 0),
    CHECK (size >= 0),
    CHECK (state IN ('upload_pending', 'available'))
);

CREATE TABLE flektor_blob_upload_outbox (
    digest TEXT NOT NULL,
    consumer_id TEXT,
    delivery_token BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    attempt BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    upload_payload BYTEA,
    PRIMARY KEY (digest),
    CHECK (attempt >= 0),
    CHECK (((consumer_id IS NULL) AND (lease_expires_at IS NULL) AND (delivery_token = 0)
        AND (attempt = 0)) OR ((consumer_id IS NOT NULL) AND (lease_expires_at IS NOT NULL)
        AND (delivery_token > 0) AND (attempt > 0))),
    CHECK (delivery_token >= 0),
    CONSTRAINT flektor_blob_upload_payload_size_check CHECK ((upload_payload IS NULL)
        OR (octet_length(upload_payload) <= 16777216)),
    FOREIGN KEY (digest) REFERENCES flektor_blob_refs (digest) ON DELETE CASCADE
);

CREATE INDEX flektor_blob_upload_outbox_lease_idx
    ON flektor_blob_upload_outbox (lease_expires_at, created_at, digest);

CREATE TABLE flektor_object_catalog_entries (
    kind TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    workflow_id TEXT NOT NULL DEFAULT '',
    object_id TEXT NOT NULL,
    object_version BIGINT NOT NULL,
    object_key TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (kind, scope_key, namespace, workflow_id, object_id, object_version),
    CHECK (kind IN ('config', 'schema', 'asset', 'profile', 'profile_config')),
    CHECK (object_version > 0),
    CHECK (payload_digest ~ '^sha256:[0-9a-f]{64}$')
);

CREATE INDEX flektor_object_catalog_latest_idx
    ON flektor_object_catalog_entries (kind, scope_key, namespace, workflow_id, object_id, object_version DESC);

CREATE TABLE flektor_s3_artifact_uploads (
    handle_id TEXT NOT NULL,
    scope_tenant TEXT NOT NULL,
    scope_namespace TEXT NOT NULL,
    object_key TEXT NOT NULL,
    upload_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (handle_id)
);

CREATE INDEX flektor_s3_artifact_uploads_recovery_idx
    ON flektor_s3_artifact_uploads (updated_at, handle_id);

CREATE TABLE flektor_s3_artifacts (
    artifact_id TEXT NOT NULL,
    scope_tenant TEXT NOT NULL,
    scope_namespace TEXT NOT NULL,
    idempotency_key_hash TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    object_key TEXT NOT NULL,
    reference_json JSONB NOT NULL,
    manifest_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    state TEXT NOT NULL DEFAULT 'available',
    PRIMARY KEY (artifact_id),
    UNIQUE (object_key),
    UNIQUE (scope_tenant, scope_namespace, idempotency_key_hash),
    CHECK (artifact_id ~ '^art_[a-f0-9]{64}$'),
    CHECK (idempotency_key_hash ~ '^sha256:[a-f0-9]{64}$'),
    CHECK (manifest_digest ~ '^sha256:[a-f0-9]{64}$'),
    CHECK (state IN ('available', 'deleting'))
);

CREATE INDEX flektor_s3_artifacts_expiry_idx
    ON flektor_s3_artifacts (expires_at, artifact_id)
    WHERE expires_at IS NOT NULL;

CREATE TABLE flektor_s3_snapshots (
    snapshot_id TEXT NOT NULL,
    artifact_id TEXT NOT NULL,
    manifest_checksum TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    artifact_reference_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_id),
    UNIQUE (artifact_id),
    CHECK (manifest_checksum ~ '^sha256:[a-f0-9]{64}$'),
    FOREIGN KEY (artifact_id) REFERENCES flektor_s3_artifacts (artifact_id)
);

CREATE TABLE flektor_s3_artifact_pins (
    artifact_id TEXT NOT NULL,
    owner_kind TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (artifact_id, owner_kind, owner_id),
    FOREIGN KEY (artifact_id) REFERENCES flektor_s3_artifacts (artifact_id) ON DELETE CASCADE
);
