CREATE TABLE flektor_s3_artifacts (
    artifact_id TEXT PRIMARY KEY CHECK (artifact_id ~ '^art_[a-f0-9]{64}$'),
    scope_tenant TEXT NOT NULL,
    scope_namespace TEXT NOT NULL,
    idempotency_key_hash TEXT NOT NULL CHECK (idempotency_key_hash ~ '^sha256:[a-f0-9]{64}$'),
    manifest_digest TEXT NOT NULL CHECK (manifest_digest ~ '^sha256:[a-f0-9]{64}$'),
    object_key TEXT NOT NULL UNIQUE,
    reference_json JSONB NOT NULL,
    manifest_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    state TEXT NOT NULL DEFAULT 'available' CHECK (state IN ('available', 'deleting')),
    UNIQUE (scope_tenant, scope_namespace, idempotency_key_hash)
);

CREATE INDEX flektor_s3_artifacts_expiry_idx
    ON flektor_s3_artifacts (expires_at, artifact_id)
    WHERE expires_at IS NOT NULL;

CREATE TABLE flektor_s3_artifact_pins (
    artifact_id TEXT NOT NULL REFERENCES flektor_s3_artifacts (artifact_id) ON DELETE CASCADE,
    owner_kind TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (artifact_id, owner_kind, owner_id)
);

CREATE TABLE flektor_s3_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    artifact_id TEXT NOT NULL UNIQUE REFERENCES flektor_s3_artifacts (artifact_id),
    manifest_checksum TEXT NOT NULL CHECK (manifest_checksum ~ '^sha256:[a-f0-9]{64}$'),
    created_at TIMESTAMPTZ NOT NULL,
    artifact_reference_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE flektor_s3_artifact_uploads (
    handle_id TEXT PRIMARY KEY,
    scope_tenant TEXT NOT NULL,
    scope_namespace TEXT NOT NULL,
    object_key TEXT NOT NULL,
    upload_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX flektor_s3_artifact_uploads_recovery_idx
    ON flektor_s3_artifact_uploads (updated_at, handle_id);
