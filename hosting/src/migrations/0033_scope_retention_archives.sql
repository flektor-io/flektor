CREATE TABLE flektor_scope_retention_policies (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    policy_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment)
);

CREATE TABLE flektor_scope_retention_policy_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id)
);

CREATE TABLE flektor_archives (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    archive_id TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL CHECK (state IN ('exporting', 'archived')),
    revision BIGINT NOT NULL CHECK (revision >= 0),
    policy_revision BIGINT NOT NULL DEFAULT 0 CHECK (policy_revision >= 0),
    fence BIGINT NOT NULL CHECK (fence > 0),
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    manifest_digest TEXT,
    manifest_json JSONB,
    manifest_artifact_json JSONB,
    read_point BIGINT,
    archive_keep_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id)
        REFERENCES flektor_executions (
            organization_id, project_id, environment, execution_id, run_id
        ) ON DELETE CASCADE,
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK (
        (state = 'exporting' AND manifest_digest IS NULL AND manifest_json IS NULL
            AND manifest_artifact_json IS NULL AND read_point IS NULL)
        OR
        (state = 'archived' AND lease_owner IS NULL AND manifest_digest IS NOT NULL
            AND manifest_json IS NOT NULL AND manifest_artifact_json IS NOT NULL
            AND read_point IS NOT NULL AND read_point >= 0)
    )
);

CREATE INDEX flektor_archives_expired_lease_idx
    ON flektor_archives (lease_expires_at)
    WHERE state = 'exporting';

ALTER TABLE flektor_execution_index
    ADD COLUMN archived_at TIMESTAMPTZ;

CREATE INDEX flektor_execution_index_live_updated_idx
    ON flektor_execution_index (
        organization_id, project_id, environment, updated_at DESC, execution_id, run_id
    ) WHERE archived_at IS NULL;
