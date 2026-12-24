CREATE TABLE flektor_archives (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    archive_id TEXT NOT NULL,
    state TEXT NOT NULL,
    revision BIGINT NOT NULL,
    policy_revision BIGINT NOT NULL DEFAULT 0,
    fence BIGINT NOT NULL,
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    manifest_digest TEXT,
    manifest_json JSONB,
    manifest_artifact_json JSONB,
    read_point BIGINT,
    archive_keep_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    archived_at TIMESTAMPTZ,
    last_verified_at TIMESTAMPTZ,
    purged_at TIMESTAMPTZ,
    restored_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id),
    UNIQUE (archive_id),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CONSTRAINT flektor_archives_content_check CHECK (((state = 'exporting')
        AND (manifest_digest IS NULL) AND (manifest_json IS NULL)
        AND (manifest_artifact_json IS NULL) AND (read_point IS NULL))
        OR ((state IN ('archived', 'purged')) AND (lease_owner IS NULL)
        AND (manifest_digest IS NOT NULL) AND (manifest_json IS NOT NULL)
        AND (manifest_artifact_json IS NOT NULL) AND (read_point IS NOT NULL)
        AND (read_point >= 0))),
    CHECK (fence > 0),
    CHECK (policy_revision >= 0),
    CHECK (revision >= 0),
    CONSTRAINT flektor_archives_state_check CHECK (state IN ('exporting', 'archived', 'purged'))
);

CREATE INDEX flektor_archives_expired_lease_idx
    ON flektor_archives (lease_expires_at)
    WHERE state = 'exporting';

CREATE TABLE flektor_archive_read_leases (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    reader_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, reader_id)
);

CREATE INDEX flektor_archive_read_leases_expiry_idx
    ON flektor_archive_read_leases (expires_at);

CREATE TABLE flektor_retention_holds (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT,
    run_id TEXT,
    reason TEXT NOT NULL,
    command_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    CHECK ((execution_id IS NULL) = (run_id IS NULL))
);

CREATE UNIQUE INDEX flektor_retention_holds_execution_idx
    ON flektor_retention_holds (organization_id, project_id, environment, execution_id, run_id)
    WHERE execution_id IS NOT NULL;

CREATE UNIQUE INDEX flektor_retention_holds_scope_idx
    ON flektor_retention_holds (organization_id, project_id, environment)
    WHERE execution_id IS NULL;

CREATE TABLE flektor_scope_retention_policies (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    revision BIGINT NOT NULL,
    policy_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment),
    CHECK (revision > 0)
);
