DO $$
DECLARE
    archive_execution_fk TEXT;
BEGIN
    SELECT constraint_row.conname
    INTO archive_execution_fk
    FROM pg_constraint AS constraint_row
    WHERE constraint_row.conrelid = 'flektor_archives'::regclass
      AND constraint_row.confrelid = 'flektor_executions'::regclass;
    IF archive_execution_fk IS NOT NULL THEN
        EXECUTE format('ALTER TABLE flektor_archives DROP CONSTRAINT %I', archive_execution_fk);
    END IF;
END $$;

ALTER TABLE flektor_archives
    DROP CONSTRAINT flektor_archives_state_check,
    DROP CONSTRAINT flektor_archives_check1,
    ADD CONSTRAINT flektor_archives_state_check
        CHECK (state IN ('exporting', 'archived', 'purged')),
    ADD CONSTRAINT flektor_archives_content_check
        CHECK (
            (state = 'exporting' AND manifest_digest IS NULL AND manifest_json IS NULL
                AND manifest_artifact_json IS NULL AND read_point IS NULL)
            OR
            (state IN ('archived', 'purged') AND lease_owner IS NULL
                AND manifest_digest IS NOT NULL AND manifest_json IS NOT NULL
                AND manifest_artifact_json IS NOT NULL AND read_point IS NOT NULL
                AND read_point >= 0)
        ),
    ADD COLUMN archived_at TIMESTAMPTZ,
    ADD COLUMN last_verified_at TIMESTAMPTZ,
    ADD COLUMN purged_at TIMESTAMPTZ,
    ADD COLUMN restored_at TIMESTAMPTZ;

UPDATE flektor_archives
SET archived_at = updated_at,
    last_verified_at = updated_at
WHERE state = 'archived';

CREATE TABLE flektor_archive_purge_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, command_id)
);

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

CREATE UNIQUE INDEX flektor_retention_holds_scope_idx
    ON flektor_retention_holds (organization_id, project_id, environment)
    WHERE execution_id IS NULL;

CREATE UNIQUE INDEX flektor_retention_holds_execution_idx
    ON flektor_retention_holds (
        organization_id, project_id, environment, execution_id, run_id
    )
    WHERE execution_id IS NOT NULL;

CREATE TABLE flektor_retention_hold_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id)
);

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

CREATE TABLE flektor_archive_restore_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, command_id)
);

CREATE INDEX flektor_archive_read_leases_expiry_idx
    ON flektor_archive_read_leases (expires_at);
