CREATE TABLE IF NOT EXISTS flektor_migration_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    migration_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    applied_revision BIGINT NOT NULL CHECK (applied_revision >= 0),
    applied_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, migration_id),
    UNIQUE (organization_id, project_id, environment, execution_id, run_id, command_id)
);

CREATE INDEX IF NOT EXISTS flektor_migration_receipts_execution_idx
    ON flektor_migration_receipts (
        organization_id, project_id, environment, execution_id, run_id, applied_at
    );
