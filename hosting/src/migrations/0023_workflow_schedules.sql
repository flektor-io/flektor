CREATE TABLE flektor_workflow_schedules (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    workflow_version TEXT NOT NULL,
    spec_json JSONB NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'deleted')),
    next_run_at TIMESTAMPTZ,
    last_occurrence_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    claim_owner TEXT,
    claim_token BIGINT NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    lease_expires_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, schedule_id),
    CHECK ((claim_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((status = 'active') OR next_run_at IS NULL OR status = 'paused'),
    CHECK ((status = 'deleted') = (deleted_at IS NOT NULL))
);

CREATE INDEX flektor_workflow_schedules_due_idx
    ON flektor_workflow_schedules (next_run_at, organization_id, project_id, environment, schedule_id)
    WHERE status = 'active' AND next_run_at IS NOT NULL;

CREATE TABLE flektor_workflow_schedule_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id)
);

CREATE INDEX flektor_workflow_schedule_receipts_age_idx
    ON flektor_workflow_schedule_receipts (created_at);

CREATE TABLE flektor_workflow_schedule_occurrences (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    occurrence_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('reserved', 'started', 'skipped')),
    skip_reason TEXT,
    execution_id TEXT,
    run_id TEXT,
    claim_owner TEXT,
    claim_token BIGINT NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, schedule_id, occurrence_at),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id)
        REFERENCES flektor_workflow_schedules (organization_id, project_id, environment, schedule_id),
    CHECK ((claim_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((status = 'skipped') = (skip_reason IS NOT NULL)),
    CHECK ((execution_id IS NULL) = (run_id IS NULL))
);

CREATE INDEX flektor_workflow_schedule_occurrences_lease_idx
    ON flektor_workflow_schedule_occurrences (lease_expires_at, created_at)
    WHERE status = 'reserved';
