CREATE TABLE flektor_workflow_schedules (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    target_value TEXT NOT NULL,
    spec_json JSONB NOT NULL,
    revision BIGINT NOT NULL,
    status TEXT NOT NULL,
    next_run_at TIMESTAMPTZ,
    last_occurrence_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    claim_owner TEXT,
    claim_token BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    target_kind TEXT NOT NULL DEFAULT 'version',
    PRIMARY KEY (organization_id, project_id, environment, schedule_id),
    CHECK ((claim_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((status = 'active') OR (next_run_at IS NULL) OR (status = 'paused')),
    CHECK ((status = 'deleted') = (deleted_at IS NOT NULL)),
    CHECK (claim_token >= 0),
    CHECK (revision > 0),
    CHECK (status IN ('active', 'paused', 'deleted')),
    CONSTRAINT flektor_workflow_schedules_target_kind_check CHECK (target_kind IN ('version', 'version_tag'))
);

CREATE INDEX flektor_workflow_schedules_due_idx
    ON flektor_workflow_schedules (next_run_at, organization_id, project_id, environment, schedule_id)
    WHERE (status = 'active') AND (next_run_at IS NOT NULL);

CREATE TABLE flektor_workflow_schedule_occurrences (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    occurrence_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    skip_reason TEXT,
    execution_id TEXT,
    run_id TEXT,
    claim_owner TEXT,
    claim_token BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    schedule_revision BIGINT NOT NULL,
    workflow_id TEXT NOT NULL,
    target_value TEXT NOT NULL,
    spec_json JSONB NOT NULL,
    explicit_backfill BOOLEAN NOT NULL DEFAULT false,
    manual_trigger_id TEXT,
    source_command_id TEXT,
    admission_deferred BOOLEAN NOT NULL DEFAULT false,
    target_kind TEXT NOT NULL DEFAULT 'version',
    resolved_version TEXT,
    PRIMARY KEY (organization_id, project_id, environment, schedule_id, occurrence_at),
    CONSTRAINT flektor_workflow_schedule_occurrence_origin_check CHECK ((manual_trigger_id IS NULL)
        OR (NOT explicit_backfill)),
    CHECK ((claim_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((status = 'skipped') = (skip_reason IS NOT NULL)),
    CHECK ((execution_id IS NULL) = (run_id IS NULL)),
    CHECK (claim_token >= 0),
    CONSTRAINT flektor_workflow_schedule_occurrences_status_check CHECK (status IN ('reserved', 'buffered', 'started', 'skipped')),
    CONSTRAINT flektor_workflow_schedule_occurrences_target_kind_check CHECK (target_kind IN ('version', 'version_tag')),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id)
        REFERENCES flektor_workflow_schedules (organization_id, project_id, environment, schedule_id)
);

CREATE INDEX flektor_workflow_schedule_dispatch_candidates_idx
    ON flektor_workflow_schedule_occurrences (organization_id, project_id, environment, schedule_id, occurrence_at)
    WHERE status IN ('reserved', 'buffered');

CREATE UNIQUE INDEX flektor_workflow_schedule_manual_trigger_idx
    ON flektor_workflow_schedule_occurrences (organization_id, project_id, environment, schedule_id, manual_trigger_id)
    WHERE manual_trigger_id IS NOT NULL;

CREATE INDEX flektor_workflow_schedule_occurrences_lease_idx
    ON flektor_workflow_schedule_occurrences (lease_expires_at, created_at)
    WHERE status = 'reserved';

CREATE UNIQUE INDEX flektor_workflow_schedule_one_buffered_idx
    ON flektor_workflow_schedule_occurrences (organization_id, project_id, environment, schedule_id)
    WHERE status = 'buffered';

CREATE TABLE flektor_workflow_schedule_occurrence_commands (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    command_kind TEXT NOT NULL,
    operation_id TEXT,
    expected_revision BIGINT,
    fingerprint TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    principal TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (organization_id, project_id, environment, command_id),
    CHECK ((expected_revision IS NULL) OR (expected_revision > 0)),
    CHECK (command_kind IN ('trigger', 'backfill')),
    CHECK ((command_kind = 'trigger') = (operation_id IS NOT NULL)),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id)
        REFERENCES flektor_workflow_schedules (organization_id, project_id, environment, schedule_id)
);

CREATE INDEX flektor_workflow_schedule_backfill_commands_idx
    ON flektor_workflow_schedule_occurrence_commands (organization_id, project_id, environment, created_at)
    WHERE command_kind = 'backfill';

CREATE UNIQUE INDEX flektor_workflow_schedule_trigger_command_idx
    ON flektor_workflow_schedule_occurrence_commands (organization_id, project_id, environment, schedule_id, operation_id)
    WHERE command_kind = 'trigger';

CREATE TABLE flektor_workflow_schedule_occurrence_command_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    occurrence_at TIMESTAMPTZ NOT NULL,
    was_duplicate BOOLEAN NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id, occurrence_at),
    FOREIGN KEY (organization_id, project_id, environment, command_id)
        REFERENCES flektor_workflow_schedule_occurrence_commands (organization_id, project_id, environment, command_id),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id, occurrence_at)
        REFERENCES flektor_workflow_schedule_occurrences (organization_id, project_id, environment, schedule_id, occurrence_at)
);
