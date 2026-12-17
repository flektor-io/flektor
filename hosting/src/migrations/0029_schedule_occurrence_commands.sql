ALTER TABLE flektor_workflow_schedule_occurrences
    ADD COLUMN explicit_backfill BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN manual_trigger_id TEXT,
    ADD COLUMN source_command_id TEXT;

ALTER TABLE flektor_workflow_schedule_occurrences
    ADD CONSTRAINT flektor_workflow_schedule_occurrence_origin_check
    CHECK (manual_trigger_id IS NULL OR NOT explicit_backfill);

CREATE UNIQUE INDEX flektor_workflow_schedule_manual_trigger_idx
    ON flektor_workflow_schedule_occurrences
        (organization_id, project_id, environment, schedule_id, manual_trigger_id)
    WHERE manual_trigger_id IS NOT NULL;

CREATE TABLE flektor_workflow_schedule_occurrence_commands (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    schedule_id TEXT NOT NULL,
    command_kind TEXT NOT NULL CHECK (command_kind IN ('trigger', 'backfill')),
    operation_id TEXT,
    expected_revision BIGINT,
    fingerprint TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id)
        REFERENCES flektor_workflow_schedules (organization_id, project_id, environment, schedule_id),
    CHECK ((command_kind = 'trigger') = (operation_id IS NOT NULL)),
    CHECK (expected_revision IS NULL OR expected_revision > 0)
);

CREATE UNIQUE INDEX flektor_workflow_schedule_trigger_command_idx
    ON flektor_workflow_schedule_occurrence_commands
        (organization_id, project_id, environment, schedule_id, operation_id)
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
        REFERENCES flektor_workflow_schedule_occurrence_commands
            (organization_id, project_id, environment, command_id),
    FOREIGN KEY (organization_id, project_id, environment, schedule_id, occurrence_at)
        REFERENCES flektor_workflow_schedule_occurrences
            (organization_id, project_id, environment, schedule_id, occurrence_at)
);

CREATE INDEX flektor_workflow_schedule_backfill_commands_idx
    ON flektor_workflow_schedule_occurrence_commands
        (organization_id, project_id, environment, created_at)
    WHERE command_kind = 'backfill';
