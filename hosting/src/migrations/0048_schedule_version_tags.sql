ALTER TABLE flektor_workflow_schedules
    RENAME COLUMN workflow_version TO target_value;

ALTER TABLE flektor_workflow_schedules
    ADD COLUMN target_kind TEXT NOT NULL DEFAULT 'version',
    ADD CONSTRAINT flektor_workflow_schedules_target_kind_check
        CHECK (target_kind IN ('version', 'version_tag'));

ALTER TABLE flektor_workflow_schedule_occurrences
    RENAME COLUMN workflow_version TO target_value;

ALTER TABLE flektor_workflow_schedule_occurrences
    ADD COLUMN target_kind TEXT NOT NULL DEFAULT 'version',
    ADD COLUMN resolved_version TEXT,
    ADD CONSTRAINT flektor_workflow_schedule_occurrences_target_kind_check
        CHECK (target_kind IN ('version', 'version_tag'));
