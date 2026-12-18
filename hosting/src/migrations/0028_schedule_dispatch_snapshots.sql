ALTER TABLE flektor_workflow_schedule_occurrences
    ADD COLUMN schedule_revision BIGINT,
    ADD COLUMN workflow_id TEXT,
    ADD COLUMN workflow_version TEXT,
    ADD COLUMN spec_json JSONB;

UPDATE flektor_workflow_schedule_occurrences AS occurrences
SET schedule_revision = schedules.revision,
    workflow_id = schedules.workflow_id,
    workflow_version = schedules.workflow_version,
    spec_json = schedules.spec_json
FROM flektor_workflow_schedules AS schedules
WHERE schedules.organization_id = occurrences.organization_id
  AND schedules.project_id = occurrences.project_id
  AND schedules.environment = occurrences.environment
  AND schedules.schedule_id = occurrences.schedule_id;

ALTER TABLE flektor_workflow_schedule_occurrences
    ALTER COLUMN schedule_revision SET NOT NULL,
    ALTER COLUMN workflow_id SET NOT NULL,
    ALTER COLUMN workflow_version SET NOT NULL,
    ALTER COLUMN spec_json SET NOT NULL,
    DROP CONSTRAINT flektor_workflow_schedule_occurrences_status_check,
    ADD CONSTRAINT flektor_workflow_schedule_occurrences_status_check
        CHECK (status IN ('reserved', 'buffered', 'started', 'skipped'));

CREATE UNIQUE INDEX flektor_workflow_schedule_one_buffered_idx
    ON flektor_workflow_schedule_occurrences
        (organization_id, project_id, environment, schedule_id)
    WHERE status = 'buffered';

CREATE INDEX flektor_workflow_schedule_dispatch_candidates_idx
    ON flektor_workflow_schedule_occurrences
        (organization_id, project_id, environment, schedule_id, occurrence_at)
    WHERE status IN ('reserved', 'buffered');
