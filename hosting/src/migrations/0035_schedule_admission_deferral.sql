ALTER TABLE flektor_workflow_schedule_occurrences
    ADD COLUMN admission_deferred BOOLEAN NOT NULL DEFAULT FALSE;
