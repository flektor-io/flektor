CREATE TABLE flektor_workflow_schedule_audit (
    audit_id BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    event_json JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (audit_id)
);

CREATE INDEX flektor_workflow_schedule_audit_scope_idx
    ON flektor_workflow_schedule_audit (organization_id, project_id, environment, audit_id);
