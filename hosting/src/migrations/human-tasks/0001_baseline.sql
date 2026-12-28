CREATE TABLE flektor_human_tasks (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    state TEXT NOT NULL,
    assignee_json JSONB,
    created_at TIMESTAMPTZ NOT NULL,
    deadline_at TIMESTAMPTZ,
    task_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, task_id),
    CHECK (state IN ('awaiting', 'succeeded', 'rejected', 'expired', 'cancelled')),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_human_tasks_due_idx
    ON flektor_human_tasks (deadline_at, organization_id, project_id, environment, execution_id, run_id)
    WHERE (state = 'awaiting') AND (deadline_at IS NOT NULL);

CREATE INDEX flektor_human_tasks_execution_state_idx
    ON flektor_human_tasks (organization_id, project_id, environment, execution_id, run_id, state, task_id);
