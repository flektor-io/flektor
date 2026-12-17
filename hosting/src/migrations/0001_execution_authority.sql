CREATE TABLE flektor_executions (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    status TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 0),
    view_json JSONB NOT NULL,
    definition_json JSONB NOT NULL,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id)
);

CREATE INDEX flektor_executions_scope_status_updated_idx
    ON flektor_executions (organization_id, project_id, environment, status, updated_at DESC);
CREATE INDEX flektor_executions_scope_workflow_updated_idx
    ON flektor_executions (organization_id, project_id, environment, workflow_id, updated_at DESC);
CREATE INDEX flektor_executions_finished_idx
    ON flektor_executions (workflow_id, finished_at DESC, execution_id DESC, run_id DESC)
    WHERE status = 'succeeded' AND finished_at IS NOT NULL;

CREATE TABLE flektor_execution_events (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence >= 0),
    transition_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 0),
    event_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id, sequence),
    UNIQUE (execution_id, run_id, transition_id),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);

CREATE TABLE flektor_execution_idempotency (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    fingerprint TEXT,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, idempotency_key),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);

CREATE TABLE flektor_execution_fence_counters (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    next_fence BIGINT NOT NULL CHECK (next_fence > 0),
    PRIMARY KEY (execution_id, run_id),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);

CREATE TABLE flektor_node_claims (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    node TEXT NOT NULL,
    generation BIGINT NOT NULL,
    owner_id TEXT NOT NULL,
    engine_instance_id TEXT,
    engine_epoch BIGINT,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id, invocation_id),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);
CREATE INDEX flektor_node_claims_expiry_idx ON flektor_node_claims (expires_at);

CREATE TABLE flektor_scoped_control_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    fence BIGINT NOT NULL CHECK (fence > 0),
    expires_at TIMESTAMPTZ NOT NULL,
    receipt BYTEA,
    applied_revision BIGINT,
    applied_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, command_id),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);
CREATE INDEX flektor_control_receipts_completed_idx
    ON flektor_scoped_control_receipts
        (organization_id, project_id, environment, applied_at DESC)
    WHERE receipt IS NOT NULL;

CREATE TABLE flektor_execution_outbox (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    item_index INTEGER NOT NULL CHECK (item_index >= 0),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ,
    PRIMARY KEY (execution_id, run_id, transition_id, item_index),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);
CREATE INDEX flektor_execution_outbox_pending_idx
    ON flektor_execution_outbox (created_at, execution_id, run_id)
    WHERE delivered_at IS NULL;
