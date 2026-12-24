-- Receipts of the signals and updates that an execution accepted. `status` is null for a signal,
-- which is complete when its receipt is stored.
CREATE TABLE flektor_execution_messages (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('signal', 'update')),
    request_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    accepted_at TIMESTAMPTZ NOT NULL,
    accepted_revision BIGINT NOT NULL,
    status TEXT CHECK (status IN ('accepted', 'completed', 'failed')),
    claimed_until TIMESTAMPTZ,
    result_json JSONB,
    error TEXT,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (execution_id, run_id, kind, request_id),
    UNIQUE (execution_id, run_id, kind, sequence),
    CHECK ((kind = 'update') = (status IS NOT NULL)),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);
CREATE INDEX flektor_execution_messages_in_flight_idx
    ON flektor_execution_messages (organization_id, project_id, environment)
    WHERE status = 'accepted';
