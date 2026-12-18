CREATE TABLE flektor_flow_control_releases (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    leased_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    acknowledged_at TIMESTAMPTZ,
    last_error TEXT,
    PRIMARY KEY (execution_id, run_id, transition_id)
);

CREATE INDEX flektor_flow_control_releases_ready_idx
    ON flektor_flow_control_releases (created_at, execution_id, run_id, transition_id)
    WHERE acknowledged_at IS NULL;
