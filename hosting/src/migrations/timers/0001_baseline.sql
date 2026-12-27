CREATE TABLE flektor_durable_timers (
    timer_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    duration_ms BIGINT NOT NULL,
    due_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    fired_at TIMESTAMPTZ,
    PRIMARY KEY (timer_id),
    UNIQUE (execution_id, run_id, invocation_id, resource_key, duration_ms),
    CHECK (duration_ms >= 0),
    CHECK (status IN ('pending', 'fired')),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_durable_timers_due_idx
    ON flektor_durable_timers (due_at, timer_id)
    WHERE status = 'pending';

CREATE TABLE flektor_durable_schedules (
    schedule_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    request_json JSONB NOT NULL,
    next_fire_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    cancelled_at TIMESTAMPTZ,
    fired_at TIMESTAMPTZ,
    claim_owner TEXT,
    claim_token BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    PRIMARY KEY (schedule_id),
    CHECK (claim_token >= 0),
    CHECK (status IN ('pending', 'leased', 'cancelled', 'fired')),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_durable_schedules_due_idx
    ON flektor_durable_schedules (next_fire_at, schedule_id)
    WHERE status IN ('pending', 'leased');
