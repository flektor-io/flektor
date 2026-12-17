CREATE TABLE flektor_internal_job_outbox (
    job_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    item_index INTEGER NOT NULL CHECK (item_index >= 0),
    job_json JSONB NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    published_topic TEXT,
    published_partition INTEGER,
    published_offset BIGINT,
    acknowledged_at TIMESTAMPTZ,
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE,
    CHECK ((lease_owner IS NULL) = (lease_token IS NULL)),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((published_at IS NULL) = (published_topic IS NULL)),
    CHECK ((published_at IS NULL) = (published_partition IS NULL)),
    CHECK ((published_at IS NULL) = (published_offset IS NULL))
);

CREATE INDEX flektor_internal_job_outbox_ready_idx
    ON flektor_internal_job_outbox (available_at, created_at, job_id)
    WHERE published_at IS NULL AND acknowledged_at IS NULL;

CREATE INDEX flektor_internal_job_outbox_acknowledged_idx
    ON flektor_internal_job_outbox (acknowledged_at)
    WHERE acknowledged_at IS NOT NULL;
