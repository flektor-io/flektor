CREATE TABLE flektor_vqueues (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    queue_id TEXT NOT NULL,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    next_sequence BIGINT NOT NULL DEFAULT 0 CHECK (next_sequence >= 0),
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, queue_id)
);

CREATE TABLE flektor_vqueue_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    queue_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence >= 0),
    request_digest TEXT NOT NULL,
    has_lock BOOLEAN NOT NULL,
    run_at TIMESTAMPTZ NOT NULL,
    enqueued_at TIMESTAMPTZ NOT NULL,
    stage TEXT NOT NULL CHECK (stage IN ('inbox', 'running', 'suspended', 'paused', 'finished')),
    status TEXT NOT NULL CHECK (status IN (
        'new', 'scheduled', 'started', 'backing_off', 'yielded',
        'succeeded', 'failed', 'cancelled', 'killed'
    )),
    lease_expires_at TIMESTAMPTZ,
    lease_token BIGINT NOT NULL DEFAULT 0 CHECK (lease_token >= 0),
    item_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, item_id),
    UNIQUE (organization_id, project_id, environment, queue_id, sequence),
    FOREIGN KEY (organization_id, project_id, environment, queue_id)
        REFERENCES flektor_vqueues (organization_id, project_id, environment, queue_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_vqueue_items_claim_idx
    ON flektor_vqueue_items
        (organization_id, project_id, environment, queue_id, has_lock DESC, run_at, sequence, item_id)
    WHERE stage IN ('inbox', 'running');

CREATE INDEX flektor_vqueue_items_active_idx
    ON flektor_vqueue_items (organization_id, project_id, environment, queue_id, stage, enqueued_at)
    WHERE stage <> 'finished';
