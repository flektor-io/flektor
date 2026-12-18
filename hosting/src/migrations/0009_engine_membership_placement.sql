CREATE TABLE flektor_engine_membership_epoch (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    next_epoch BIGINT NOT NULL CHECK (next_epoch > 0)
);

INSERT INTO flektor_engine_membership_epoch (singleton, next_epoch)
VALUES (TRUE, 1);

CREATE TABLE flektor_engine_membership (
    instance_id TEXT PRIMARY KEY,
    cluster_id TEXT NOT NULL,
    registration_json JSONB NOT NULL,
    epoch BIGINT NOT NULL UNIQUE CHECK (epoch > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    state TEXT NOT NULL CHECK (state IN ('starting', 'active', 'draining', 'terminated', 'stale')),
    authority_now TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    drain_deadline TIMESTAMPTZ,
    drain_idempotency_key TEXT,
    available_capacity INTEGER NOT NULL CHECK (available_capacity >= 0),
    in_flight INTEGER NOT NULL CHECK (in_flight >= 0)
);

CREATE INDEX flektor_engine_membership_expiry_idx
    ON flektor_engine_membership (state, expires_at);

CREATE INDEX flektor_engine_membership_cluster_state_idx
    ON flektor_engine_membership (cluster_id, state, instance_id);

CREATE TABLE flektor_worker_placements (
    worker_id TEXT PRIMARY KEY,
    generation BIGINT NOT NULL CHECK (generation > 0),
    state TEXT NOT NULL CHECK (state IN ('active', 'draining', 'unavailable', 'stale')),
    last_observed_at TIMESTAMPTZ NOT NULL,
    descriptor_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX flektor_worker_placements_observed_idx
    ON flektor_worker_placements (state, last_observed_at, worker_id);
