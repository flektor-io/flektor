CREATE TABLE flektor_engine_membership (
    instance_id TEXT NOT NULL,
    cluster_id TEXT NOT NULL,
    registration_json JSONB NOT NULL,
    epoch BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    state TEXT NOT NULL,
    authority_now TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    drain_deadline TIMESTAMPTZ,
    drain_idempotency_key TEXT,
    available_capacity INTEGER NOT NULL,
    in_flight INTEGER NOT NULL,
    PRIMARY KEY (instance_id),
    UNIQUE (epoch),
    CHECK (available_capacity >= 0),
    CHECK (epoch > 0),
    CHECK (in_flight >= 0),
    CHECK (revision > 0),
    CHECK (state IN ('starting', 'active', 'draining', 'terminated', 'stale'))
);

CREATE INDEX flektor_engine_membership_cluster_state_idx
    ON flektor_engine_membership (cluster_id, state, instance_id);

CREATE INDEX flektor_engine_membership_expiry_idx
    ON flektor_engine_membership (state, expires_at);

CREATE TABLE flektor_engine_membership_epoch (
    singleton BOOLEAN NOT NULL DEFAULT true,
    next_epoch BIGINT NOT NULL,
    PRIMARY KEY (singleton),
    CHECK (next_epoch > 0),
    CHECK (singleton)
);

-- Registration increments this row to give each engine a new epoch.
INSERT INTO flektor_engine_membership_epoch (singleton, next_epoch)
VALUES (TRUE, 1);

CREATE TABLE flektor_durable_activations (
    activation_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    intent_digest TEXT NOT NULL,
    queue TEXT NOT NULL,
    state TEXT NOT NULL,
    fence BIGINT NOT NULL,
    delivery_attempt BIGINT NOT NULL,
    worker_instance_id TEXT,
    session_id TEXT,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    semantic_committed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    record_json JSONB NOT NULL,
    PRIMARY KEY (activation_id),
    UNIQUE (idempotency_key),
    CHECK (delivery_attempt >= 0),
    CHECK (fence >= 0)
);

CREATE INDEX flektor_durable_activations_claim_idx
    ON flektor_durable_activations (queue, ((record_json #>> '{intent,workerId}'::text[])), updated_at, activation_id)
    WHERE state = 'pending';

CREATE INDEX flektor_durable_activations_expiry_idx
    ON flektor_durable_activations (lease_expires_at)
    WHERE state IN ('leased', 'accepted');

CREATE INDEX flektor_durable_activations_terminal_idx
    ON flektor_durable_activations (updated_at)
    WHERE state IN ('completed', 'failed', 'cancelled', 'semantic_committed');
