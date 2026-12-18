CREATE TABLE flektor_durable_activations (
    activation_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    intent_digest TEXT NOT NULL,
    queue TEXT NOT NULL,
    state TEXT NOT NULL,
    fence BIGINT NOT NULL CHECK (fence >= 0),
    delivery_attempt BIGINT NOT NULL CHECK (delivery_attempt >= 0),
    worker_instance_id TEXT,
    session_id TEXT,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    semantic_committed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    record_json JSONB NOT NULL
);
CREATE INDEX flektor_durable_activations_claim_idx
    ON flektor_durable_activations (queue, (record_json #>> '{intent,workerId}'), updated_at, activation_id)
    WHERE state = 'pending';
CREATE INDEX flektor_durable_activations_expiry_idx
    ON flektor_durable_activations (lease_expires_at)
    WHERE state IN ('leased', 'accepted');
CREATE INDEX flektor_durable_activations_terminal_idx
    ON flektor_durable_activations (updated_at)
    WHERE state IN ('completed', 'failed', 'cancelled', 'semantic_committed');
