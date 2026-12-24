CREATE TABLE flektor_promises (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    promise_name TEXT NOT NULL,
    token_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    fingerprint TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    promise_json JSONB NOT NULL,
    receipt_json JSONB,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, promise_name),
    UNIQUE (token_digest),
    CHECK (status IN ('pending', 'resolved', 'rejected', 'expired', 'cancelled')),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_promises_expiry_idx
    ON flektor_promises (expires_at, organization_id, project_id, environment)
    WHERE (status = 'pending') AND (expires_at IS NOT NULL);

CREATE INDEX flektor_promises_pending_execution_idx
    ON flektor_promises (organization_id, project_id, environment, execution_id, run_id)
    WHERE status = 'pending';

CREATE INDEX flektor_promises_pending_scope_idx
    ON flektor_promises (organization_id, project_id, environment)
    WHERE status = 'pending';

CREATE TABLE flektor_promise_audit (
    audit_id BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    operation TEXT NOT NULL,
    outcome TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (audit_id)
);

CREATE TABLE flektor_promise_callback_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    idempotency_key_digest TEXT NOT NULL,
    token_digest TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    promise_name TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, idempotency_key_digest),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id, promise_name)
        REFERENCES flektor_promises (organization_id, project_id, environment, execution_id, run_id, promise_name)
        ON DELETE CASCADE
);

CREATE TABLE flektor_promise_compositions (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    composition_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, digest),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE TABLE flektor_promise_wake_outbox (
    wake_id BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    promise_execution_id TEXT NOT NULL,
    promise_run_id TEXT NOT NULL,
    promise_name TEXT NOT NULL,
    waiter_execution_id TEXT NOT NULL,
    waiter_run_id TEXT NOT NULL,
    waiter_invocation_id TEXT NOT NULL,
    waiter_node TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ,
    PRIMARY KEY (wake_id),
    UNIQUE (organization_id, project_id, environment, promise_execution_id, promise_run_id, promise_name, waiter_execution_id, waiter_run_id, waiter_invocation_id, waiter_node)
);

CREATE INDEX flektor_promise_wake_outbox_pending_idx
    ON flektor_promise_wake_outbox (created_at, wake_id)
    WHERE delivered_at IS NULL;

CREATE TABLE flektor_awakeable_token_escrow (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    command_index BIGINT NOT NULL,
    promise_name TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    token_ciphertext BYTEA NOT NULL,
    acknowledged BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, invocation_id, command_index),
    CHECK (command_index >= 0),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id, promise_name)
        REFERENCES flektor_promises (organization_id, project_id, environment, execution_id, run_id, promise_name)
        ON DELETE CASCADE
);

CREATE TABLE flektor_promise_composition_leaves (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    promise_execution_id TEXT NOT NULL,
    promise_run_id TEXT NOT NULL,
    promise_name TEXT NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, digest, promise_execution_id, promise_run_id, promise_name),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id, digest)
        REFERENCES flektor_promise_compositions (organization_id, project_id, environment, execution_id, run_id, digest)
        ON DELETE CASCADE
);

CREATE INDEX flektor_promise_composition_leaves_lookup_idx
    ON flektor_promise_composition_leaves (organization_id, project_id, environment, promise_execution_id, promise_run_id, promise_name);
