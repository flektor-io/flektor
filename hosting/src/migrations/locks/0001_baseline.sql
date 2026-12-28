CREATE TABLE flektor_resource_locks (
    scope_key TEXT NOT NULL,
    lock_key TEXT NOT NULL,
    revision BIGINT NOT NULL,
    fencing_token BIGINT NOT NULL,
    execution_id TEXT,
    run_id TEXT,
    invocation_id TEXT,
    owner_token TEXT,
    expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope_key, lock_key),
    CHECK (((execution_id IS NULL) AND (run_id IS NULL) AND (invocation_id IS NULL)
        AND (owner_token IS NULL) AND (expires_at IS NULL)) OR ((execution_id IS NOT NULL)
        AND (run_id IS NOT NULL) AND (invocation_id IS NOT NULL) AND (owner_token IS NOT NULL))),
    CHECK (fencing_token >= 0),
    CHECK (revision >= 0)
);

CREATE INDEX flektor_resource_locks_owner_idx
    ON flektor_resource_locks (scope_key, execution_id, run_id)
    WHERE owner_token IS NOT NULL;

CREATE TABLE flektor_lock_waiters (
    wait_id TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    lock_key TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    owner_token TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (wait_id)
);

CREATE INDEX flektor_lock_waiters_expiry_idx
    ON flektor_lock_waiters (scope_key, expires_at)
    WHERE expires_at IS NOT NULL;
