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
    PRIMARY KEY (
        organization_id, project_id, environment, idempotency_key_digest
    ),
    FOREIGN KEY (
        organization_id, project_id, environment,
        execution_id, run_id, promise_name
    ) REFERENCES flektor_promises (
        organization_id, project_id, environment,
        execution_id, run_id, promise_name
    ) ON DELETE CASCADE
);
